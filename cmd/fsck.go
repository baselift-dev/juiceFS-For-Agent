/*
 * JuiceFS, Copyright 2021 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package cmd

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"

	"github.com/urfave/cli/v2"
)

type fsckPackedSliceLookup interface {
	LookupPackedSlice(ctx meta.Context, sliceId uint64, out *meta.PackedSlice) syscall.Errno
}

func cmdFsck() *cli.Command {
	return &cli.Command{
		Name:      "fsck",
		Action:    fsck,
		Category:  "ADMIN",
		Usage:     "Check consistency of a volume",
		ArgsUsage: "META-URL",
		Description: `
It scans all objects in data storage and slices in metadata, comparing them to see if there is any
lost object or broken file.

Examples:
$ juicefs fsck redis://localhost

# Repair broken directories
$ juicefs fsck redis://localhost --path /d1/d2 --repair

# recursively check
$ juicefs fsck redis://localhost --path /d1/d2 --recursive`,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "path",
				Usage: "absolute path within JuiceFS to check",
			},
			&cli.BoolFlag{
				Name:  "repair",
				Usage: "repair specified path if it's broken",
			},
			&cli.BoolFlag{
				Name:    "recursive",
				Aliases: []string{"r"},
				Usage:   "recursively check or repair",
			},
			&cli.BoolFlag{
				Name:  "sync-dir-stat",
				Usage: "sync stat of all directories, even if they are existed and not broken (NOTE: it may take a long time for huge trees)",
			},
			&cli.StringFlag{
				Name:  "repair-dir-mode",
				Value: "0755",
				Usage: "permission mode for repaired directories (octal, e.g., 0755)",
			},
		},
	}
}

func fsck(ctx *cli.Context) error {
	setup(ctx, 1)
	removePassword(ctx.Args().Get(0))
	m := meta.NewClient(ctx.Args().Get(0), nil)
	format, err := m.Load(true)
	if err != nil {
		logger.Fatalf("load setting: %s", err)
	}
	var c = meta.NewContext(0, 0, []uint32{0})
	progress := utils.NewProgress(false)
	// prepare slices
	sliceCSpin := progress.AddCountSpinner("Listed slices")
	slices := make(map[meta.Ino][]meta.Slice)
	path := ctx.String("path")
	if ctx.Bool("repair") && path == "" && !format.PackSmallFiles {
		logger.Fatalf("Please provide the path to repair with `--path` option")
	}
	repairDirMode, err := strconv.ParseUint(ctx.String("repair-dir-mode"), 8, 16) // base 8 (octal), 16-bit result
	if err != nil {
		logger.Fatalf("invalid repair-dir-mode %q: %s", ctx.String("repair-dir-mode"), err)
	}
	if path != "" {
		if !strings.HasPrefix(path, "/") {
			logger.Fatalf("file path %q should be the absolute path within JuiceFS", path)
		}
		err := m.Check(c, path, &meta.CheckOpt{
			Repair:        ctx.Bool("repair"),
			Recursive:     ctx.Bool("recursive"),
			SyncDirStat:   ctx.Bool("sync-dir-stat"),
			RepairDirMode: uint16(repairDirMode),
			ShowProgress:  sliceCSpin.IncrBy,
			Slices:        slices,
		})
		if err != nil {
			logger.Fatalf("check: %s", err)
		}
	} else {
		r := m.ListSlices(c, slices, false, false, sliceCSpin.Increment)
		if r != 0 {
			logger.Fatalf("list all slices: %s", r)
		}
	}
	sliceCSpin.Done()

	chunkConf := *getDefaultChunkConf(format)
	chunkConf.CacheDir = "memory"

	rawBlob, err := createStorage(*format)
	if err != nil {
		logger.Fatalf("object storage: %s", err)
	}
	logger.Infof("Data use %s", rawBlob)
	chunkBlob := object.WithPrefix(rawBlob, "chunks/")
	packBlob := object.WithPrefix(rawBlob, "packs/")

	// Find all blocks in object storage
	blockDSpin := progress.AddDoubleSpinner("Found blocks")
	var blocks = make(map[string]int64)
	if path == "" {
		objs, err := object.ListAll(ctx.Context, chunkBlob, "", "", true, false)
		if err != nil {
			logger.Fatalf("list all blocks: %s", err)
		}
		for obj := range objs {
			if obj == nil {
				break // failed listing
			}
			if obj.IsDir() {
				continue
			}

			logger.Debugf("found block %s", obj.Key())
			parts := strings.Split(obj.Key(), "/")
			if len(parts) != 3 {
				continue
			}
			name := parts[2]
			blocks[name] = obj.Size()
			blockDSpin.IncrInt64(obj.Size())
		}
		blockDSpin.Done()
	}
	var packs map[string]int64
	if path == "" && format.PackSmallFiles {
		packs = make(map[string]int64)
		objs, err := object.ListAll(ctx.Context, packBlob, "", "", true, false)
		if err != nil {
			logger.Fatalf("list all packs: %s", err)
		}
		for obj := range objs {
			if obj == nil {
				break
			}
			if obj.IsDir() {
				continue
			}
			packs[obj.Key()] = obj.Size()
		}
		if err := fsckPackConsistency(ctx.Context, m, packBlob, packs, format.HashPrefix, ctx.Bool("repair"), slices); err != nil {
			logger.Fatalf("pack consistency check: %s", err)
		}
		if ctx.Bool("repair") {
			slices = make(map[meta.Ino][]meta.Slice)
			if st := m.ListSlices(c, slices, false, false, nil); st != 0 {
				logger.Fatalf("list repaired slices: %s", st)
			}
		}
	}
	delfiles := make(map[meta.Ino]bool)
	err = m.ScanDeletedObject(c, nil, nil, nil, func(ino meta.Ino, size uint64, ts int64) (clean bool, err error) {
		delfiles[ino] = true
		return false, nil
	})
	if err != nil {
		logger.Warnf("scan deleted objects: %s", err)
	}
	// Scan all slices to find lost blocks
	delfilesSpin := progress.AddCountSpinner("Deleted files")
	skippedSlices := progress.AddCountSpinner("Skipped slices")
	sliceCBar := progress.AddCountBar("Scanned slices", sliceCSpin.Current())
	sliceBSpin := progress.AddByteSpinner("Scanned slices")
	lostDSpin := progress.AddDoubleSpinner("Lost blocks")
	brokens := make(map[meta.Ino]string)
	for inode, ss := range slices {
		if delfiles[inode] {
			delfilesSpin.Increment()
			skippedSlices.IncrBy(len(ss))
			continue
		}
		for _, s := range ss {
			if meta.IsInlineSliceID(s.Id) {
				inline, ok := m.(meta.InlineSliceStore)
				st := syscall.ENOTSUP
				if ok {
					st = fsckInlinePayloadStatus(c, inline, s)
				}
				if st != 0 {
					if _, ok := brokens[inode]; !ok {
						if ps := m.GetPaths(meta.Background(), inode); len(ps) > 0 {
							brokens[inode] = ps[0]
						} else {
							brokens[inode] = fmt.Sprintf("inode:%d", inode)
						}
					}
					logger.Errorf("can't find inline payload %d for file %s: %s", s.Id, brokens[inode], st)
					lostDSpin.IncrInt64(int64(s.Size))
				}
				sliceCBar.Increment()
				sliceBSpin.IncrInt64(int64(s.Size))
				continue
			}
			if format.PackSmallFiles {
				packed, objKey, err := fsckPackedSliceObjectStatus(ctx.Context, c, m, packBlob, packs, format.HashPrefix, s)
				if packed {
					if err != nil {
						if _, ok := brokens[inode]; !ok {
							if ps := m.GetPaths(meta.Background(), inode); len(ps) > 0 {
								brokens[inode] = ps[0]
							} else {
								brokens[inode] = fmt.Sprintf("inode:%d", inode)
							}
						}
						logger.Errorf("can't find packed object %s for file %s: %s", objKey, brokens[inode], err)
						lostDSpin.IncrInt64(int64(s.Size))
					}
					sliceCBar.Increment()
					sliceBSpin.IncrInt64(int64(s.Size))
					continue
				}
			}
			n := (s.Size - 1) / uint32(chunkConf.BlockSize)
			for i := uint32(0); i <= n; i++ {
				sz := chunkConf.BlockSize
				if i == n {
					sz = int(s.Size) - int(i)*chunkConf.BlockSize
				}
				key := fmt.Sprintf("%d_%d_%d", s.Id, i, sz)
				if _, ok := blocks[key]; !ok {
					var objKey string
					if format.HashPrefix {
						objKey = fmt.Sprintf("%02X/%v/%s", s.Id%256, s.Id/1000/1000, key)
					} else {
						objKey = fmt.Sprintf("%v/%v/%s", s.Id/1000/1000, s.Id/1000, key)
					}
					obj, err := chunkBlob.Head(ctx.Context, objKey)
					if err != nil {
						if _, ok := brokens[inode]; !ok {
							if ps := m.GetPaths(meta.Background(), inode); len(ps) > 0 {
								brokens[inode] = ps[0]
							} else {
								brokens[inode] = fmt.Sprintf("inode:%d", inode)
							}
						}
						logger.Errorf("can't find block %s for file %s: %s", objKey, brokens[inode], err)
						lostDSpin.IncrInt64(int64(sz))
						continue
					}
					blockDSpin.IncrInt64(obj.Size())
				}
			}
			sliceCBar.Increment()
			sliceBSpin.IncrInt64(int64(s.Size))
		}
	}
	progress.Done()
	if progress.Quiet {
		c, b := blockDSpin.Current()
		logger.Infof("Found %d blocks (%d bytes)", c, b)
		logger.Infof("Used by %d slices (%d bytes)", sliceCBar.Current(), sliceBSpin.Current())
	}
	if lc, lb := lostDSpin.Current(); lc > 0 {
		msg := fmt.Sprintf("%d objects are lost (%d bytes), %d broken files:\n", lc, lb, len(brokens))
		msg += fmt.Sprintf("%13s: PATH\n", "INODE")
		var fileList []string
		for i, p := range brokens {
			fileList = append(fileList, fmt.Sprintf("%13d: %s", i, p))
		}
		sort.Strings(fileList)
		msg += strings.Join(fileList, "\n")
		logger.Fatal(msg)
	}

	return nil
}

func fsckPackedSliceObjectStatus(ctx context.Context, mctx meta.Context, lookup fsckPackedSliceLookup,
	packBlob object.ObjectStorage, listedPacks map[string]int64, hashPrefix bool, s meta.Slice) (bool, string, error) {
	var packed meta.PackedSlice
	st := lookup.LookupPackedSlice(mctx, s.Id, &packed)
	if st == syscall.ENOENT {
		return false, "", nil
	}
	if st != 0 {
		return true, "", fmt.Errorf("lookup packed slice %d: %s", s.Id, st)
	}
	if packed.PackId == 0 || packed.PackSize == 0 || packed.Size == 0 ||
		packed.Size != s.Size || uint64(packed.Offset)+uint64(packed.Size) > uint64(packed.PackSize) {
		return true, "", fmt.Errorf("invalid packed slice %d: %+v", s.Id, packed)
	}
	key := fsckPackObjectKey(packed.PackId, packed.PackSize, hashPrefix)
	if listedPacks != nil {
		if _, ok := listedPacks[key]; !ok {
			return true, key, fmt.Errorf("pack object not listed")
		}
		return true, key, nil
	}
	if _, err := packBlob.Head(ctx, key); err != nil {
		return true, key, err
	}
	return true, key, nil
}

func fsckPackObjectKey(packId uint64, packSize uint32, hashPrefix bool) string {
	if hashPrefix {
		return fmt.Sprintf("%02X/%d/%d_%d", packId%256, packId/1000000, packId, packSize)
	}
	return fmt.Sprintf("%d/%d/%d_%d", packId/1000000, packId/1000, packId, packSize)
}

func fsckInlinePayloadStatus(ctx meta.Context, inline meta.InlineSliceStore, s meta.Slice) syscall.Errno {
	if inline == nil {
		return syscall.ENOTSUP
	}
	var payload []byte
	if st := inline.ReadInlineSlice(ctx, s.Id, &payload); st != 0 {
		return st
	}
	if len(payload) < int(s.Size) {
		return syscall.EIO
	}
	return 0
}

// fsckPackConsistency joins the placement and reference indexes, validates
// their counters and object coverage, and repairs missing reference records
// only when the complete pack object is present.
func fsckPackConsistency(ctx context.Context, m meta.Meta,
	packBlob object.ObjectStorage, listedPacks map[string]int64, hashPrefix bool, repair bool, slices map[meta.Ino][]meta.Slice) error {
	type packState struct {
		packSize uint32
		total    uint32
		live     uint32
	}
	packRefs := make(map[uint64]packState)
	if st := m.ScanPacks(meta.Background(), func(packId uint64, packSize, total, live uint32) bool {
		packRefs[packId] = packState{packSize: packSize, total: total, live: live}
		return true
	}); st != 0 {
		return fmt.Errorf("ScanPacks: %s", st)
	}

	placements := make(map[uint64][]meta.PackedSlice)
	placementCount := 0
	if st := m.ScanPackedSlices(meta.Background(), func(slice meta.PackedSlice) bool {
		placements[slice.PackId] = append(placements[slice.PackId], slice)
		placementCount++
		return true
	}); st != 0 {
		return fmt.Errorf("ScanPackedSlices: %s", st)
	}
	logger.Infof("pack integrity: scanned %d packRefs and %d packed slice placements", len(packRefs), placementCount)

	listedSizes, ambiguousObjects := fsckListedPackSizes(listedPacks)
	issues := 0
	for packId, entries := range placements {
		state, ok := packRefs[packId]
		if !ok {
			packSize, objectOK := listedSizes[packId]
			if ambiguousObjects[packId] || !objectOK {
				issues++
				logger.Warnf("pack integrity: pack %d has %d placements but no packRef or unambiguous object", packId, len(entries))
				continue
			}
			if err := validatePackedPlacements(packId, packSize, entries); err != nil {
				issues++
				logger.Warnf("pack integrity: %s", err)
				continue
			}
			if !repair {
				issues++
				logger.Warnf("pack integrity: pack %d is missing packRef (run fsck --repair to rebuild it)", packId)
				continue
			}
			for i := range entries {
				entries[i].PackSize = packSize
			}
			if st := m.RegisterPack(meta.Background(), packId, packSize, entries); st != 0 {
				return fmt.Errorf("repair packRef %d: %s", packId, st)
			}
			state = packState{packSize: packSize, total: uint32(len(entries)), live: uint32(len(entries))}
			packRefs[packId] = state
			logger.Infof("pack integrity: rebuilt packRef %d from %d placements", packId, len(entries))
		}
		if err := validatePackedPlacements(packId, state.packSize, entries); err != nil {
			issues++
			logger.Warnf("pack integrity: %s", err)
		}
		if state.total < state.live || uint64(state.live) != uint64(len(entries)) {
			issues++
			logger.Warnf("pack integrity: pack %d counters total=%d live=%d placements=%d", packId, state.total, state.live, len(entries))
		}
	}

	stale := 0
	for packId, st := range packRefs {
		if st.live == 0 {
			stale++
			if repair {
				if e := m.DeletePack(meta.Background(), packId); e != 0 && e != syscall.EBUSY {
					logger.Warnf("DeletePack(%d): %s", packId, e)
				}
			}
		}
		if st.live > 0 && len(placements[packId]) == 0 {
			issues++
			logger.Warnf("pack integrity: live packRef %d has no packed slice placements", packId)
		}
	}
	if stale > 0 {
		verb := "found"
		if repair {
			verb = "found+cleaned"
		}
		logger.Infof("pack integrity: %s %d packRefs with liveSlices=0 (should be 0 in a healthy volume)",
			verb, stale)
	}

	knownPacks := make(map[uint64]bool, len(packRefs))
	missingPackObjects := 0
	for packId, st := range packRefs {
		if st.live > 0 {
			key := fsckPackObjectKey(packId, st.packSize, hashPrefix)
			if listedPacks != nil {
				if _, ok := listedPacks[key]; !ok {
					missingPackObjects++
					logger.Warnf("pack integrity: missing pack object %s for packId=%d", key, packId)
					continue
				}
			} else if _, err := packBlob.Head(ctx, key); err != nil {
				missingPackObjects++
				logger.Warnf("pack integrity: missing pack object %s for packId=%d: %s", key, packId, err)
				continue
			}
			knownPacks[packId] = true
		}
	}
	if missingPackObjects > 0 {
		issues += missingPackObjects
		logger.Warnf("pack integrity: %d live packRefs have no pack object", missingPackObjects)
	}
	if err := fsckRepairDeferredPackOwners(m, repair, slices, knownPacks); err != nil {
		return err
	}
	if issues > 0 {
		return fmt.Errorf("found %d unrepaired pack metadata/object integrity issues", issues)
	}
	return nil
}

func validatePackedPlacements(packId uint64, packSize uint32, entries []meta.PackedSlice) error {
	if packId == 0 || packSize == 0 || len(entries) == 0 {
		return fmt.Errorf("invalid pack %d size=%d placements=%d", packId, packSize, len(entries))
	}
	seen := make(map[uint64]struct{}, len(entries))
	for _, entry := range entries {
		if entry.SliceId == 0 || entry.Size == 0 || entry.PackId != packId ||
			uint64(entry.Offset)+uint64(entry.Size) > uint64(packSize) {
			return fmt.Errorf("invalid placement in pack %d: %+v", packId, entry)
		}
		if _, ok := seen[entry.SliceId]; ok {
			return fmt.Errorf("duplicate placement for slice %d in pack %d", entry.SliceId, packId)
		}
		seen[entry.SliceId] = struct{}{}
	}
	return nil
}

func fsckListedPackSizes(listed map[string]int64) (map[uint64]uint32, map[uint64]bool) {
	sizes := make(map[uint64]uint32)
	ambiguous := make(map[uint64]bool)
	for key := range listed {
		name := key
		if slash := strings.LastIndexByte(name, '/'); slash >= 0 {
			name = name[slash+1:]
		}
		parts := strings.Split(name, "_")
		if len(parts) != 2 {
			continue
		}
		packId, errID := strconv.ParseUint(parts[0], 10, 64)
		packSize, errSize := strconv.ParseUint(parts[1], 10, 32)
		if errID != nil || errSize != nil || packId == 0 || packSize == 0 {
			continue
		}
		size := uint32(packSize)
		if previous, ok := sizes[packId]; ok && previous != size {
			ambiguous[packId] = true
			delete(sizes, packId)
			continue
		}
		if !ambiguous[packId] {
			sizes[packId] = size
		}
	}
	return sizes, ambiguous
}

func fsckRepairDeferredPackOwners(m meta.Meta, repair bool, slices map[meta.Ino][]meta.Slice, knownPacks map[uint64]bool) error {
	seen := make(map[meta.Ino]map[uint64]struct{}, len(slices))
	for ino, ss := range slices {
		ids := make(map[uint64]struct{}, len(ss))
		for _, s := range ss {
			if s.Id != 0 {
				ids[s.Id] = struct{}{}
			}
		}
		seen[ino] = ids
	}
	accepted := make(map[meta.Ino]map[uint32][]packOwnerRange)

	var missing, scanned, repaired, inconsistent int
	batch := make([]meta.WriteBatchEntry, 0, 1024)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if st := m.WriteBatch(meta.Background(), batch); st != 0 {
			return fmt.Errorf("repair deferred pack owners: WriteBatch(%d): %s", len(batch), st)
		}
		repaired += len(batch)
		batch = batch[:0]
		return nil
	}

	st := m.ScanPackOwners(meta.Background(), func(owner meta.PackedSliceOwner) bool {
		scanned++
		if owner.SliceId == 0 || owner.Inode == 0 || owner.Size == 0 {
			logger.Warnf("pack owner hint is malformed: %+v", owner)
			return true
		}
		ownerEnd := uint64(owner.Off) + uint64(owner.Size)
		if ownerEnd > meta.ChunkSize {
			logger.Warnf("pack owner hint exceeds chunk boundary: %+v", owner)
			return true
		}
		if knownPacks != nil && !knownPacks[owner.PackId] {
			logger.Warnf("pack owner hint points to missing/non-live pack: %+v", owner)
			return true
		}
		state, err := packOwnerRepairState(m, owner)
		if err != nil {
			logger.Warnf("check pack owner hint %+v: %s", owner, err)
			return true
		}
		if state == packOwnerLinked {
			return true
		}
		if ids := seen[owner.Inode]; state == packOwnerMissing && ids != nil {
			if _, ok := ids[owner.SliceId]; ok {
				state = packOwnerStale
			}
		}
		if state == packOwnerMissing && packOwnerRangeOverlaps(accepted, owner.Inode, owner.Indx, owner.Off, uint32(ownerEnd)) {
			state = packOwnerStale
		}
		if state == packOwnerStale {
			inconsistent++
			logger.Debugf("pack owner hint is stale or already covered: slice %d inode %d chunk %d offset %d; skip automatic repair",
				owner.SliceId, owner.Inode, owner.Indx, owner.Off)
			return true
		}
		missing++
		packOwnerAcceptRange(accepted, owner.Inode, owner.Indx, owner.Off, uint32(ownerEnd))
		if ids := seen[owner.Inode]; ids != nil {
			ids[owner.SliceId] = struct{}{}
		} else {
			seen[owner.Inode] = map[uint64]struct{}{owner.SliceId: {}}
		}
		if repair {
			batch = append(batch, meta.WriteBatchEntry{
				Inode: meta.Ino(owner.Inode),
				Indx:  owner.Indx,
				Off:   owner.Off,
				Slice: meta.Slice{
					Id:   owner.SliceId,
					Size: owner.Size,
					Off:  0,
					Len:  owner.Size,
				},
				MtimeUnix: owner.MtimeUnix,
				MtimeNsec: owner.MtimeNsec,
			})
			if len(batch) >= cap(batch) {
				if err := flush(); err != nil {
					logger.Warnf("%s", err)
					return false
				}
			}
		}
		return true
	})
	if st != 0 && st != syscall.EINTR {
		return fmt.Errorf("ScanPackOwners: %s", st)
	}
	if repair {
		if err := flush(); err != nil {
			return err
		}
	}
	if scanned > 0 || missing > 0 || inconsistent > 0 {
		if repair {
			logger.Infof("pack deferred metadata: scanned %d owner hints, repaired %d missing chunk-list entries, skipped %d stale/covered owner hints",
				scanned, repaired, inconsistent)
		} else {
			logger.Infof("pack deferred metadata: scanned %d owner hints, found %d missing chunk-list entries, skipped %d stale/covered owner hints (run fsck --repair to rebuild missing entries)",
				scanned, missing, inconsistent)
		}
	}
	return nil
}

type packOwnerRange struct {
	start uint32
	end   uint32
}

func packOwnerRangeOverlaps(accepted map[meta.Ino]map[uint32][]packOwnerRange, ino meta.Ino, indx, start, end uint32) bool {
	byChunk := accepted[ino]
	if byChunk == nil {
		return false
	}
	for _, r := range byChunk[indx] {
		if start < r.end && end > r.start {
			return true
		}
	}
	return false
}

func packOwnerAcceptRange(accepted map[meta.Ino]map[uint32][]packOwnerRange, ino meta.Ino, indx, start, end uint32) {
	byChunk := accepted[ino]
	if byChunk == nil {
		byChunk = make(map[uint32][]packOwnerRange)
		accepted[ino] = byChunk
	}
	byChunk[indx] = append(byChunk[indx], packOwnerRange{start: start, end: end})
}

type packOwnerState uint8

const (
	packOwnerMissing packOwnerState = iota
	packOwnerLinked
	packOwnerStale
)

func packOwnerRepairState(m meta.Meta, owner meta.PackedSliceOwner) (packOwnerState, error) {
	var attr meta.Attr
	if st := m.GetAttr(meta.Background(), owner.Inode, &attr); st != 0 {
		if st == syscall.ENOENT {
			return packOwnerStale, nil
		}
		return packOwnerStale, st
	}
	if attr.Typ != meta.TypeFile {
		return packOwnerStale, nil
	}
	end := uint64(owner.Indx)*meta.ChunkSize + uint64(owner.Off) + uint64(owner.Size)
	if attr.Length < end {
		return packOwnerStale, nil
	}

	var ss []meta.Slice
	if st := m.Read(meta.Background(), owner.Inode, owner.Indx, &ss); st != 0 {
		if st == syscall.ENOENT {
			return packOwnerMissing, nil
		}
		return packOwnerStale, st
	}
	targetStart := uint64(owner.Off)
	targetEnd := targetStart + uint64(owner.Size)
	var pos uint64
	for _, s := range ss {
		next := pos + uint64(s.Len)
		if s.Id == owner.SliceId && pos == targetStart && s.Off == 0 && s.Size == owner.Size && s.Len == owner.Size {
			return packOwnerLinked, nil
		}
		if s.Len > 0 && pos < targetEnd && next > targetStart {
			return packOwnerStale, nil
		}
		pos = next
	}
	return packOwnerMissing, nil
}
