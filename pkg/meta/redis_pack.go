//go:build !noredis
// +build !noredis

/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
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

package meta

// Small-file packing (RFC-2) storage layer for Redis engine.
//
// Three Redis keys are added:
//
//  1. packedSlices ("psl", HashSet)
//     field = slice id (decimal string)
//     value = 24-byte PackedSlice encoding (see marshalPackedSlice below)
//     Meaning: this slice's payload lives inside a packed object.
//
//  2. packRefs ("pref", HashSet)
//     field = pack id (decimal string)
//     value = 12-byte packRef encoding:
//              PackSize(4) + TotalSlices(4) + LiveSlices(4)
//     Meaning: how many slices are inside this pack and how many are still live.
//
//  3. packedSliceOwners ("pown", HashSet)
//     field = slice id (decimal string)
//     value = 40-byte PackedSliceOwner encoding
//     Meaning: recovery hint for pack-defer-meta-write fsck repair.
//
// Both keys are prefixed with the redisMeta.prefix, matching the pattern
// established by sliceRefs / chunkKey / etc.
//
// Correctness invariants:
//   - RegisterPack writes packRefs then packedSlices, atomically inside a
//     single TxPipelined (both succeed or both fail).
//   - ReleasePackedSlice reads (HGET packedSlices) then decrements
//     packRefs.LiveSlices, then HDel packedSlices. This is done inside a
//     WATCH/MULTI/EXEC txn against packRefs and packedSlices to prevent
//     concurrent releases from underflowing LiveSlices.
//   - Deletion of the packed object itself is caller's responsibility when
//     LiveSlices reaches 0 (see doDeleteSlice for how baseMeta wires this).

import (
	"context"
	"encoding/binary"
	"strconv"
	"syscall"
	"time"

	chunkpkg "github.com/juicedata/juicefs/pkg/chunk"
	"github.com/redis/go-redis/v9"
)

func (m *redisMeta) SupportsPackedSlices() bool { return true }

// packedSlicesKey returns the redis key of the HashSet mapping slice id ->
// PackedSlice encoding.
func (m *redisMeta) packedSlicesKey() string {
	return m.prefix + "psl"
}

// packedSliceOwnersKey returns the redis key of the HashSet mapping slice id
// -> owner hint for deferred metadata recovery.
func (m *redisMeta) packedSliceOwnersKey() string {
	return m.prefix + "pown"
}

// packRefsKey returns the redis key of the HashSet mapping pack id ->
// packRef encoding (PackSize + TotalSlices + LiveSlices).
func (m *redisMeta) packRefsKey() string {
	return m.prefix + "pref"
}

// packedSliceField encodes a slice id as the hash field for packedSlices.
// We use base-10 decimal to keep debug-ability (redis-cli output is readable).
func packedSliceField(sliceId uint64) string {
	return strconv.FormatUint(sliceId, 10)
}

// packRefField encodes a pack id as the hash field for packRefs.
func packRefField(packId uint64) string {
	return strconv.FormatUint(packId, 10)
}

// marshalPackedSlice serializes a PackedSlice into the 24-byte value stored
// in the packedSlices HashSet. Layout:
//
//	[0:8]   SliceId (uint64, big-endian)
//	[8:12]  Size    (uint32, big-endian)
//	[12:20] PackId  (uint64, big-endian)
//	[20:24] Offset  (uint32, big-endian)
//
// PackSize is intentionally NOT stored here; it is looked up from packRefs.
func marshalPackedSlice(p PackedSlice) []byte {
	buf := make([]byte, PackedSliceBytes)
	binary.BigEndian.PutUint64(buf[0:8], p.SliceId)
	binary.BigEndian.PutUint32(buf[8:12], p.Size)
	binary.BigEndian.PutUint64(buf[12:20], p.PackId)
	binary.BigEndian.PutUint32(buf[20:24], p.Offset)
	return buf
}

// unmarshalPackedSlice is the inverse of marshalPackedSlice. Returns false
// if the buffer is malformed.
func unmarshalPackedSlice(buf []byte, out *PackedSlice) bool {
	if len(buf) != PackedSliceBytes {
		return false
	}
	out.SliceId = binary.BigEndian.Uint64(buf[0:8])
	out.Size = binary.BigEndian.Uint32(buf[8:12])
	out.PackId = binary.BigEndian.Uint64(buf[12:20])
	out.Offset = binary.BigEndian.Uint32(buf[20:24])
	// PackSize is filled in by the caller from packRefs.
	return true
}

const packedSliceOwnerBytes = 40

func marshalPackedSliceOwner(p PackedSlice) []byte {
	buf := make([]byte, packedSliceOwnerBytes)
	binary.BigEndian.PutUint64(buf[0:8], p.PackId)
	binary.BigEndian.PutUint64(buf[8:16], uint64(p.OwnerInode))
	binary.BigEndian.PutUint32(buf[16:20], p.OwnerIndx)
	binary.BigEndian.PutUint32(buf[20:24], p.OwnerOff)
	binary.BigEndian.PutUint32(buf[24:28], p.Size)
	binary.BigEndian.PutUint64(buf[28:36], uint64(p.OwnerMtimeUnix))
	binary.BigEndian.PutUint32(buf[36:40], p.OwnerMtimeNsec)
	return buf
}

func unmarshalPackedSliceOwner(sliceId uint64, buf []byte, out *PackedSliceOwner) bool {
	if len(buf) != packedSliceOwnerBytes {
		return false
	}
	out.SliceId = sliceId
	out.PackId = binary.BigEndian.Uint64(buf[0:8])
	out.Inode = Ino(binary.BigEndian.Uint64(buf[8:16]))
	out.Indx = binary.BigEndian.Uint32(buf[16:20])
	out.Off = binary.BigEndian.Uint32(buf[20:24])
	out.Size = binary.BigEndian.Uint32(buf[24:28])
	out.MtimeUnix = int64(binary.BigEndian.Uint64(buf[28:36]))
	out.MtimeNsec = binary.BigEndian.Uint32(buf[36:40])
	return true
}

// packRefBytes is the on-wire size of a packRef record: 12 bytes.
const packRefBytes = 12

// marshalPackRef encodes (packSize, totalSlices, liveSlices) into 12 bytes.
func marshalPackRef(packSize, totalSlices, liveSlices uint32) []byte {
	buf := make([]byte, packRefBytes)
	binary.BigEndian.PutUint32(buf[0:4], packSize)
	binary.BigEndian.PutUint32(buf[4:8], totalSlices)
	binary.BigEndian.PutUint32(buf[8:12], liveSlices)
	return buf
}

// unmarshalPackRef is the inverse. Returns false if malformed.
func unmarshalPackRef(buf []byte, packSize, totalSlices, liveSlices *uint32) bool {
	if len(buf) != packRefBytes {
		return false
	}
	*packSize = binary.BigEndian.Uint32(buf[0:4])
	*totalSlices = binary.BigEndian.Uint32(buf[4:8])
	*liveSlices = binary.BigEndian.Uint32(buf[8:12])
	return true
}

// RegisterPack implements Meta.RegisterPack for the Redis engine.
//
// Atomically populates packRefs[packId] and packedSlices[sliceId] for each
// entry inside a single TxPipelined. If the pack id already exists in
// packRefs (e.g. retry after a partially failed prior call) the call fails
// with syscall.EEXIST -- upper layers must retry with a fresh pack id.
func (m *redisMeta) RegisterPack(ctx Context, packId uint64, packSize uint32, entries []PackedSlice) syscall.Errno {
	if !m.getFormat().PackSmallFiles {
		return syscall.ENOTSUP
	}
	if len(entries) == 0 {
		return syscall.EINVAL
	}
	if packSize == 0 {
		return syscall.EINVAL
	}
	// Validate entries: SliceIds must be unique inside this call, offsets
	// must fit into packSize, all sizes > 0.
	seen := make(map[uint64]struct{}, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.SliceId == 0 || e.Size == 0 {
			return syscall.EINVAL
		}
		if e.PackId != packId {
			return syscall.EINVAL
		}
		if uint64(e.Offset)+uint64(e.Size) > uint64(packSize) {
			return syscall.EINVAL
		}
		if _, dup := seen[e.SliceId]; dup {
			return syscall.EINVAL
		}
		seen[e.SliceId] = struct{}{}
	}

	rctx := ctx
	prefField := packRefField(packId)

	// Use m.txn() so we get automatic retry on TxFailedErr (WATCH races).
	err := m.txn(rctx, func(tx *redis.Tx) error {
		exists, err := tx.HExists(rctx, m.packRefsKey(), prefField).Result()
		if err != nil {
			return err
		}
		if exists {
			return syscall.EEXIST
		}
		_, err = tx.TxPipelined(rctx, func(pipe redis.Pipeliner) error {
			// Write packRef first (liveSlices = totalSlices initially).
			n := uint32(len(entries))
			pipe.HSet(rctx, m.packRefsKey(), prefField, marshalPackRef(packSize, n, n))
			// Then bulk-set packedSlices entries.
			pairs := make([]interface{}, 0, 2*len(entries))
			ownerPairs := make([]interface{}, 0, 2*len(entries))
			for i := range entries {
				pairs = append(pairs, packedSliceField(entries[i].SliceId), marshalPackedSlice(entries[i]))
				if entries[i].OwnerInode != 0 {
					ownerPairs = append(ownerPairs, packedSliceField(entries[i].SliceId), marshalPackedSliceOwner(entries[i]))
				}
			}
			pipe.HSet(rctx, m.packedSlicesKey(), pairs...)
			if len(ownerPairs) > 0 {
				pipe.HSet(rctx, m.packedSliceOwnersKey(), ownerPairs...)
			}
			return nil
		})
		return err
	}, m.packRefsKey(), m.packedSlicesKey(), m.packedSliceOwnersKey())
	if err != nil {
		if err == syscall.EEXIST {
			return syscall.EEXIST
		}
		return errno(err)
	}
	return 0
}

// LookupPackedSlice implements Meta.LookupPackedSlice. Fills *out with the
// slice's pack placement (including PackSize looked up from packRefs).
// Returns syscall.ENOENT if not packed.
func (m *redisMeta) LookupPackedSlice(ctx Context, sliceId uint64, out *PackedSlice) syscall.Errno {
	if out == nil {
		return syscall.EINVAL
	}
	rctx := ctx
	raw, err := m.rdb.HGet(rctx, m.packedSlicesKey(), packedSliceField(sliceId)).Bytes()
	if err == redis.Nil {
		return syscall.ENOENT
	}
	if err != nil {
		return errno(err)
	}
	if !unmarshalPackedSlice(raw, out) {
		return syscall.EIO
	}
	// Fill in PackSize from packRefs.
	refRaw, err := m.rdb.HGet(rctx, m.packRefsKey(), packRefField(out.PackId)).Bytes()
	if err == redis.Nil {
		// Corrupt state: packedSlices entry points to a pack that has no
		// ref record. Treat as ENOENT so callers fall back to the legacy
		// per-slice object path; caller may want to log.
		return syscall.ENOENT
	}
	if err != nil {
		return errno(err)
	}
	var packSize, total, live uint32
	if !unmarshalPackRef(refRaw, &packSize, &total, &live) {
		return syscall.EIO
	}
	out.PackSize = packSize
	return 0
}

// ReleasePackedSlice implements Meta.ReleasePackedSlice.
//
// Atomically:
//  1. reads packedSlices[sliceId] to discover its pack id,
//  2. HDel packedSlices[sliceId],
//  3. decrements packRefs[packId].LiveSlices by 1.
//
// Returns (packId, remainingLive, packSize, 0) on success. Caller MUST delete
// the packed object from object storage when remainingLive == 0 (this is not
// done here because the object storage handle lives in the chunk layer).
//
// Returns syscall.ENOENT if the slice is not packed.
func (m *redisMeta) ReleasePackedSlice(ctx Context, sliceId uint64) (uint64, int64, uint32, syscall.Errno) {
	rctx := ctx
	var packId uint64
	var remainingLive int64
	var packSize uint32

	err := m.txn(rctx, func(tx *redis.Tx) error {
		sliceField := packedSliceField(sliceId)
		raw, err := tx.HGet(rctx, m.packedSlicesKey(), sliceField).Bytes()
		if err == redis.Nil {
			return syscall.ENOENT
		}
		if err != nil {
			return err
		}
		var p PackedSlice
		if !unmarshalPackedSlice(raw, &p) {
			return syscall.EIO
		}
		packId = p.PackId

		refField := packRefField(p.PackId)
		refRaw, err := tx.HGet(rctx, m.packRefsKey(), refField).Bytes()
		if err == redis.Nil {
			// Corrupt: packedSlices without a matching packRefs. Still
			// remove the packedSlices entry so we don't leak it.
			_, derr := tx.TxPipelined(rctx, func(pipe redis.Pipeliner) error {
				pipe.HDel(rctx, m.packedSlicesKey(), sliceField)
				pipe.HDel(rctx, m.packedSliceOwnersKey(), sliceField)
				return nil
			})
			if derr != nil {
				return derr
			}
			return syscall.EIO
		}
		if err != nil {
			return err
		}
		var pSize, total, live uint32
		if !unmarshalPackRef(refRaw, &pSize, &total, &live) {
			return syscall.EIO
		}
		if live == 0 {
			// Someone else already released the last slice. Return
			// ENOENT so the caller doesn't try to double-delete the pack.
			return syscall.ENOENT
		}
		newLive := live - 1
		packSize = pSize
		remainingLive = int64(newLive)

		_, err = tx.TxPipelined(rctx, func(pipe redis.Pipeliner) error {
			pipe.HDel(rctx, m.packedSlicesKey(), sliceField)
			pipe.HDel(rctx, m.packedSliceOwnersKey(), sliceField)
			if newLive == 0 {
				// Also remove the pack ref record; caller deletes the
				// packed object out-of-band.
				pipe.HDel(rctx, m.packRefsKey(), refField)
			} else {
				pipe.HSet(rctx, m.packRefsKey(), refField, marshalPackRef(pSize, total, newLive))
			}
			return nil
		})
		return err
	}, m.packedSlicesKey(), m.packRefsKey(), m.packedSliceOwnersKey())
	if err != nil {
		if e, ok := err.(syscall.Errno); ok {
			return 0, 0, 0, e
		}
		return 0, 0, 0, errno(err)
	}
	return packId, remainingLive, packSize, 0
}

// ScanPacks implements Meta.ScanPacks. Uses HSCAN to stream packRefs
// entries in batches of 512 fields.
//
// walker sees each pack at most once. Concurrent RegisterPack /
// ReleasePackedSlice calls may or may not be observed. Returns
// syscall.EINTR if walker returns false (early termination signal).
func (m *redisMeta) ScanPacks(ctx Context,
	walker func(packId uint64, packSize uint32, totalSlices, liveSlices uint32) bool) syscall.Errno {
	rctx := Background()
	if ctx != nil {
		rctx = ctx
	}
	stopped := false
	corrupt := false
	err := m.hscan(rctx, m.packRefsKey(), func(kvs []string) error {
		for i := 0; i+1 < len(kvs); i += 2 {
			field, val := kvs[i], kvs[i+1]
			packId, e := strconv.ParseUint(field, 10, 64)
			if e != nil {
				logger.Warnf("ScanPacks: bad packRef field %q: %s", field, e)
				corrupt = true
				return syscall.EIO
			}
			var packSize, total, live uint32
			if !unmarshalPackRef([]byte(val), &packSize, &total, &live) {
				logger.Warnf("ScanPacks: malformed packRef value for pack %d (%d bytes)",
					packId, len(val))
				corrupt = true
				return syscall.EIO
			}
			if !walker(packId, packSize, total, live) {
				stopped = true
				return syscall.EINTR
			}
			if rctx.Canceled() {
				stopped = true
				return rctx.Err()
			}
		}
		return nil
	})
	if err != nil {
		if corrupt {
			return syscall.EIO
		}
		if stopped {
			return syscall.EINTR
		}
		return errno(err)
	}
	return 0
}

func (m *redisMeta) ScanPackedSlices(ctx Context, walker func(slice PackedSlice) bool) syscall.Errno {
	rctx := Background()
	if ctx != nil {
		rctx = ctx
	}
	stopped := false
	corrupt := false
	err := m.hscan(rctx, m.packedSlicesKey(), func(kvs []string) error {
		for i := 0; i+1 < len(kvs); i += 2 {
			field, val := kvs[i], kvs[i+1]
			sliceId, e := strconv.ParseUint(field, 10, 64)
			if e != nil {
				logger.Warnf("ScanPackedSlices: bad slice field %q: %s", field, e)
				corrupt = true
				return syscall.EIO
			}
			var slice PackedSlice
			if !unmarshalPackedSlice([]byte(val), &slice) || slice.SliceId != sliceId {
				logger.Warnf("ScanPackedSlices: malformed placement for slice %d (%d bytes)", sliceId, len(val))
				corrupt = true
				return syscall.EIO
			}
			if !walker(slice) {
				stopped = true
				return syscall.EINTR
			}
			if rctx.Canceled() {
				stopped = true
				return rctx.Err()
			}
		}
		return nil
	})
	if err != nil {
		if corrupt {
			return syscall.EIO
		}
		if stopped {
			return syscall.EINTR
		}
		return errno(err)
	}
	return 0
}

func (m *redisMeta) ScanPackOwners(ctx Context, walker func(owner PackedSliceOwner) bool) syscall.Errno {
	rctx := Background()
	if ctx != nil {
		rctx = ctx
	}
	stopped := false
	corrupt := false
	err := m.hscan(rctx, m.packedSliceOwnersKey(), func(kvs []string) error {
		for i := 0; i+1 < len(kvs); i += 2 {
			field, val := kvs[i], kvs[i+1]
			sliceId, e := strconv.ParseUint(field, 10, 64)
			if e != nil {
				logger.Warnf("ScanPackOwners: bad owner field %q: %s", field, e)
				corrupt = true
				return syscall.EIO
			}
			var owner PackedSliceOwner
			if !unmarshalPackedSliceOwner(sliceId, []byte(val), &owner) {
				logger.Warnf("ScanPackOwners: malformed owner value for slice %d (%d bytes)",
					sliceId, len(val))
				corrupt = true
				return syscall.EIO
			}
			if !walker(owner) {
				stopped = true
				return syscall.EINTR
			}
			if rctx.Canceled() {
				stopped = true
				return rctx.Err()
			}
		}
		return nil
	})
	if err != nil {
		if corrupt {
			return syscall.EIO
		}
		if stopped {
			return syscall.EINTR
		}
		return errno(err)
	}
	return 0
}

// DeletePack implements Meta.DeletePack. Removes the packRefs record for
// packId. Idempotent: returns 0 if the record does not exist.
//
// This is a repair primitive intended for fsck --repair; the normal GC
// flow relies on ReleasePackedSlice already removing packRefs when
// liveSlices reaches zero.
//
// If liveSlices > 0 at call time, returns EBUSY without deleting anything
// (safety against accidentally destroying a live pack's metadata during
// manual repair). Callers who really want to force-delete should first
// call ReleasePackedSlice for each still-live sliceId.
func (m *redisMeta) DeletePack(ctx Context, packId uint64) syscall.Errno {
	if packId == 0 {
		return syscall.EINVAL
	}
	rctx := Background()
	if ctx != nil {
		rctx = ctx
	}
	refField := packRefField(packId)

	err := m.txn(rctx, func(tx *redis.Tx) error {
		val, e := tx.HGet(rctx, m.packRefsKey(), refField).Result()
		if e == redis.Nil {
			return nil // idempotent no-op
		}
		if e != nil {
			return e
		}
		var packSize, total, live uint32
		if !unmarshalPackRef([]byte(val), &packSize, &total, &live) {
			// Corrupted record; nuke it (fsck use case).
			logger.Warnf("DeletePack: nuking malformed packRef for pack %d", packId)
		} else if live > 0 {
			return syscall.EBUSY
		}
		_, e = tx.TxPipelined(rctx, func(pipe redis.Pipeliner) error {
			pipe.HDel(rctx, m.packRefsKey(), refField)
			return nil
		})
		return e
	}, m.packRefsKey())

	if err != nil {
		if e, ok := err.(syscall.Errno); ok {
			return e
		}
		return errno(err)
	}
	return 0
}

// ScanPackedSlices, LookupPackByID and related read-only helpers used by
// the pack read-ahead path (RFC-2 Phase 5).

// LookupPackByID returns the pack size stored in packRefs for a given
// pack id. Returns (0, ErrPackedSliceNotFound) if the pack does not
// exist. This is a single HGET; safe to call from a hot path (read
// prefetcher).
//
// This method satisfies the packByIDer interface expected by
// pkg/chunk.packerSet.LookupPackByID.
func (m *redisMeta) LookupPackByID(ctx context.Context, packId uint64) (uint32, error) {
	if !m.getFormat().PackSmallFiles {
		return 0, chunkpkg.ErrPackedSliceNotFound
	}
	raw, err := m.rdb.HGet(ctx, m.packRefsKey(), packRefField(packId)).Bytes()
	if err == redis.Nil {
		return 0, chunkpkg.ErrPackedSliceNotFound
	}
	if err != nil {
		return 0, err
	}
	var packSize, total, live uint32
	if !unmarshalPackRef(raw, &packSize, &total, &live) {
		return 0, syscall.EIO
	}
	return packSize, nil
}

// WriteBatch (RFC-3 Phase C) commits N slice-metadata writes in one
// grouped WATCH/MULTI transaction instead of N serial Write calls.
//
// Contract:
//   - All entries must already have valid slice IDs (allocated via
//     NewSlice); the caller is the packer, which just uploaded the pack.
//   - We WATCH every touched inode key and retry on conflicts so the
//     attr SET cannot clobber link/unlink/chmod/etc. that lands between
//     our GET and EXEC.
//   - If an inode disappeared or is no longer a file, only that inode's
//     entries are skipped. Other live entries in the pack still commit.
//   - On a real transaction/backend error, no pending entries are evicted;
//     the packer keeps read-side pending payloads and fsck can reconcile
//     the registered pack owner hints after a crash/restart.
//
// Why this is faster than N doWrites:
//   - doWrite per entry ~= WATCH + GET inode + MULTI + RPUSH + SET inode
//     (+ IncrBy usedSpace) + EXEC + UNWATCH = 4 network RTTs.
//   - WriteBatch(N) groups by inode, reads each inode attr once under
//     WATCH, then issues one TxPipelined body with all RPUSH operations
//     and one SET per live inode. It preserves the batched roundtrip
//     profile while keeping attr updates conflict-safe.
func (m *redisMeta) WriteBatch(ctx Context, entries []WriteBatchEntry) syscall.Errno {
	if len(entries) == 0 {
		return 0
	}
	groups := groupWriteBatch(entries)
	keys := make([]string, len(groups))
	for i, g := range groups {
		keys[i] = m.inodeKey(g.inode)
	}

	type upd struct {
		group *writeBatchGroup
		attr  Attr
	}
	var committed []WriteBatchEntry

	err := m.txn(ctx, func(tx *redis.Tx) error {
		updates := make([]upd, 0, len(groups))
		var totalDelta int64
		for i := range groups {
			g := &groups[i]
			buf, err := tx.Get(ctx, m.inodeKey(g.inode)).Bytes()
			if err != nil {
				if err == redis.Nil {
					logger.Debugf("WriteBatch: inode %d disappeared; skip %d entries", g.inode, len(g.entries))
					continue
				}
				logger.Warnf("WriteBatch: get inode %d: %s", g.inode, err)
				return err
			}
			var a Attr
			m.parseAttr(buf, &a)
			if a.Typ != TypeFile {
				logger.Debugf("WriteBatch: inode %d is not TypeFile (got %d); skip %d entries", g.inode, a.Typ, len(g.entries))
				continue
			}
			newLen := batchNewLength(g)
			if newLen > a.Length {
				delta := align4K(newLen) - align4K(a.Length)
				totalDelta += delta
				a.Length = newLen
				updates = append(updates, upd{group: g, attr: a})
			} else {
				updates = append(updates, upd{group: g, attr: a})
			}
			updates[len(updates)-1].attr = a
		}

		if len(updates) == 0 {
			committed = nil
			return nil
		}
		attemptCommitted := make([]WriteBatchEntry, 0, len(entries))
		_, err := tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			for i := range updates {
				u := &updates[i]
				for _, e := range u.group.entries {
					pipe.RPush(ctx, m.chunkKey(e.Inode, e.Indx),
						marshalSlice(e.Off, e.Slice.Id, e.Slice.Size, e.Slice.Off, e.Slice.Len))
					attemptCommitted = append(attemptCommitted, *e)
				}
				pipe.Set(ctx, m.inodeKey(u.group.inode), m.marshal(&u.attr), 0)
			}
			if totalDelta > 0 {
				pipe.IncrBy(ctx, m.usedSpaceKey(), totalDelta)
			}
			return nil
		})
		if err == nil {
			committed = attemptCommitted
		}
		return err
	}, keys...)
	if err != nil {
		logger.Warnf("WriteBatch: transaction failed: %s", err)
		return errno(err)
	}
	m.postWriteBatch(committed)
	return 0
}

// SetInodeLen (RFC-3 Phase C) is the close-time attr fast-path. It
// updates only inode.Length and inode.Mtime, keeping mode/uid/gid/etc.
// untouched. Uses 2 Redis roundtrips (GET+SET) vs the 5 RTTs of the
// full m.Write path.
//
// Called by vfs's chunkWriter.commitThread in the skipMetaWrite branch —
// i.e. when the packer has taken over responsibility for the chunk list
// but the caller still needs the file's length visible before close
// returns to userspace.
//
// Contract (see interface.go): overwrite Length + Mtime only. Length is
// monotonically increasing; a SET with a smaller Length than the current
// value is a no-op (guards against out-of-order writes racing against
// truncate).
func (m *redisMeta) SetInodeLen(ctx Context, inode Ino, length uint64, mtime time.Time) syscall.Errno {
	var updated *Attr
	err := m.txn(ctx, func(tx *redis.Tx) error {
		buf, err := tx.Get(ctx, m.inodeKey(inode)).Bytes()
		if err != nil {
			return err
		}
		var a Attr
		m.parseAttr(buf, &a)
		if a.Typ != TypeFile {
			return syscall.EPERM
		}

		changed := false
		if length > a.Length {
			a.Length = length
			changed = true
		}
		newMtime := mtime.Unix()
		newNsec := uint32(mtime.Nanosecond())
		if newMtime > a.Mtime || (newMtime == a.Mtime && newNsec > a.Mtimensec) {
			a.Mtime = newMtime
			a.Mtimensec = newNsec
			now := time.Now()
			a.Ctime = now.Unix()
			a.Ctimensec = uint32(now.Nanosecond())
			changed = true
		}
		if !changed {
			return nil
		}
		if _, err := tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.Set(ctx, m.inodeKey(inode), m.marshal(&a), 0)
			return nil
		}); err != nil {
			return err
		}
		a2 := a
		updated = &a2
		return nil
	}, m.inodeKey(inode))
	if err != nil {
		if err == redis.Nil {
			return syscall.ENOENT
		}
		return errno(err)
	}
	// Keep the open-file attr cache coherent (--open-cache mounts serve
	// GetAttr from it; without this the cached pre-write Length would
	// make reads see a shorter/empty file until the TTL expires).
	// of.Update also invalidates cached chunk lists when mtime moved,
	// which is exactly the semantics we want here.
	if updated != nil {
		m.of.Update(inode, updated)
	}
	return 0
}
