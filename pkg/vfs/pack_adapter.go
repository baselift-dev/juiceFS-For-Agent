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

package vfs

// vfs.metaPackAdapter bridges meta.Meta to chunk.PackedSliceRegistry.
//
// Rationale: pkg/chunk must not import pkg/meta (cycle). Instead, the
// chunk package defines a narrow PackedSliceRegistry interface and this
// adapter (living in pkg/vfs, which already imports both) fills it in.

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
)

// metaPackAdapter satisfies chunk.PackedSliceRegistry by delegating to a
// meta.Meta. It is stateless.
type metaPackAdapter struct {
	m              meta.Meta
	waitForCreates func([]meta.Ino) error
}

// NewMetaPackAdapter builds a chunk.PackedSliceRegistry backed by m.
// Returns an adapter unconditionally; callers that don't want packing
// simply do not pass this to cachedStore.SetPackedSliceRegistry.
func NewMetaPackAdapter(m meta.Meta) chunk.PackedSliceRegistry {
	return &metaPackAdapter{m: m}
}

// NewMetaPackAdapterWithCreateBarrier ensures deferred pack writes cannot
// reach the metadata engine before their owner inodes have been created there.
func NewMetaPackAdapterWithCreateBarrier(m meta.Meta, waitForCreates func([]meta.Ino) error) chunk.PackedSliceRegistry {
	return &metaPackAdapter{m: m, waitForCreates: waitForCreates}
}

func (a *metaPackAdapter) PackingSupported() error {
	capability, ok := a.m.(interface{ SupportsPackedSlices() bool })
	if !ok || !capability.SupportsPackedSlices() {
		return fmt.Errorf("metadata engine %q does not support packed slices", a.m.Name())
	}
	return nil
}

// NewSliceID allocates a fresh id from the same NewSlice counter used for
// regular slices (RFC-2 decision: share id-space).
func (a *metaPackAdapter) NewSliceID(ctx context.Context) (uint64, error) {
	var id uint64
	mctx := meta.NewContext(0, 0, []uint32{0})
	if st := a.m.NewSlice(mctx, &id); st != 0 {
		return 0, fmt.Errorf("meta.NewSlice: %s", st)
	}
	if id == 0 {
		return 0, errors.New("meta.NewSlice returned id=0")
	}
	return id, nil
}

// RegisterPack forwards to meta.RegisterPack, translating types between
// chunk and meta packages.
func (a *metaPackAdapter) RegisterPack(ctx context.Context, packId uint64, packSize uint32, entries []chunk.PackedSlice) error {
	mctx := meta.NewContext(0, 0, []uint32{0})
	metaEntries := make([]meta.PackedSlice, len(entries))
	for i, e := range entries {
		metaEntries[i] = meta.PackedSlice{
			SliceId:        e.SliceId,
			Size:           e.Size,
			PackId:         e.PackId,
			Offset:         e.Offset,
			OwnerInode:     meta.Ino(e.OwnerInode),
			OwnerIndx:      e.OwnerIndx,
			OwnerOff:       e.OwnerOff,
			OwnerMtimeUnix: e.OwnerMtimeUnix,
			OwnerMtimeNsec: e.OwnerMtimeNsec,
		}
	}
	if st := a.m.RegisterPack(mctx, packId, packSize, metaEntries); st != 0 {
		return fmt.Errorf("meta.RegisterPack: %s", st)
	}
	return nil
}

// LookupPackedSlice forwards to meta.LookupPackedSlice. ENOENT is translated
// to chunk.ErrPackedSliceNotFound so the reader can fall back to the legacy
// per-slice path.
func (a *metaPackAdapter) LookupPackedSlice(ctx context.Context, sliceId uint64) (chunk.PackedSlice, error) {
	mctx := meta.NewContext(0, 0, []uint32{0})
	var out meta.PackedSlice
	st := a.m.LookupPackedSlice(mctx, sliceId, &out)
	if st == syscall.ENOENT {
		return chunk.PackedSlice{}, chunk.ErrPackedSliceNotFound
	}
	if st != 0 {
		return chunk.PackedSlice{}, fmt.Errorf("meta.LookupPackedSlice: %s", st)
	}
	return chunk.PackedSlice{
		SliceId:  out.SliceId,
		Size:     out.Size,
		PackId:   out.PackId,
		Offset:   out.Offset,
		PackSize: out.PackSize,
	}, nil
}

// WriteBatch forwards to meta.WriteBatch, translating types between the
// chunk-side BatchWriteEntry (which knows nothing about meta's Slice) and
// meta.WriteBatchEntry.
//
// When --pack-defer-meta-write is enabled, this is the ONE Redis
// interaction that commits all metadata for a whole pack (typically 10-30
// files' worth). Everything upstream — inode updates, chunk lists, used
// space bookkeeping — happens in a single pipeline inside meta.WriteBatch.
func (a *metaPackAdapter) WriteBatch(ctx context.Context, entries []chunk.BatchWriteEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if a.waitForCreates != nil {
		seen := make(map[meta.Ino]struct{}, len(entries))
		inodes := make([]meta.Ino, 0, len(entries))
		for _, entry := range entries {
			inode := meta.Ino(entry.Inode)
			if inode == 0 {
				continue
			}
			if _, ok := seen[inode]; ok {
				continue
			}
			seen[inode] = struct{}{}
			inodes = append(inodes, inode)
		}
		if err := a.waitForCreates(inodes); err != nil {
			return fmt.Errorf("wait for %d pack owner creates: %w", len(inodes), err)
		}
	}
	mctx := meta.NewContext(0, 0, []uint32{0})
	metaEntries := make([]meta.WriteBatchEntry, len(entries))
	for i, e := range entries {
		metaEntries[i] = meta.WriteBatchEntry{
			Inode:     meta.Ino(e.Inode),
			Indx:      e.Indx,
			Off:       e.Off,
			Slice:     meta.Slice{Id: e.SliceId, Size: e.SliceSize, Off: e.SliceOff, Len: e.SliceLen},
			MtimeUnix: e.MtimeUnix,
			MtimeNsec: e.MtimeNsec,
		}
	}
	if st := a.m.WriteBatch(mctx, metaEntries); st != 0 {
		return fmt.Errorf("meta.WriteBatch(n=%d): %s", len(entries), st)
	}
	return nil
}

// SliceCommitted reports whether the WAL replay path can skip recovering a
// deferred owner record because the target inode already contains the slice.
func (a *metaPackAdapter) SliceCommitted(ctx context.Context, inode uint64, indx uint32, sliceId uint64) (bool, error) {
	mctx := meta.NewContext(0, 0, []uint32{0})
	var slices []meta.Slice
	st := a.m.Read(mctx, meta.Ino(inode), indx, &slices)
	if st == syscall.ENOENT {
		return true, nil
	}
	if st != 0 {
		return false, fmt.Errorf("meta.Read(%d, %d): %s", inode, indx, st)
	}
	for _, s := range slices {
		if s.Id == sliceId {
			return true, nil
		}
	}
	return false, nil
}

// Compile-time assertion that we satisfy the chunk interface.
var _ chunk.PackedSliceRegistry = (*metaPackAdapter)(nil)
var _ chunk.SliceCommitChecker = (*metaPackAdapter)(nil)
