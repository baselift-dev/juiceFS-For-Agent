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

// Small-file packing (RFC-2, Phase 1) stubs for the KV/TKV engine.
//
// KV parity is deferred to Phase 3/4; these stubs return ENOTSUP so that
// the engine still satisfies the Meta interface and compiles. Same behavior
// as the SQL stubs -- see sql_pack.go for rationale.

import (
	"syscall"
	"time"
)

func (m *kvMeta) SupportsPackedSlices() bool { return false }

// RegisterPack is not implemented for KV yet. Returns ENOTSUP.
func (m *kvMeta) RegisterPack(ctx Context, packId uint64, packSize uint32, entries []PackedSlice) syscall.Errno {
	return syscall.ENOTSUP
}

// LookupPackedSlice always returns ENOENT for KV.
func (m *kvMeta) LookupPackedSlice(ctx Context, sliceId uint64, out *PackedSlice) syscall.Errno {
	return syscall.ENOENT
}

// ReleasePackedSlice returns ENOENT (no packed slices exist for KV).
func (m *kvMeta) ReleasePackedSlice(ctx Context, sliceId uint64) (uint64, int64, uint32, syscall.Errno) {
	return 0, 0, 0, syscall.ENOENT
}

// ScanPacks is a no-op for KV: nothing was ever registered.
func (m *kvMeta) ScanPacks(ctx Context,
	walker func(packId uint64, packSize uint32, totalSlices, liveSlices uint32) bool) syscall.Errno {
	return 0
}

func (m *kvMeta) ScanPackedSlices(ctx Context, walker func(slice PackedSlice) bool) syscall.Errno {
	return 0
}

func (m *kvMeta) ScanPackOwners(ctx Context, walker func(owner PackedSliceOwner) bool) syscall.Errno {
	return 0
}

// DeletePack is a no-op for KV: nothing was ever registered.
func (m *kvMeta) DeletePack(ctx Context, packId uint64) syscall.Errno {
	return 0
}

// WriteBatch (RFC-3 Phase C) commits N slice placements in ONE kv
// transaction instead of N serial doWrite txns.
//
// Batching strategy:
//   - Group entries by inode (see groupWriteBatch); each inode's node
//     record is read once, updated once — regardless of how many slices
//     the pack carried for it.
//   - All reads go through a single tx.gets(...) call so kv drivers
//     that support batched point-gets (TiKV BatchGet, etcd Txn) do one
//     roundtrip; drivers that don't still benefit from the single
//     transaction (one commit instead of N).
//   - Chunk-list appends for the same (inode, indx) are coalesced into
//     one tx.set with all new slices appended in (Indx, Off) order.
//
// Consistency: unlike the serial fallback this batch IS atomic on KV
// (single transaction). That's stronger than the interface requires —
// callers must still tolerate partial success because the Redis
// implementation is pipelined, not transactional.
//
// What is deliberately NOT done here (matches redisMeta.WriteBatch):
//   - no quota check (packer traffic already passed the vfs-level
//     write checks when the data was accepted);
//   - no compaction trigger (pack slices are small and freshly
//     written; the regular write path still triggers compaction for
//     legacy writes);
//   - no dirStat/parent propagation (usedSpace is updated; per-dir
//     stats catch up via the background dirStat flusher).
func (m *kvMeta) WriteBatch(ctx Context, entries []WriteBatchEntry) syscall.Errno {
	if len(entries) == 0 {
		return 0
	}
	groups := groupWriteBatch(entries)
	inos := uniqueInodes(groups)

	var totalSpace int64
	err := m.txn(ctx, func(tx *kvTxn) error {
		totalSpace = 0
		// ---- one batched read for every key we need ----
		// Layout: for group i, keys[2i] = inodeKey, then chunk keys
		// follow after all inode keys (chunk key count varies per
		// group, so we build an index map).
		keys := make([][]byte, 0, len(groups)*2)
		for _, g := range groups {
			keys = append(keys, m.inodeKey(g.inode))
		}
		type chunkRef struct {
			gi   int    // group index
			indx uint32 // chunk index
		}
		chunkRefs := make([]chunkRef, 0, len(entries))
		seen := make(map[uint64]bool, len(entries)) // (gi<<32|indx) dedup
		for gi, g := range groups {
			for _, e := range g.entries {
				k := uint64(gi)<<32 | uint64(e.Indx)
				if !seen[k] {
					seen[k] = true
					chunkRefs = append(chunkRefs, chunkRef{gi: gi, indx: e.Indx})
					keys = append(keys, m.chunkKey(g.inode, e.Indx))
				}
			}
		}
		rs := tx.gets(keys...)

		// ---- apply per-inode attr updates ----
		attrs := make([]*Attr, len(groups))
		for gi, g := range groups {
			buf := rs[gi]
			if buf == nil {
				// Inode gone (unlinked while pack was in flight). Skip
				// this group; the slice payload stays in the pack and
				// pack GC reclaims it later. Same policy as Redis.
				logger.Warnf("WriteBatch: inode %d missing, skipping %d entries", g.inode, len(g.entries))
				continue
			}
			attr := new(Attr)
			m.parseAttr(buf, attr)
			if attr.Typ != TypeFile {
				logger.Warnf("WriteBatch: inode %d is not a file (type %d), skipping", g.inode, attr.Typ)
				continue
			}
			if newLen := batchNewLength(&g); newLen > attr.Length {
				totalSpace += align4K(newLen) - align4K(attr.Length)
				attr.Length = newLen
				tx.set(m.inodeKey(g.inode), m.marshal(attr))
			}
			attrs[gi] = attr
		}

		// ---- coalesced chunk-list appends ----
		// chunkRefs entries appear in (group, first-seen indx) order;
		// entries within a group are already (Indx, Off)-sorted, so
		// appending group-entries filtered by indx preserves write
		// order.
		for ci, cr := range chunkRefs {
			g := &groups[cr.gi]
			if attrs[cr.gi] == nil {
				continue // group skipped above
			}
			old := rs[len(groups)+ci]
			if len(old)%sliceBytes != 0 {
				logger.Errorf("WriteBatch: invalid chunk value inode %d indx %d len %d, skipping",
					g.inode, cr.indx, len(old))
				continue
			}
			val := old
			for _, e := range g.entries {
				if e.Indx != cr.indx {
					continue
				}
				val = append(val, marshalSlice(e.Off, e.Slice.Id, e.Slice.Size, e.Slice.Off, e.Slice.Len)...)
			}
			tx.set(m.chunkKey(g.inode, cr.indx), val)
		}
		return nil
	}, inos...)
	if err != nil {
		return errno(err)
	}
	if totalSpace != 0 {
		m.updateStats(totalSpace, 0)
	}
	m.postWriteBatch(entries)
	return 0
}

// SetInodeLen (Phase C) — KV fallback: same SetAttr-based approach as
// the SQL backend. Slower than the Redis version but keeps
// --pack-defer-meta-write functional on KV backends.
func (m *kvMeta) SetInodeLen(ctx Context, inode Ino, length uint64, mtime time.Time) syscall.Errno {
	var attr Attr
	attr.Length = length
	attr.Mtime = mtime.Unix()
	attr.Mtimensec = uint32(mtime.Nanosecond())
	return m.SetAttr(ctx, inode, SetAttrMtime, 0, &attr)
}
