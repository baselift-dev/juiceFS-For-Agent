//go:build !nosqlite || !nomysql || !nopg
// +build !nosqlite !nomysql !nopg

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

// Small-file packing (RFC-2, Phase 1) stubs for the SQL engine.
//
// SQL parity is deferred to Phase 3/4; these stubs return ENOTSUP so that
// the engine still satisfies the Meta interface and compiles. If a user
// somehow enables PackSmallFiles on a SQL-backed volume, the chunk layer
// packer will fall back to the legacy per-slice write path on ENOTSUP.

import (
	"syscall"
	"time"

	"xorm.io/xorm"
)

func (m *dbMeta) SupportsPackedSlices() bool { return false }

// RegisterPack is not implemented for SQL yet. Returns ENOTSUP.
func (m *dbMeta) RegisterPack(ctx Context, packId uint64, packSize uint32, entries []PackedSlice) syscall.Errno {
	return syscall.ENOTSUP
}

// LookupPackedSlice always returns ENOENT for SQL (no packed slices exist).
// Chunk layer readers must fall back to legacy per-slice objects on ENOENT.
func (m *dbMeta) LookupPackedSlice(ctx Context, sliceId uint64, out *PackedSlice) syscall.Errno {
	return syscall.ENOENT
}

// ReleasePackedSlice returns ENOENT (no packed slices exist for SQL).
func (m *dbMeta) ReleasePackedSlice(ctx Context, sliceId uint64) (uint64, int64, uint32, syscall.Errno) {
	return 0, 0, 0, syscall.ENOENT
}

// ScanPacks is a no-op for SQL: nothing was ever registered. Returns 0.
func (m *dbMeta) ScanPacks(ctx Context,
	walker func(packId uint64, packSize uint32, totalSlices, liveSlices uint32) bool) syscall.Errno {
	return 0
}

func (m *dbMeta) ScanPackedSlices(ctx Context, walker func(slice PackedSlice) bool) syscall.Errno {
	return 0
}

func (m *dbMeta) ScanPackOwners(ctx Context, walker func(owner PackedSliceOwner) bool) syscall.Errno {
	return 0
}

// DeletePack is a no-op for SQL: nothing was ever registered. Returns 0
// (idempotent).
func (m *dbMeta) DeletePack(ctx Context, packId uint64) syscall.Errno {
	return 0
}

// WriteBatch (RFC-3 Phase C) commits N slice placements in ONE SQL
// transaction instead of N serial doWrite txns.
//
// Batching strategy:
//   - One `SELECT ... WHERE inode IN (...) FOR UPDATE` fetches every
//     affected node row (one roundtrip instead of N).
//   - Entries are grouped by inode (groupWriteBatch); each node row is
//     updated once with the final length/mtime, regardless of how many
//     slices the pack carried for that inode.
//   - Chunk-list appends for the same (inode, indx) are coalesced into
//     ONE upsertSlice call by concatenating the marshalled slice
//     records — the chunk.slices column is just a byte-string of
//     24-byte records, so appending "abc" once equals appending
//     a, b, c separately.
//   - sliceRef rows are bulk-inserted in one INSERT.
//
// Consistency: the batch is atomic (single SQL txn) — stronger than
// the interface requires, same note as the KV implementation.
//
// Deliberately skipped (matches redisMeta.WriteBatch): quota checks,
// compaction triggers, per-dir stat deltas. usedSpace accounting is
// applied via m.updateStats after commit.
func (m *dbMeta) WriteBatch(ctx Context, entries []WriteBatchEntry) syscall.Errno {
	if len(entries) == 0 {
		return 0
	}
	groups := groupWriteBatch(entries)
	inos := uniqueInodes(groups)

	var totalSpace int64
	err := m.txn(func(s *xorm.Session) error {
		totalSpace = 0
		// ---- one batched read of all node rows ----
		var nodes []node
		if err := s.ForUpdate().In("inode", inos).Find(&nodes); err != nil {
			return err
		}
		nodeByIno := make(map[Ino]*node, len(nodes))
		for i := range nodes {
			nodeByIno[nodes[i].Inode] = &nodes[i]
		}

		for gi := range groups {
			g := &groups[gi]
			n, ok := nodeByIno[g.inode]
			if !ok {
				// Inode gone (unlinked mid-flight); skip, pack GC will
				// reclaim the payload. Same policy as Redis/KV.
				logger.Warnf("WriteBatch: inode %d missing, skipping %d entries", g.inode, len(g.entries))
				continue
			}
			if n.Type != TypeFile {
				logger.Warnf("WriteBatch: inode %d is not a file (type %d), skipping", g.inode, n.Type)
				continue
			}
			if newLen := batchNewLength(g); newLen > n.Length {
				totalSpace += align4K(newLen) - align4K(n.Length)
				n.Length = newLen
				if _, err := s.Cols("length").Update(n, &node{Inode: g.inode}); err != nil {
					return err
				}
			}

			// ---- coalesced chunk appends + slice refs ----
			// Entries are (Indx, Off)-sorted inside the group; walk
			// runs of equal Indx and upsert each run's concatenated
			// slice records in one statement.
			refs := make([]interface{}, 0, len(g.entries))
			for lo := 0; lo < len(g.entries); {
				hi := lo
				var buf []byte
				for hi < len(g.entries) && g.entries[hi].Indx == g.entries[lo].Indx {
					e := g.entries[hi]
					buf = append(buf, marshalSlice(e.Off, e.Slice.Id, e.Slice.Size, e.Slice.Off, e.Slice.Len)...)
					hi++
				}
				var insert bool
				if err := m.upsertSlice(s, g.inode, g.entries[lo].Indx, buf, &insert); err != nil {
					return err
				}
				lo = hi
			}
			for _, e := range g.entries {
				refs = append(refs, sliceRef{e.Slice.Id, e.Slice.Size, 1})
			}
			if len(refs) > 0 {
				if err := mustInsert(s, refs...); err != nil {
					return err
				}
			}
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

// SetInodeLen (Phase C) — SQL fallback uses the existing SetAttr path
// with mtime+length flags. Slower than the Redis version but keeps
// PackDeferMetaWrite functional on SQL backends.
func (m *dbMeta) SetInodeLen(ctx Context, inode Ino, length uint64, mtime time.Time) syscall.Errno {
	var attr Attr
	attr.Length = length
	attr.Mtime = mtime.Unix()
	attr.Mtimensec = uint32(mtime.Nanosecond())
	return m.SetAttr(ctx, inode, SetAttrMtime, 0, &attr)
}
