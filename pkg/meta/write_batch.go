/*
 * JuiceFS Phase C helpers for pack-defer-meta-write.
 */

package meta

import (
	"sort"
)

// writeBatchGroup is one inode's worth of WriteBatch entries, ordered by
// (Indx, Off). Grouping lets the SQL/KV implementations do one node-row
// read + one node-row write per inode instead of per slice, and makes
// the chunk-list appends deterministic.
type writeBatchGroup struct {
	inode   Ino
	entries []*WriteBatchEntry
}

// groupWriteBatch splits entries by inode and orders each group by
// (Indx, Off) — the order slices were produced by the writer. Group
// order itself is by inode ascending so that lock acquisition (via
// txBatchLock in the callers) and row access patterns are deterministic,
// which avoids ABBA deadlocks between two concurrent packs sharing
// inodes.
//
// The returned groups alias the input slice's entries (no copies).
func groupWriteBatch(entries []WriteBatchEntry) []writeBatchGroup {
	byIno := make(map[Ino][]*WriteBatchEntry, len(entries))
	for i := range entries {
		e := &entries[i]
		byIno[e.Inode] = append(byIno[e.Inode], e)
	}
	groups := make([]writeBatchGroup, 0, len(byIno))
	for ino, es := range byIno {
		sort.Slice(es, func(a, b int) bool {
			if es[a].Indx != es[b].Indx {
				return es[a].Indx < es[b].Indx
			}
			return es[a].Off < es[b].Off
		})
		groups = append(groups, writeBatchGroup{inode: ino, entries: es})
	}
	sort.Slice(groups, func(a, b int) bool { return groups[a].inode < groups[b].inode })
	return groups
}

// batchNewLength returns the file length implied by the furthest-
// reaching entry in a group: max over entries of
// Indx*ChunkSize + Off + Slice.Len.
func batchNewLength(g *writeBatchGroup) uint64 {
	var max uint64
	for _, e := range g.entries {
		if l := uint64(e.Indx)*ChunkSize + uint64(e.Off) + uint64(e.Slice.Len); l > max {
			max = l
		}
	}
	return max
}

// batchLatestMtime returns the (sec, nsec) of the latest mtime in the
// group — the value the inode's mtime should land on after the batch.
func batchLatestMtime(g *writeBatchGroup) (int64, uint32) {
	var sec int64
	var nsec uint32
	for _, e := range g.entries {
		if e.MtimeUnix > sec || (e.MtimeUnix == sec && e.MtimeNsec > nsec) {
			sec, nsec = e.MtimeUnix, e.MtimeNsec
		}
	}
	return sec, nsec
}

// uniqueInodes lists the distinct inodes in ascending order — handed to
// txn(...) so txBatchLock can take the per-inode mutexes in sorted
// order.
func uniqueInodes(groups []writeBatchGroup) []Ino {
	inos := make([]Ino, len(groups))
	for i, g := range groups {
		inos[i] = g.inode
	}
	return inos
}

// postWriteBatch invalidates the open-file cache entries touched by a
// committed WriteBatch. MUST be called by every backend's WriteBatch
// implementation after a successful commit and BEFORE returning to the
// packer (the packer evicts the pending-slice index right after
// WriteBatch returns; see chunk.packerSet.doFlush).
//
// Why this is load-bearing and not just a freshness nicety: with
// --open-cache enabled, baseMeta.Read serves chunk lists from
// m.of.ReadChunk and GetAttr serves attrs from the same cache. The
// normal write path invalidates via baseMeta.Write ->
// m.of.InvalidateChunk. The pack-defer path SKIPS baseMeta.Write
// entirely, so without this hook the openfile cache keeps the
// pre-write (typically empty) chunk list forever; once the packer
// evicts the pending-slice index, reads serve zero-fill. This is not
// theoretical — `npm install` on a --open-cache 5 mount read back
// package.json as NUL bytes (found on EKS, 2026-07-14).
//
// Ordering argument for the reader race (three actors: reader,
// WriteBatch, packer-evict):
//   - invalidation (I) happens before pending eviction (E), because
//     WriteBatch returns only after I, and the packer runs E after
//     WriteBatch returns;
//   - the reader queries the pending index (L) BEFORE calling
//     m.Read (R) (see vfs sliceReader.run, reordered together with
//     this fix);
//   - if L found entries: either the batch isn't committed (R may
//     serve a stale list, pending covers the bytes) or it committed
//     mid-flight (R and pending both have them — same bytes, the
//     duplicate is harmless);
//   - if L found nothing: E already ran, so I ran before it, so R
//     misses the openfile cache and reads committed metadata.
//
// Either way the reader sees the data. Removing any leg (this hook,
// or the L-before-R order) reopens the zero-fill window.
func (m *baseMeta) postWriteBatch(entries []WriteBatchEntry) {
	type inodeChunk struct {
		ino  Ino
		indx uint32
	}
	seen := make(map[inodeChunk]bool, len(entries))
	for i := range entries {
		e := &entries[i]
		k := inodeChunk{e.Inode, e.Indx}
		if seen[k] {
			continue
		}
		seen[k] = true
		m.of.InvalidateChunk(e.Inode, e.Indx)
	}
}
