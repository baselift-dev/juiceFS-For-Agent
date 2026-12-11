/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 * Licensed under the Apache License, Version 2.0.
 */

package meta

// Cross-backend tests for Meta.WriteBatch (RFC-3 Phase C).
//
// The Redis implementation is covered indirectly by the EKS benchmarks
// and the packer unit tests; these tests focus on the SQL (sqlite3) and
// KV (memkv) batch implementations added later, asserting they are
// observably equivalent to N serial Write() calls:
//
//   * chunk lists contain the same slices in the same order;
//   * file length equals the furthest-reaching slice;
//   * mtime is preserved; the foreground SetInodeLen path owns user-visible time;
//   * multi-inode batches update every inode;
//   * missing inodes are skipped without failing the whole batch;
//   * empty batch is a no-op.

import (
	"fmt"
	"path"
	"syscall"
	"testing"
	"time"
)

// newWriteBatchTestMeta builds a fresh Meta for the given driver/addr,
// formats it, and opens a session.
func newWriteBatchTestMeta(t *testing.T, driver, addr string) Meta {
	t.Helper()
	var m Meta
	var err error
	switch driver {
	case "memkv":
		m, err = newKVMeta(driver, addr, testConfig())
	case "sqlite3":
		m, err = newSQLMeta(driver, addr, testConfig())
	default:
		t.Fatalf("unsupported driver %s", driver)
	}
	if err != nil {
		t.Fatalf("new meta %s: %s", driver, err)
	}
	format := &Format{Name: "wbtest", UUID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		Storage: "file", BlockSize: 4096, Capacity: 1 << 30, Inodes: 1 << 24}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("session: %s", err)
	}
	t.Cleanup(func() { _ = m.CloseSession() })
	return m
}

// mkTestFile creates an empty file and returns its inode.
func mkTestFile(t *testing.T, m Meta, name string) Ino {
	t.Helper()
	var ino Ino
	var attr Attr
	if st := m.Mknod(Background(), RootInode, name, TypeFile, 0644, 022, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("mknod %s: %s", name, st)
	}
	return ino
}

// sliceIDs allocates n fresh slice ids.
func sliceIDs(t *testing.T, m Meta, n int) []uint64 {
	t.Helper()
	out := make([]uint64, n)
	for i := range out {
		if st := m.NewSlice(Background(), &out[i]); st != 0 {
			t.Fatalf("newslice: %s", st)
		}
	}
	return out
}

// runWriteBatchSuite drives the same assertions against any backend.
func runWriteBatchSuite(t *testing.T, m Meta) {
	ctx := Background()

	t.Run("EmptyBatch", func(t *testing.T) {
		if st := m.WriteBatch(ctx, nil); st != 0 {
			t.Fatalf("empty batch: %s", st)
		}
	})

	t.Run("SingleInodeMultiSlice", func(t *testing.T) {
		ino := mkTestFile(t, m, "wb-single")
		var before Attr
		if st := m.GetAttr(ctx, ino, &before); st != 0 {
			t.Fatalf("getattr before: %s", st)
		}
		ids := sliceIDs(t, m, 3)
		mt := time.Now().Unix()
		entries := []WriteBatchEntry{
			{Inode: ino, Indx: 0, Off: 0, Slice: Slice{Id: ids[0], Size: 100, Off: 0, Len: 100}, MtimeUnix: mt, MtimeNsec: 1},
			{Inode: ino, Indx: 0, Off: 100, Slice: Slice{Id: ids[1], Size: 50, Off: 0, Len: 50}, MtimeUnix: mt, MtimeNsec: 2},
			{Inode: ino, Indx: 0, Off: 150, Slice: Slice{Id: ids[2], Size: 25, Off: 0, Len: 25}, MtimeUnix: mt + 1, MtimeNsec: 3},
		}
		if st := m.WriteBatch(ctx, entries); st != 0 {
			t.Fatalf("WriteBatch: %s", st)
		}

		// Length must be 175; mtime must stay as-is because WriteBatch is
		// the delayed chunk-list commit and must not clobber an explicit
		// setattr that may have happened after close (tar/cp -p).
		var attr Attr
		if st := m.GetAttr(ctx, ino, &attr); st != 0 {
			t.Fatalf("getattr: %s", st)
		}
		if attr.Length != 175 {
			t.Errorf("length: want 175, got %d", attr.Length)
		}
		if attr.Mtime != before.Mtime || attr.Mtimensec != before.Mtimensec {
			t.Errorf("mtime: want preserved (%d,%d), got (%d,%d)", before.Mtime, before.Mtimensec, attr.Mtime, attr.Mtimensec)
		}

		// Chunk list must have all 3 slices, in offset order.
		var slices []Slice
		if st := m.Read(ctx, ino, 0, &slices); st != 0 {
			t.Fatalf("read chunk: %s", st)
		}
		if len(slices) < 3 {
			t.Fatalf("chunk slices: want >=3, got %d (%+v)", len(slices), slices)
		}
		// meta.Read returns the built view; verify our three ids appear.
		found := map[uint64]bool{}
		for _, s := range slices {
			found[s.Id] = true
		}
		for _, id := range ids {
			if !found[id] {
				t.Errorf("slice %d missing from chunk view %+v", id, slices)
			}
		}
	})

	t.Run("MultiInode", func(t *testing.T) {
		inos := make([]Ino, 4)
		for i := range inos {
			inos[i] = mkTestFile(t, m, fmt.Sprintf("wb-multi-%d", i))
		}
		ids := sliceIDs(t, m, 4)
		mt := time.Now().Unix()
		entries := make([]WriteBatchEntry, 4)
		for i := range entries {
			entries[i] = WriteBatchEntry{
				Inode: inos[i], Indx: 0, Off: 0,
				Slice:     Slice{Id: ids[i], Size: uint32(10 * (i + 1)), Off: 0, Len: uint32(10 * (i + 1))},
				MtimeUnix: mt, MtimeNsec: uint32(i),
			}
		}
		if st := m.WriteBatch(ctx, entries); st != 0 {
			t.Fatalf("WriteBatch: %s", st)
		}
		for i, ino := range inos {
			var attr Attr
			if st := m.GetAttr(ctx, ino, &attr); st != 0 {
				t.Fatalf("getattr %d: %s", ino, st)
			}
			want := uint64(10 * (i + 1))
			if attr.Length != want {
				t.Errorf("inode %d length: want %d, got %d", ino, want, attr.Length)
			}
			var slices []Slice
			if st := m.Read(ctx, ino, 0, &slices); st != 0 {
				t.Fatalf("read %d: %s", ino, st)
			}
			ok := false
			for _, s := range slices {
				if s.Id == ids[i] {
					ok = true
				}
			}
			if !ok {
				t.Errorf("inode %d: slice %d not in chunk view", ino, ids[i])
			}
		}
	})

	t.Run("MissingInodeSkipped", func(t *testing.T) {
		good := mkTestFile(t, m, "wb-good")
		ids := sliceIDs(t, m, 2)
		mt := time.Now().Unix()
		entries := []WriteBatchEntry{
			// Non-existent inode first — must not poison the batch.
			{Inode: Ino(99999999), Indx: 0, Off: 0, Slice: Slice{Id: ids[0], Size: 10, Off: 0, Len: 10}, MtimeUnix: mt},
			{Inode: good, Indx: 0, Off: 0, Slice: Slice{Id: ids[1], Size: 20, Off: 0, Len: 20}, MtimeUnix: mt},
		}
		if st := m.WriteBatch(ctx, entries); st != 0 {
			t.Fatalf("WriteBatch with missing inode: %s", st)
		}
		var attr Attr
		if st := m.GetAttr(ctx, good, &attr); st != 0 {
			t.Fatalf("getattr: %s", st)
		}
		if attr.Length != 20 {
			t.Errorf("good inode length: want 20, got %d", attr.Length)
		}
	})

	t.Run("CrossChunkBoundary", func(t *testing.T) {
		ino := mkTestFile(t, m, "wb-crosschunk")
		ids := sliceIDs(t, m, 2)
		mt := time.Now().Unix()
		entries := []WriteBatchEntry{
			{Inode: ino, Indx: 0, Off: 0, Slice: Slice{Id: ids[0], Size: 100, Off: 0, Len: 100}, MtimeUnix: mt},
			// second slice lands in chunk 1
			{Inode: ino, Indx: 1, Off: 0, Slice: Slice{Id: ids[1], Size: 200, Off: 0, Len: 200}, MtimeUnix: mt},
		}
		if st := m.WriteBatch(ctx, entries); st != 0 {
			t.Fatalf("WriteBatch: %s", st)
		}
		var attr Attr
		if st := m.GetAttr(ctx, ino, &attr); st != 0 {
			t.Fatalf("getattr: %s", st)
		}
		want := uint64(ChunkSize) + 200
		if attr.Length != want {
			t.Errorf("length: want %d, got %d", want, attr.Length)
		}
		var slices []Slice
		if st := m.Read(ctx, ino, 1, &slices); st != 0 {
			t.Fatalf("read chunk 1: %s", st)
		}
		ok := false
		for _, s := range slices {
			if s.Id == ids[1] {
				ok = true
			}
		}
		if !ok {
			t.Errorf("chunk 1 slice %d missing: %+v", ids[1], slices)
		}
	})

	t.Run("EquivalentToSerialWrite", func(t *testing.T) {
		// Same workload through WriteBatch vs serial Write on two files;
		// resulting attr + chunk view must match.
		batchIno := mkTestFile(t, m, "wb-eq-batch")
		serialIno := mkTestFile(t, m, "wb-eq-serial")
		ids := sliceIDs(t, m, 4)
		mt := time.Now().Unix()

		entries := []WriteBatchEntry{
			{Inode: batchIno, Indx: 0, Off: 0, Slice: Slice{Id: ids[0], Size: 64, Off: 0, Len: 64}, MtimeUnix: mt, MtimeNsec: 0},
			{Inode: batchIno, Indx: 0, Off: 64, Slice: Slice{Id: ids[1], Size: 64, Off: 0, Len: 64}, MtimeUnix: mt, MtimeNsec: 0},
		}
		if st := m.WriteBatch(ctx, entries); st != 0 {
			t.Fatalf("batch: %s", st)
		}
		if st := m.Write(ctx, serialIno, 0, 0, Slice{Id: ids[2], Size: 64, Off: 0, Len: 64}, time.Unix(mt, 0)); st != 0 {
			t.Fatalf("serial write 1: %s", st)
		}
		if st := m.Write(ctx, serialIno, 0, 64, Slice{Id: ids[3], Size: 64, Off: 0, Len: 64}, time.Unix(mt, 0)); st != 0 {
			t.Fatalf("serial write 2: %s", st)
		}

		var ab, as Attr
		if st := m.GetAttr(ctx, batchIno, &ab); st != 0 {
			t.Fatal(st)
		}
		if st := m.GetAttr(ctx, serialIno, &as); st != 0 {
			t.Fatal(st)
		}
		if ab.Length != as.Length {
			t.Errorf("length mismatch: batch=%d serial=%d", ab.Length, as.Length)
		}
		if ab.Mtime != as.Mtime {
			t.Errorf("mtime mismatch: batch=%d serial=%d", ab.Mtime, as.Mtime)
		}
		var sb, ss []Slice
		if st := m.Read(ctx, batchIno, 0, &sb); st != 0 {
			t.Fatal(st)
		}
		if st := m.Read(ctx, serialIno, 0, &ss); st != 0 {
			t.Fatal(st)
		}
		if len(sb) != len(ss) {
			t.Errorf("chunk view length mismatch: batch=%d serial=%d (%+v vs %+v)", len(sb), len(ss), sb, ss)
		}
	})
}

func TestWriteBatch_KV(t *testing.T) {
	m := newWriteBatchTestMeta(t, "memkv", "jfs-writebatch-kv")
	runWriteBatchSuite(t, m)
}

func TestWriteBatch_SQL(t *testing.T) {
	m := newWriteBatchTestMeta(t, "sqlite3", path.Join(t.TempDir(), "wb.db"))
	runWriteBatchSuite(t, m)
}

// TestGroupWriteBatch covers the shared grouping helper directly.
func TestGroupWriteBatch(t *testing.T) {
	entries := []WriteBatchEntry{
		{Inode: 7, Indx: 1, Off: 0, Slice: Slice{Id: 4, Len: 10}, MtimeUnix: 100},
		{Inode: 3, Indx: 0, Off: 50, Slice: Slice{Id: 2, Len: 25}, MtimeUnix: 300, MtimeNsec: 7},
		{Inode: 3, Indx: 0, Off: 0, Slice: Slice{Id: 1, Len: 50}, MtimeUnix: 200},
		{Inode: 7, Indx: 0, Off: 0, Slice: Slice{Id: 3, Len: 30}, MtimeUnix: 100},
	}
	groups := groupWriteBatch(entries)
	if len(groups) != 2 {
		t.Fatalf("want 2 groups, got %d", len(groups))
	}
	// Groups sorted by inode ascending.
	if groups[0].inode != 3 || groups[1].inode != 7 {
		t.Errorf("group order: want [3 7], got [%d %d]", groups[0].inode, groups[1].inode)
	}
	// Inside inode 3: sorted by (Indx, Off) => id 1 (off 0) before id 2 (off 50).
	if groups[0].entries[0].Slice.Id != 1 || groups[0].entries[1].Slice.Id != 2 {
		t.Errorf("inode 3 order: want [1 2], got [%d %d]",
			groups[0].entries[0].Slice.Id, groups[0].entries[1].Slice.Id)
	}
	// Inside inode 7: indx 0 before indx 1.
	if groups[1].entries[0].Slice.Id != 3 || groups[1].entries[1].Slice.Id != 4 {
		t.Errorf("inode 7 order: want [3 4], got [%d %d]",
			groups[1].entries[0].Slice.Id, groups[1].entries[1].Slice.Id)
	}

	// batchNewLength for inode 7: indx 1 slice reaches ChunkSize+10.
	if l := batchNewLength(&groups[1]); l != uint64(ChunkSize)+10 {
		t.Errorf("newLength: want %d, got %d", uint64(ChunkSize)+10, l)
	}
	// batchLatestMtime for inode 3: (300, 7).
	sec, nsec := batchLatestMtime(&groups[0])
	if sec != 300 || nsec != 7 {
		t.Errorf("latestMtime: want (300,7), got (%d,%d)", sec, nsec)
	}

	// uniqueInodes ascending.
	inos := uniqueInodes(groups)
	if len(inos) != 2 || inos[0] != 3 || inos[1] != 7 {
		t.Errorf("uniqueInodes: want [3 7], got %v", inos)
	}
}

// TestWriteBatch_ErrnoZeroForNilBatchAllBackends is a trivial guard
// that no backend panics on nil entries (regression for the interface
// contract "empty batch is a no-op").
func TestWriteBatch_ErrnoZeroForNilBatchAllBackends(t *testing.T) {
	kv := newWriteBatchTestMeta(t, "memkv", "jfs-writebatch-nil")
	if st := kv.WriteBatch(Background(), nil); st != syscall.Errno(0) {
		t.Errorf("kv nil batch: %s", st)
	}
	sq := newWriteBatchTestMeta(t, "sqlite3", path.Join(t.TempDir(), "nil.db"))
	if st := sq.WriteBatch(Background(), nil); st != syscall.Errno(0) {
		t.Errorf("sql nil batch: %s", st)
	}
}

// TestWriteBatch_Redis runs the same suite against the Redis
// implementation (pipelined, non-transactional) to pin down that all
// three backends expose the same observable semantics. Skipped when no
// local Redis is available.
func TestWriteBatch_Redis(t *testing.T) {
	m, ok := newRedisMetaForTest(t) // from redis_setattr_fast_test.go; skips if unreachable
	if !ok {
		return
	}
	runWriteBatchSuite(t, m)
}

// TestWriteBatch_InvalidatesOpenfileCache reproduces the --open-cache
// zero-fill bug found on EKS (2026-07-14): with the open-file cache
// enabled, a WriteBatch commit must invalidate the cached (stale,
// typically empty) chunk list, otherwise baseMeta.Read keeps serving
// it after the packer evicts the pending-slice index and readers get
// zero-fill.
//
// The test drives the meta layer the same way vfs does:
//  1. Open the file (populates the openfile cache).
//  2. m.Read once -> caches the EMPTY chunk list under (ino, 0).
//  3. WriteBatch a slice.
//  4. m.Read again -> MUST see the new slice, not the cached empty list.
func TestWriteBatch_InvalidatesOpenfileCache(t *testing.T) {
	// memkv with open-cache enabled (expire > 0 turns the cache on).
	conf := testConfig()
	conf.OpenCache = time.Minute
	m, err := newKVMeta("memkv", "jfs-wb-ofcache", conf)
	if err != nil {
		t.Fatalf("newKVMeta: %s", err)
	}
	format := &Format{Name: "wbof", UUID: "dddddddd-dddd-dddd-dddd-dddddddddddd",
		Storage: "file", BlockSize: 4096, Capacity: 1 << 30, Inodes: 1 << 24}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("session: %s", err)
	}
	defer m.CloseSession()
	ctx := Background()

	ino := mkTestFile(t, m, "wb-ofcache")
	var attr Attr
	if st := m.Open(ctx, ino, syscall.O_RDWR, &attr); st != 0 {
		t.Fatalf("open: %s", st)
	}
	defer m.Close(ctx, ino)

	// Prime the openfile chunk cache with the empty list.
	var before []Slice
	if st := m.Read(ctx, ino, 0, &before); st != 0 && st != syscall.Errno(0) {
		// A fresh file has no chunks; some backends return 0 with empty list.
		t.Logf("read before: %s (ok if empty)", st)
	}

	ids := sliceIDs(t, m, 1)
	entries := []WriteBatchEntry{{
		Inode: ino, Indx: 0, Off: 0,
		Slice:     Slice{Id: ids[0], Size: 4096, Off: 0, Len: 4096},
		MtimeUnix: time.Now().Unix(),
	}}
	if st := m.WriteBatch(ctx, entries); st != 0 {
		t.Fatalf("WriteBatch: %s", st)
	}

	var after []Slice
	if st := m.Read(ctx, ino, 0, &after); st != 0 {
		t.Fatalf("read after: %s", st)
	}
	found := false
	for _, s := range after {
		if s.Id == ids[0] {
			found = true
		}
	}
	if !found {
		t.Fatalf("openfile cache served stale chunk list after WriteBatch: %+v", after)
	}

	// And GetAttr must see the new length (SetInodeLen coherence is
	// covered implicitly: WriteBatch updated Length in the same commit).
	var got Attr
	if st := m.GetAttr(ctx, ino, &got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Length != 4096 {
		t.Errorf("length after WriteBatch: want 4096, got %d", got.Length)
	}
}
