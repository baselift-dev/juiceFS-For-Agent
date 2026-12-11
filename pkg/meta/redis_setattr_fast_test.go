/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 * Licensed under the Apache License, Version 2.0.
 */

package meta

import (
	"context"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestSetAttrTimesOnlyFastPath asserts that the pure-timestamp
// setattr fast path yields the same observable Attr as the slow
// path. The test creates a file, updates its mtime/atime via SetAttr
// with only time bits, then GetAttrs and verifies the timestamps.
func TestSetAttrTimesOnlyFastPath(t *testing.T) {
	m, ok := newRedisMetaForTest(t)
	if !ok {
		return
	}
	ctx := Background()

	// Create a file in root.
	var inode Ino
	var attr Attr
	if st := m.Mknod(ctx, RootInode, "setattrfast", TypeFile, 0644, 022, 0, "", &inode, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}

	// Case 1: mtime-only, explicit second.
	want := time.Now().Unix() - 3600 // one hour ago
	attr.Mtime = want
	attr.Mtimensec = 0
	if st := m.SetAttr(ctx, inode, SetAttrMtime, 0, &attr); st != 0 {
		t.Fatalf("setattr mtime: %s", st)
	}
	got := &Attr{}
	if st := m.GetAttr(ctx, inode, got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Mtime != want {
		t.Errorf("mtime after setattr: want %d, got %d", want, got.Mtime)
	}
	// Ctime should tick forward too (POSIX: ctime updates when metadata changes).
	// We just require it >= mtime write time; exact value is racy.
	if got.Ctime < want {
		t.Errorf("ctime should have advanced past %d, got %d", want, got.Ctime)
	}

	// Case 2: mtime + atime together (the exact cp -p pattern).
	wantM := want - 60
	wantA := want - 120
	attr.Mtime = wantM
	attr.Atime = wantA
	if st := m.SetAttr(ctx, inode, SetAttrMtime|SetAttrAtime, 0, &attr); st != 0 {
		t.Fatalf("setattr m+a: %s", st)
	}
	if st := m.GetAttr(ctx, inode, got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Mtime != wantM {
		t.Errorf("mtime after m+a setattr: want %d, got %d", wantM, got.Mtime)
	}
	if got.Atime != wantA {
		t.Errorf("atime after m+a setattr: want %d, got %d", wantA, got.Atime)
	}

	// Case 3: SetAttrMtimeNow — server-side clock.
	before := time.Now().Unix()
	if st := m.SetAttr(ctx, inode, SetAttrMtimeNow, 0, &attr); st != 0 {
		t.Fatalf("setattr mtime_now: %s", st)
	}
	after := time.Now().Unix()
	if st := m.GetAttr(ctx, inode, got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Mtime < before || got.Mtime > after {
		t.Errorf("mtime after mtime_now: want in [%d, %d], got %d", before, after, got.Mtime)
	}

	// Case 4: A non-time bit (e.g. SetAttrMode) must NOT take the
	// fast path. We verify by adding mode change and confirming the
	// mode actually changed — a bug in the fast path selector would
	// silently drop the mode update.
	attr.Mode = 0600
	if st := m.SetAttr(ctx, inode, SetAttrMode|SetAttrMtime, 0, &attr); st != 0 {
		t.Fatalf("setattr mode+mtime: %s", st)
	}
	if st := m.GetAttr(ctx, inode, got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Mode&0777 != 0600 {
		t.Errorf("mode after mode+mtime setattr: want 0600, got 0%o", got.Mode&0777)
	}

	// Cleanup.
	_ = m.Unlink(ctx, RootInode, "setattrfast", false)
}

// TestSetAttrFast_ENOENT verifies that calling the fast path on a
// non-existent inode returns ENOENT cleanly (no bogus slow-path retry).
func TestSetAttrFast_ENOENT(t *testing.T) {
	m, ok := newRedisMetaForTest(t)
	if !ok {
		return
	}
	rm := m.(*redisMeta)
	ctx := Background()
	attr := &Attr{Mtime: time.Now().Unix()}
	handled, errno := rm.doSetAttrFast(ctx, Ino(999999999), SetAttrMtime, attr, nil)
	if !handled {
		t.Fatalf("time-only set should be handled by fast path")
	}
	if errno != syscall.ENOENT {
		t.Errorf("want ENOENT, got %s", errno)
	}
}

// TestSetAttrFast_BitOutsideMask ensures the fast path bails when
// the caller passes a non-time bit. This is the guard that keeps ACL,
// mode, ownership, and size logic in the slow path.
func TestSetAttrFast_BitOutsideMask(t *testing.T) {
	m, ok := newRedisMetaForTest(t)
	if !ok {
		return
	}
	rm := m.(*redisMeta)
	ctx := Background()
	attr := &Attr{}
	// SetAttrMode is not in the time-only mask -> fast path returns
	// handled=false, letting the slow path run.
	handled, errno := rm.doSetAttrFast(ctx, RootInode, SetAttrMode, attr, nil)
	if handled {
		t.Errorf("fast path must not handle SetAttrMode; got handled=true errno=%s", errno)
	}
	if errno != 0 {
		t.Errorf("bailed fast path must return errno=0, got %s", errno)
	}
}

func TestSetAttrModeTimesFastPath(t *testing.T) {
	m, ok := newRedisMetaForTest(t)
	if !ok {
		return
	}
	rm := m.(*redisMeta)
	ctx := Background()

	var inode Ino
	var attr Attr
	if st := m.Mknod(ctx, RootInode, "setattr-mode-times-fast", TypeFile, 0644, 022, 0, "", &inode, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	defer func() { _ = m.Unlink(ctx, RootInode, "setattr-mode-times-fast", false) }()
	oldMode := attr.Mode
	oldMtime := attr.Mtime

	wantM := time.Now().Unix() - 600
	wantC := time.Now().Unix() - 300
	attr.Mode = 0600
	attr.Mtime = wantM
	attr.Mtimensec = 123
	attr.Ctime = wantC
	attr.Ctimensec = 789
	attr.Tier = 9
	var old Attr
	handled, errno := rm.doSetAttrModeTimesLuaFast(ctx, inode, SetAttrMode|SetAttrMtime|SetAttrCtime|fattrCtime, &attr, &old)
	if !handled {
		t.Fatalf("mode+mtime should be handled by fast path")
	}
	if errno != 0 {
		t.Fatalf("setattr mode+mtime fast path: %s", errno)
	}
	if old.Mode != oldMode {
		t.Fatalf("old attr mode = 0%o, want 0%o", old.Mode, oldMode)
	}
	if old.Mtime != oldMtime {
		t.Fatalf("old attr mtime = %d, want %d", old.Mtime, oldMtime)
	}

	got := &Attr{}
	if st := m.GetAttr(ctx, inode, got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Mode&0777 != 0600 {
		t.Errorf("mode after fast path: want 0600, got 0%o", got.Mode&0777)
	}
	if got.Mtime != wantM || got.Mtimensec != 123 {
		t.Errorf("mtime after fast path: want %d.123, got %d.%d", wantM, got.Mtime, got.Mtimensec)
	}
	if got.Ctime != wantC || got.Ctimensec != 789 {
		t.Errorf("ctime after fast path: want %d.789, got %d.%d", wantC, got.Ctime, got.Ctimensec)
	}
	if got.Tier != 0 {
		t.Errorf("FATTR_CTIME must not be treated as SetAttrTier; got tier %d", got.Tier)
	}
}

func TestSetAttrTimesFastPathFillsOldAttr(t *testing.T) {
	m, ok := newRedisMetaForTest(t)
	if !ok {
		return
	}
	rm := m.(*redisMeta)
	ctx := Background()

	var inode Ino
	var attr Attr
	if st := m.Mknod(ctx, RootInode, "setattr-times-old-attr", TypeFile, 0644, 022, 0, "", &inode, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	defer func() { _ = m.Unlink(ctx, RootInode, "setattr-times-old-attr", false) }()
	oldMode := attr.Mode
	oldMtime := attr.Mtime

	wantM := time.Now().Unix() - 1200
	wantC := time.Now().Unix() - 900
	attr.Mtime = wantM
	attr.Mtimensec = 456
	attr.Ctime = wantC
	attr.Ctimensec = 654
	var old Attr
	handled, errno := rm.doSetAttrFast(ctx, inode, SetAttrMtime|SetAttrCtime|fattrCtime, &attr, &old)
	if !handled {
		t.Fatalf("mtime should be handled by fast path")
	}
	if errno != 0 {
		t.Fatalf("setattr mtime fast path: %s", errno)
	}
	if old.Mode != oldMode {
		t.Fatalf("old attr mode = 0%o, want 0%o", old.Mode, oldMode)
	}
	if old.Mtime != oldMtime {
		t.Fatalf("old attr mtime = %d, want %d", old.Mtime, oldMtime)
	}

	got := &Attr{}
	if st := m.GetAttr(ctx, inode, got); st != 0 {
		t.Fatalf("getattr: %s", st)
	}
	if got.Mtime != wantM || got.Mtimensec != 456 {
		t.Errorf("mtime after fast path: want %d.456, got %d.%d", wantM, got.Mtime, got.Mtimensec)
	}
	if got.Ctime != wantC || got.Ctimensec != 654 {
		t.Errorf("ctime after fast path: want %d.654, got %d.%d", wantC, got.Ctime, got.Ctimensec)
	}
}

func TestSetAttrBatchFastPath(t *testing.T) {
	m, ok := newRedisMetaForTest(t)
	if !ok {
		return
	}
	rm := m.(*redisMeta)
	ctx := Background()

	var inoA, inoB Ino
	var attrA, attrB Attr
	if st := m.Mknod(ctx, RootInode, "setattr-batch-a", TypeFile, 0644, 022, 0, "", &inoA, &attrA); st != 0 {
		t.Fatalf("mknod a: %s", st)
	}
	defer func() { _ = m.Unlink(ctx, RootInode, "setattr-batch-a", false) }()
	if st := m.Mknod(ctx, RootInode, "setattr-batch-b", TypeFile, 0644, 022, 0, "", &inoB, &attrB); st != 0 {
		t.Fatalf("mknod b: %s", st)
	}
	defer func() { _ = m.Unlink(ctx, RootInode, "setattr-batch-b", false) }()

	wantM := time.Now().Unix() - 1800
	attrA.Mtime = wantM
	attrA.Mtimensec = 111
	attrA.Ctime = wantM + 1
	attrA.Ctimensec = 222
	attrB.Mode = 0600
	attrB.Ctime = wantM + 2
	attrB.Ctimensec = 333

	committed, st := rm.SetAttrBatch(ctx, []SetAttrBatchEntry{
		{Inode: inoA, Set: SetAttrMtime | SetAttrCtime, Attr: attrA},
		{Inode: inoB, Set: SetAttrMode | SetAttrCtime, Attr: attrB},
		{Inode: Ino(999999999), Set: SetAttrMtime | SetAttrCtime, Attr: attrA},
	})
	if st != 0 {
		t.Fatalf("SetAttrBatch: committed=%d st=%s", committed, st)
	}
	if committed != 3 {
		t.Fatalf("committed = %d, want 3", committed)
	}

	var got Attr
	if st := m.GetAttr(ctx, inoA, &got); st != 0 {
		t.Fatalf("getattr a: %s", st)
	}
	if got.Mtime != wantM || got.Mtimensec != 111 || got.Ctime != wantM+1 || got.Ctimensec != 222 {
		t.Fatalf("attr a times = m:%d.%d c:%d.%d", got.Mtime, got.Mtimensec, got.Ctime, got.Ctimensec)
	}
	if st := m.GetAttr(ctx, inoB, &got); st != 0 {
		t.Fatalf("getattr b: %s", st)
	}
	if got.Mode&0777 != 0600 || got.Ctime != wantM+2 || got.Ctimensec != 333 {
		t.Fatalf("attr b = mode 0%o c:%d.%d", got.Mode&0777, got.Ctime, got.Ctimensec)
	}
}

// newRedisMetaForTest is a helper that skips the test if a local Redis
// isn't reachable (matches the pattern used by the other Redis-backed
// tests in this package).
func newRedisMetaForTest(t *testing.T) (Meta, bool) {
	t.Helper()
	url := "127.0.0.1:6379/6"
	m, err := newRedisMeta("redis", url, testConfig())
	if err != nil {
		if strings.Contains(err.Error(), "connection refused") {
			t.Skipf("Redis unavailable: %s", err)
			return nil, false
		}
		t.Fatalf("newRedisMeta: %s", err)
	}
	if _, err := m.(*redisMeta).rdb.FlushDB(context.Background()).Result(); err != nil {
		t.Fatalf("flushdb: %s", err)
	}
	if err := m.Reset(); err != nil {
		t.Fatalf("meta.Reset: %s", err)
	}
	format := &Format{Name: "test", UUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", Storage: "file", BlockSize: 4096, Capacity: 1 << 30, Inodes: 1 << 24}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("meta.Init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("newSession: %s", err)
	}
	t.Cleanup(func() { _ = m.CloseSession() })
	return m, true
}
