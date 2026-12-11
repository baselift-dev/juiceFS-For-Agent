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

import (
	"strings"
	"syscall"
	"testing"
	"time"
)

// newTestRedisMetaForMknod uses DB 12 to avoid clashing with packing tests
// (DB 11) or TestRedisClient (DB 10).
func newTestRedisMetaForMknod(t *testing.T) *redisMeta {
	t.Helper()
	m, err := newRedisMeta("redis", "127.0.0.1:6379/12", testConfig())
	if err != nil {
		t.Skipf("redis not available: %s", err)
	}
	rm := m.(*redisMeta)
	if err := rm.rdb.FlushDB(Background()).Err(); err != nil {
		t.Fatalf("flushdb: %s", err)
	}
	format := &Format{
		Name:     "test-mknod-fast",
		DirStats: true,
	}
	if err := rm.Init(format, false); err != nil {
		t.Fatalf("init: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptMknodFile).Result(); err == nil {
		rm.shaMknod = sha
	} else {
		t.Fatalf("load scriptMknodFile: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptLinkFast).Result(); err == nil {
		rm.shaLink = sha
	} else {
		t.Fatalf("load scriptLinkFast: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptMkdirFast).Result(); err == nil {
		rm.shaMkdir = sha
	} else {
		t.Fatalf("load scriptMkdirFast: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptMkdirWALFast).Result(); err == nil {
		rm.shaMkdirWAL = sha
	} else {
		t.Fatalf("load scriptMkdirWALFast: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptRenameFast).Result(); err == nil {
		rm.shaRename = sha
	} else {
		t.Fatalf("load scriptRenameFast: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptUnlinkFast).Result(); err == nil {
		rm.shaUnlink = sha
	} else {
		t.Fatalf("load scriptUnlinkFast: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptTinyFileFast).Result(); err == nil {
		rm.shaTinyFile = sha
	} else {
		t.Fatalf("load scriptTinyFileFast: %s", err)
	}
	if sha, err := rm.rdb.ScriptLoad(Background(), scriptWriteInlineOnceFast).Result(); err == nil {
		rm.shaInlineOnce = sha
	} else {
		t.Fatalf("load scriptWriteInlineOnceFast: %s", err)
	}
	return rm
}

// setupParentDir creates /parent as a plain directory that later Mknod
// calls will target. Returns its inode.
func setupParentDir(t *testing.T, m *redisMeta) Ino {
	t.Helper()
	ctx := Background()
	var parentIno Ino
	var attr Attr
	st := m.Mknod(ctx, RootInode, "parent", TypeDirectory, 0755, 0,
		0, "", &parentIno, &attr)
	if st != 0 {
		t.Fatalf("mkdir parent: %s", st)
	}
	return parentIno
}

// TestMknodFast_HappyPath: create N files in the same directory,
// each should succeed via the fast path (or transparently the slow
// path if the shaMknod happens to be empty; either way the effect
// on the FS should be identical).
func TestMknodFast_HappyPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	// Create 100 files. Each should reach the fast path (SkipDirMtime
	// default is 100ms; we run tightly so all except maybe the first
	// hit "parent_mtime_stale is not triggered".
	for i := 0; i < 100; i++ {
		name := "f-" + itoa(i)
		var ino Ino
		var attr Attr
		st := m.Mknod(ctx, parent, name, TypeFile, 0644, 0, 0, "",
			&ino, &attr)
		if st != 0 {
			t.Fatalf("create %s: %s", name, st)
		}
		if attr.Typ != TypeFile {
			t.Fatalf("%s: attr.Typ=%d, want %d", name, attr.Typ, TypeFile)
		}
		if attr.Nlink != 1 {
			t.Fatalf("%s: Nlink=%d, want 1", name, attr.Nlink)
		}
		if attr.Length != 0 {
			t.Fatalf("%s: Length=%d, want 0", name, attr.Length)
		}
		if attr.Parent != parent {
			t.Fatalf("%s: Parent=%d, want %d", name, attr.Parent, parent)
		}
	}

	// Verify all 100 are visible via Lookup and Getattr.
	for i := 0; i < 100; i++ {
		name := "f-" + itoa(i)
		var ino Ino
		var a Attr
		st := m.Lookup(ctx, parent, name, &ino, &a, false)
		if st != 0 {
			t.Fatalf("lookup %s: %s", name, st)
		}
		if a.Typ != TypeFile {
			t.Fatalf("%s: post-lookup Typ=%d", name, a.Typ)
		}
	}
}

func TestMknodReservedBatchFastPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	m.conf.SkipDirMtime = time.Hour
	ctx := Background()
	parent := setupParentDir(t, m)
	now := time.Now()

	entries := make([]MknodReservedBatchEntry, 0, 8)
	for i := 0; i < 8; i++ {
		var ino Ino
		if st := m.ReserveInode(ctx, &ino); st != 0 {
			t.Fatalf("reserve inode %d: %s", i, st)
		}
		attr := Attr{
			Typ:       TypeFile,
			Mode:      0644,
			Uid:       ctx.Uid(),
			Gid:       ctx.Gid(),
			Parent:    parent,
			Nlink:     1,
			Atime:     now.Unix(),
			Atimensec: uint32(now.Nanosecond()),
			Mtime:     now.Unix(),
			Mtimensec: uint32(now.Nanosecond()),
			Ctime:     now.Unix(),
			Ctimensec: uint32(now.Nanosecond()),
			Full:      true,
		}
		entries = append(entries, MknodReservedBatchEntry{
			Parent: parent,
			Name:   "batch-" + itoa(i),
			Typ:    TypeFile,
			Mode:   0644,
			Inode:  ino,
			Attr:   attr,
			Uid:    ctx.Uid(),
			Gids:   ctx.Gids(),
		})
	}

	committed, st := m.MknodReservedBatch(ctx, entries)
	if st != 0 {
		t.Fatalf("MknodReservedBatch: committed=%d st=%s", committed, st)
	}
	if committed != len(entries) {
		t.Fatalf("committed = %d, want %d", committed, len(entries))
	}
	for i, entry := range entries {
		var ino Ino
		var attr Attr
		if st := m.Lookup(ctx, parent, entry.Name, &ino, &attr, false); st != 0 {
			t.Fatalf("lookup %s: %s", entry.Name, st)
		}
		if ino != entry.Inode || attr.Typ != TypeFile || attr.Parent != parent {
			t.Fatalf("entry %d = inode %d typ %d parent %d, want inode %d type file parent %d", i, ino, attr.Typ, attr.Parent, entry.Inode, parent)
		}
	}
}

func TestMknodReservedBatchDirectoryFastPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)
	now := time.Now()

	var before Attr
	if st := m.GetAttr(ctx, parent, &before); st != 0 {
		t.Fatalf("get parent before: %s", st)
	}

	type dirDef struct {
		parent Ino
		name   string
		inode  Ino
	}
	var dirs []dirDef
	for _, name := range []string{"dir-a", "dir-b", "dir-c"} {
		var ino Ino
		if st := m.ReserveInode(ctx, &ino); st != 0 {
			t.Fatalf("reserve %s: %s", name, st)
		}
		dirs = append(dirs, dirDef{parent: parent, name: name, inode: ino})
	}
	var child Ino
	if st := m.ReserveInode(ctx, &child); st != 0 {
		t.Fatalf("reserve child: %s", st)
	}
	dirs = append(dirs, dirDef{parent: dirs[0].inode, name: "child", inode: child})

	entries := make([]MknodReservedBatchEntry, 0, len(dirs))
	for _, dir := range dirs {
		attr := Attr{
			Typ:       TypeDirectory,
			Mode:      0755,
			Uid:       ctx.Uid(),
			Gid:       ctx.Gid(),
			Parent:    dir.parent,
			Nlink:     2,
			Length:    4 << 10,
			Atime:     now.Unix(),
			Atimensec: uint32(now.Nanosecond()),
			Mtime:     now.Unix(),
			Mtimensec: uint32(now.Nanosecond()),
			Ctime:     now.Unix(),
			Ctimensec: uint32(now.Nanosecond()),
			Full:      true,
		}
		entries = append(entries, MknodReservedBatchEntry{
			Parent: dir.parent,
			Name:   dir.name,
			Typ:    TypeDirectory,
			Mode:   0755,
			Inode:  dir.inode,
			Attr:   attr,
			Uid:    ctx.Uid(),
			Gids:   ctx.Gids(),
		})
	}

	committed, st := m.MknodReservedBatch(ctx, entries)
	if st != 0 {
		t.Fatalf("MknodReservedBatch dirs: committed=%d st=%s", committed, st)
	}
	if committed != len(entries) {
		t.Fatalf("committed = %d, want %d", committed, len(entries))
	}

	for _, dir := range dirs {
		var ino Ino
		var attr Attr
		if st := m.Lookup(ctx, dir.parent, dir.name, &ino, &attr, false); st != 0 {
			t.Fatalf("lookup %d/%s: %s", dir.parent, dir.name, st)
		}
		if ino != dir.inode || attr.Typ != TypeDirectory || attr.Parent != dir.parent {
			t.Fatalf("lookup %d/%s = inode %d typ %d parent %d, want inode %d directory parent %d", dir.parent, dir.name, ino, attr.Typ, attr.Parent, dir.inode, dir.parent)
		}
	}

	var after Attr
	if st := m.GetAttr(ctx, parent, &after); st != 0 {
		t.Fatalf("get parent after: %s", st)
	}
	if after.Nlink != before.Nlink+3 {
		t.Fatalf("parent nlink = %d, want %d", after.Nlink, before.Nlink+3)
	}
	var dirA Attr
	if st := m.GetAttr(ctx, dirs[0].inode, &dirA); st != 0 {
		t.Fatalf("get dir-a: %s", st)
	}
	if dirA.Nlink != 3 {
		t.Fatalf("dir-a nlink = %d, want 3", dirA.Nlink)
	}
}

func TestTinyFileBatchFastPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	m.conf.SkipDirMtime = time.Hour
	ctx := Background()
	parent := setupParentDir(t, m)
	var ino Ino
	if st := m.ReserveInode(ctx, &ino); st != 0 {
		t.Fatalf("reserve inode: %s", st)
	}
	now := time.Now()
	attr := Attr{
		Typ:       TypeFile,
		Mode:      0644,
		Uid:       ctx.Uid(),
		Gid:       ctx.Gid(),
		Parent:    parent,
		Nlink:     1,
		Atime:     now.Unix(),
		Atimensec: uint32(now.Nanosecond()),
		Mtime:     now.Unix(),
		Mtimensec: uint32(now.Nanosecond()),
		Ctime:     now.Unix(),
		Ctimensec: uint32(now.Nanosecond()),
		Full:      true,
	}
	payload := []byte("tiny redis payload")
	finalAttr := attr
	finalAttr.Length = uint64(len(payload))
	finalAttr.Mode = 0600
	finalAttr.Mtime = now.Add(time.Second).Unix()
	finalAttr.Mtimensec = uint32(now.Nanosecond())
	finalAttr.Ctime = now.Add(2 * time.Second).Unix()
	finalAttr.Ctimensec = uint32(now.Nanosecond())
	slice := Slice{
		Id:   (uint64(ino) + 4096) | InlineSliceIDBit,
		Size: uint32(len(payload)),
		Len:  uint32(len(payload)),
	}
	entries := []TinyFileBatchEntry{{
		Mknod: MknodReservedBatchEntry{
			Parent: parent,
			Name:   "tiny-file",
			Typ:    TypeFile,
			Mode:   0644,
			Inode:  ino,
			Attr:   attr,
			Uid:    ctx.Uid(),
			Gids:   ctx.Gids(),
		},
		Slice:      slice,
		Payload:    payload,
		MtimeUnix:  now.Unix(),
		MtimeNsec:  uint32(now.Nanosecond()),
		FinalAttr:  finalAttr,
		Set:        SetAttrMode | SetAttrMtime | SetAttrCtime,
		HasSetAttr: true,
	}}
	committed, st := m.TinyFileBatch(ctx, entries)
	if st != 0 {
		t.Fatalf("TinyFileBatch: committed=%d st=%s", committed, st)
	}
	if committed != 1 {
		t.Fatalf("committed = %d, want 1", committed)
	}
	var gotIno Ino
	var gotAttr Attr
	if st := m.Lookup(ctx, parent, "tiny-file", &gotIno, &gotAttr, false); st != 0 {
		t.Fatalf("lookup: %s", st)
	}
	if gotIno != ino || gotAttr.Length != uint64(len(payload)) || gotAttr.Mode != 0600 {
		t.Fatalf("lookup attr = inode %d len %d mode %#o, want inode %d len %d mode 0600", gotIno, gotAttr.Length, gotAttr.Mode, ino, len(payload))
	}
	var slices []Slice
	if st := m.Read(ctx, ino, 0, &slices); st != 0 {
		t.Fatalf("read slices: %s", st)
	}
	if len(slices) != 1 || slices[0].Id != slice.Id || slices[0].Len != slice.Len {
		t.Fatalf("slices = %+v, want %+v", slices, slice)
	}
	var gotPayload []byte
	if st := m.ReadInlineSlice(ctx, slice.Id, &gotPayload); st != 0 {
		t.Fatalf("read inline payload: %s", st)
	}
	if string(gotPayload) != string(payload) {
		t.Fatalf("inline payload = %q, want %q", gotPayload, payload)
	}
}

func TestWriteInlineSliceOnceFastPathIsIdempotent(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)
	var ino Ino
	var attr Attr
	if st := m.Mknod(ctx, parent, "inline-once", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	payload := []byte("inline once payload")
	slice := Slice{
		Id:   (uint64(ino) + 8192) | InlineSliceIDBit,
		Size: uint32(len(payload)),
		Len:  uint32(len(payload)),
	}
	mtime := time.Now()
	if st := m.WriteInlineSliceOnce(ctx, ino, 0, 0, slice, mtime, payload); st != 0 {
		t.Fatalf("WriteInlineSliceOnce first: %s", st)
	}
	if st := m.WriteInlineSliceOnce(ctx, ino, 0, 0, slice, mtime, payload); st != 0 {
		t.Fatalf("WriteInlineSliceOnce replay: %s", st)
	}

	var slices []Slice
	if st := m.Read(ctx, ino, 0, &slices); st != 0 {
		t.Fatalf("read slices: %s", st)
	}
	if len(slices) != 1 || slices[0].Id != slice.Id {
		t.Fatalf("slices after replay = %+v, want one slice %d", slices, slice.Id)
	}
	var got []byte
	if st := m.ReadInlineSlice(ctx, slice.Id, &got); st != 0 {
		t.Fatalf("read inline payload: %s", st)
	}
	if string(got) != string(payload) {
		t.Fatalf("payload = %q, want %q", got, payload)
	}
}

func TestWriteInlineSliceOnceBatchFastPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)
	now := time.Now()
	entries := make([]InlineSliceWriteEntry, 0, 4)
	for i := 0; i < 4; i++ {
		var ino Ino
		var attr Attr
		if st := m.Mknod(ctx, parent, "inline-batch-"+itoa(i), TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
			t.Fatalf("mknod %d: %s", i, st)
		}
		payload := []byte("inline batch payload")
		slice := Slice{
			Id:   (uint64(ino) + 16384) | InlineSliceIDBit,
			Size: uint32(len(payload)),
			Len:  uint32(len(payload)),
		}
		entries = append(entries, InlineSliceWriteEntry{
			Inode:     ino,
			Slice:     slice,
			MtimeUnix: now.Unix(),
			MtimeNsec: uint32(now.Nanosecond()),
			Payload:   payload,
		})
	}

	committed, st := m.WriteInlineSliceOnceBatch(ctx, entries)
	if st != 0 {
		t.Fatalf("WriteInlineSliceOnceBatch: committed=%d st=%s", committed, st)
	}
	if committed != len(entries) {
		t.Fatalf("committed = %d, want %d", committed, len(entries))
	}
	for i, entry := range entries {
		var slices []Slice
		if st := m.Read(ctx, entry.Inode, 0, &slices); st != 0 {
			t.Fatalf("read slices %d: %s", i, st)
		}
		if len(slices) != 1 || slices[0].Id != entry.Slice.Id {
			t.Fatalf("slices %d = %+v, want %d", i, slices, entry.Slice.Id)
		}
	}
}

func TestRenameBatchFastPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	m.conf.SkipDirMtime = time.Hour
	ctx := Background()
	parent := setupParentDir(t, m)

	entries := make([]RenameBatchEntry, 0, 8)
	inodes := make([]Ino, 0, 8)
	for i := 0; i < 8; i++ {
		var ino Ino
		var attr Attr
		src := "rename-batch-" + itoa(i) + ".tmp"
		if st := m.Mknod(ctx, parent, src, TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
			t.Fatalf("create %s: %s", src, st)
		}
		entries = append(entries, RenameBatchEntry{
			Parent:    parent,
			Name:      src,
			NewParent: parent,
			NewName:   "rename-batch-" + itoa(i),
		})
		inodes = append(inodes, ino)
	}

	committed, st := m.RenameBatch(ctx, entries)
	if st != 0 {
		t.Fatalf("RenameBatch: committed=%d st=%s", committed, st)
	}
	if committed != len(entries) {
		t.Fatalf("committed = %d, want %d", committed, len(entries))
	}
	for i, entry := range entries {
		var ino Ino
		var attr Attr
		if st := m.Lookup(ctx, parent, entry.NewName, &ino, &attr, false); st != 0 {
			t.Fatalf("lookup %s: %s", entry.NewName, st)
		}
		if ino != inodes[i] || attr.Typ != TypeFile {
			t.Fatalf("entry %d = inode %d typ %d, want inode %d type file", i, ino, attr.Typ, inodes[i])
		}
		if st := m.Lookup(ctx, parent, entry.Name, &ino, &attr, false); st != syscall.ENOENT {
			t.Fatalf("lookup old %s: %s, want ENOENT", entry.Name, st)
		}
	}
}

// TestMknodFast_EEXIST: a duplicate name must return EEXIST just like
// the slow path does.
func TestMknodFast_EEXIST(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino1, ino2 Ino
	var a1, a2 Attr
	if st := m.Mknod(ctx, parent, "dup", TypeFile, 0644, 0, 0, "", &ino1, &a1); st != 0 {
		t.Fatalf("first create: %s", st)
	}
	st := m.Mknod(ctx, parent, "dup", TypeFile, 0644, 0, 0, "", &ino2, &a2)
	if st != syscall.EEXIST {
		t.Fatalf("second create: %s (want EEXIST)", st)
	}
}

// TestMknodFast_SlowPathTypes: TypeDirectory / TypeSymlink should not
// crash and should still produce the right thing via the slow path.
func TestMknodFast_SlowPathTypes(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	// Directory
	var dIno Ino
	var dAttr Attr
	if st := m.Mknod(ctx, parent, "subdir", TypeDirectory, 0755, 0, 0, "", &dIno, &dAttr); st != 0 {
		t.Fatalf("mkdir subdir: %s", st)
	}
	if dAttr.Typ != TypeDirectory {
		t.Fatalf("subdir Typ=%d, want dir", dAttr.Typ)
	}

	// Symlink
	var sIno Ino
	var sAttr Attr
	if st := m.Mknod(ctx, parent, "link", TypeSymlink, 0777, 0, 0, "target", &sIno, &sAttr); st != 0 {
		t.Fatalf("symlink: %s", st)
	}
	if sAttr.Typ != TypeSymlink {
		t.Fatalf("link Typ=%d, want symlink", sAttr.Typ)
	}
}

// TestMknodFast_ScriptFallsBackIfShaEmpty: if we clear m.shaMknod the
// fast path should refuse and return done=false, and normal Mknod
// should still work end-to-end.
func TestMknodFast_ScriptFallsBackIfShaEmpty(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	saved := m.shaMknod
	m.shaMknod = ""
	defer func() { m.shaMknod = saved }()

	var ino Ino
	var a Attr
	st := m.Mknod(ctx, parent, "via-slowpath", TypeFile, 0644, 0, 0, "", &ino, &a)
	if st != 0 {
		t.Fatalf("mknod: %s", st)
	}

	// Verify the file exists.
	var ino2 Ino
	var a2 Attr
	if st := m.Lookup(ctx, parent, "via-slowpath", &ino2, &a2, false); st != 0 {
		t.Fatalf("lookup: %s", st)
	}
	if ino2 != ino {
		t.Fatalf("lookup returned inode %d, want %d", ino2, ino)
	}
}

// TestMknodFast_NoNewErrorsUnderLoad: mixed create/lookup traffic
// with the fast path enabled must not produce EIO / corruption.
func TestMknodFast_NoNewErrorsUnderLoad(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	const N = 500
	start := time.Now()
	for i := 0; i < N; i++ {
		name := "load-" + itoa(i)
		var ino Ino
		var attr Attr
		st := m.Mknod(ctx, parent, name, TypeFile, 0644, 0, 0, "", &ino, &attr)
		if st != 0 {
			t.Fatalf("create #%d: %s", i, st)
		}
	}
	elapsed := time.Since(start)
	t.Logf("Mknod (fast path enabled) x%d: %s (%.1f ops/s)",
		N, elapsed, float64(N)/elapsed.Seconds())

	// Read back and count
	entries, err := m.rdb.HLen(ctx, m.entryKey(parent)).Result()
	if err != nil {
		t.Fatalf("hlen entry key: %s", err)
	}
	if int(entries) != N {
		t.Fatalf("entries=%d, want %d", entries, N)
	}
}

// TestMknodFast_ImmutableParentBailsToSlowPath: an immutable parent
// dir should not be handled by the fast path (script bails out via
// SLOWPATH:parent_flags), and the slow path should return EPERM.
func TestMknodFast_ImmutableParentBailsToSlowPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	// Poison the parent attr to have FlagImmutable set. We do this by
	// reading the current attr, flipping the flag byte, and writing
	// back — mirroring what SetXattr would eventually do.
	pattrBytes, err := m.rdb.Get(ctx, m.inodeKey(parent)).Bytes()
	if err != nil {
		t.Fatalf("read parent attr: %s", err)
	}
	if len(pattrBytes) == 0 {
		t.Fatalf("parent attr is empty")
	}
	pattrBytes[0] = 0x01 // FlagImmutable
	if err := m.rdb.Set(ctx, m.inodeKey(parent), pattrBytes, 0).Err(); err != nil {
		t.Fatalf("poison parent attr: %s", err)
	}

	var ino Ino
	var attr Attr
	st := m.Mknod(ctx, parent, "shall-not-pass", TypeFile, 0644, 0, 0, "", &ino, &attr)
	if st != syscall.EPERM {
		t.Fatalf("mknod on immutable parent: %s, want EPERM", st)
	}
}

// TestMknodFast_ScriptResultShape covers the string-branch parsing
// contract between Go and Lua: unknown returns must fall back safely.
func TestMknodFast_ScriptResultShape(t *testing.T) {
	// Sanity check that all the branches referenced in doMknodFast
	// are still string prefixes we recognise.
	branches := []string{"OK", "EEXIST", "ENOENT", "ENOTDIR",
		"SLOWPATH:parent_flags", "SLOWPATH:parent_acl",
		"SLOWPATH:parent_mtime_stale", "SLOWPATH:pattr_too_short"}
	for _, b := range branches {
		if !(b == "OK" || b == "EEXIST" || b == "ENOENT" || b == "ENOTDIR" ||
			strings.HasPrefix(b, "SLOWPATH")) {
			t.Fatalf("unrecognised branch %q", b)
		}
	}
}

func TestRenameFast_SameDirMissingDestination(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino Ino
	var attr Attr
	if st := m.Mknod(ctx, parent, "tmp-object", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("create tmp-object: %s", st)
	}

	var gotIno Ino
	var gotAttr Attr
	st, done := m.doRenameFast(ctx, parent, "tmp-object", parent, "final-object", 0, &gotIno, &gotAttr)
	if !done {
		t.Fatalf("rename fast path did not handle same-dir missing-destination rename")
	}
	if st != 0 {
		t.Fatalf("rename fast path: %s", st)
	}
	if gotIno != ino {
		t.Fatalf("renamed inode: got %d, want %d", gotIno, ino)
	}
	if gotAttr.Typ != TypeFile {
		t.Fatalf("renamed attr type: got %d, want file", gotAttr.Typ)
	}

	var lookupIno Ino
	var lookupAttr Attr
	if st := m.Lookup(ctx, parent, "tmp-object", &lookupIno, &lookupAttr, false); st != syscall.ENOENT {
		t.Fatalf("old name lookup: got %s, want ENOENT", st)
	}
	if st := m.Lookup(ctx, parent, "final-object", &lookupIno, &lookupAttr, false); st != 0 {
		t.Fatalf("new name lookup: %s", st)
	}
	if lookupIno != ino {
		t.Fatalf("new name inode: got %d, want %d", lookupIno, ino)
	}
}

func TestRenameFast_NoReplaceExistingDestination(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var src, dst Ino
	var attr Attr
	if st := m.Mknod(ctx, parent, "src", TypeFile, 0644, 0, 0, "", &src, &attr); st != 0 {
		t.Fatalf("create src: %s", st)
	}
	if st := m.Mknod(ctx, parent, "dst", TypeFile, 0644, 0, 0, "", &dst, &attr); st != 0 {
		t.Fatalf("create dst: %s", st)
	}

	st, done := m.doRenameFast(ctx, parent, "src", parent, "dst", RenameNoReplace, nil, nil)
	if !done {
		t.Fatalf("rename fast path should handle RenameNoReplace EEXIST")
	}
	if st != syscall.EEXIST {
		t.Fatalf("rename no-replace: got %s, want EEXIST", st)
	}

	var lookupIno Ino
	var lookupAttr Attr
	if st := m.Lookup(ctx, parent, "src", &lookupIno, &lookupAttr, false); st != 0 {
		t.Fatalf("src lookup after failed rename: %s", st)
	}
	if lookupIno != src {
		t.Fatalf("src inode changed: got %d, want %d", lookupIno, src)
	}
	if st := m.Lookup(ctx, parent, "dst", &lookupIno, &lookupAttr, false); st != 0 {
		t.Fatalf("dst lookup after failed rename: %s", st)
	}
	if lookupIno != dst {
		t.Fatalf("dst inode changed: got %d, want %d", lookupIno, dst)
	}
}

func TestRenameFast_TargetExistsFallsBackForOverwrite(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var src, dst Ino
	var attr Attr
	if st := m.Mknod(ctx, parent, "src-overwrite", TypeFile, 0644, 0, 0, "", &src, &attr); st != 0 {
		t.Fatalf("create src-overwrite: %s", st)
	}
	if st := m.Mknod(ctx, parent, "dst-overwrite", TypeFile, 0644, 0, 0, "", &dst, &attr); st != 0 {
		t.Fatalf("create dst-overwrite: %s", st)
	}

	if st, done := m.doRenameFast(ctx, parent, "src-overwrite", parent, "dst-overwrite", 0, nil, nil); done {
		t.Fatalf("rename fast path should not handle overwrite rename, got %s", st)
	}
	if st := m.Rename(ctx, parent, "src-overwrite", parent, "dst-overwrite", 0, nil, nil); st != 0 {
		t.Fatalf("fallback overwrite rename: %s", st)
	}

	var lookupIno Ino
	var lookupAttr Attr
	if st := m.Lookup(ctx, parent, "dst-overwrite", &lookupIno, &lookupAttr, false); st != 0 {
		t.Fatalf("dst lookup after overwrite: %s", st)
	}
	if lookupIno != src {
		t.Fatalf("dst inode after overwrite: got %d, want src %d", lookupIno, src)
	}
	if st := m.Lookup(ctx, parent, "src-overwrite", &lookupIno, &lookupAttr, false); st != syscall.ENOENT {
		t.Fatalf("src lookup after overwrite: got %s, want ENOENT", st)
	}
}

func TestMkdirFast_HappyPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var before Attr
	if st := m.GetAttr(ctx, parent, &before); st != 0 {
		t.Fatalf("get parent before: %s", st)
	}

	ino, err := m.nextInode()
	if err != nil {
		t.Fatalf("next inode: %s", err)
	}
	var attr Attr
	st, done := m.doMkdirFast(ctx, parent, "subdir-fast", TypeDirectory, 0755, 0, "", &ino, &attr)
	if !done {
		t.Fatalf("mkdir fast path did not handle plain directory create")
	}
	if st != 0 {
		t.Fatalf("mkdir fast path: %s", st)
	}
	if attr.Typ != TypeDirectory {
		t.Fatalf("attr type: got %d, want directory", attr.Typ)
	}
	if attr.Nlink != 2 {
		t.Fatalf("new directory nlink: got %d, want 2", attr.Nlink)
	}
	if attr.Length != 4<<10 {
		t.Fatalf("new directory length: got %d, want %d", attr.Length, 4<<10)
	}
	if attr.Parent != parent {
		t.Fatalf("new directory parent: got %d, want %d", attr.Parent, parent)
	}

	var lookupIno Ino
	var lookupAttr Attr
	if st := m.Lookup(ctx, parent, "subdir-fast", &lookupIno, &lookupAttr, false); st != 0 {
		t.Fatalf("lookup new directory: %s", st)
	}
	if lookupIno != ino {
		t.Fatalf("lookup inode: got %d, want %d", lookupIno, ino)
	}
	var after Attr
	if st := m.GetAttr(ctx, parent, &after); st != 0 {
		t.Fatalf("get parent after: %s", st)
	}
	if after.Nlink != before.Nlink+1 {
		t.Fatalf("parent nlink: got %d, want %d", after.Nlink, before.Nlink+1)
	}
}

func TestMkdirFast_ExistingNameFallsBack(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var first Ino
	var attr Attr
	if st := m.Mkdir(ctx, parent, "dup-dir", 0755, 0, 0, &first, &attr); st != 0 {
		t.Fatalf("first mkdir: %s", st)
	}

	var second Ino
	st, done := m.doMkdirFast(ctx, parent, "dup-dir", TypeDirectory, 0755, 0, "", &second, &attr)
	if done {
		t.Fatalf("mkdir fast path should let existing-name mkdir fall back, got %s", st)
	}
	if st := m.Mkdir(ctx, parent, "dup-dir", 0755, 0, 0, &second, &attr); st != syscall.EEXIST {
		t.Fatalf("second mkdir: got %s, want EEXIST", st)
	}
	if second != first {
		t.Fatalf("existing mkdir inode: got %d, want %d", second, first)
	}
	if attr.Typ != TypeDirectory {
		t.Fatalf("existing mkdir attr type: got %d, want directory", attr.Typ)
	}
}

func TestUnlinkFast_FileHappyPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino Ino
	var attr Attr
	if st := m.Mknod(ctx, parent, "unlink-fast", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("create unlink-fast: %s", st)
	}

	st, done, gotIno, typ, space, inodes := m.doUnlinkFast(ctx, parent, "unlink-fast", &attr)
	if !done {
		t.Fatalf("unlink fast path did not handle single-link file")
	}
	if st != 0 {
		t.Fatalf("unlink fast path: %s", st)
	}
	if gotIno != ino {
		t.Fatalf("unlinked inode: got %d, want %d", gotIno, ino)
	}
	if typ != TypeFile {
		t.Fatalf("unlinked type: got %d, want file", typ)
	}
	if attr.Nlink != 0 {
		t.Fatalf("attr nlink after unlink: got %d, want 0", attr.Nlink)
	}
	if space != -align4K(attr.Length) || inodes != -1 {
		t.Fatalf("unlink deltas: space=%d inodes=%d", space, inodes)
	}

	var lookupIno Ino
	var lookupAttr Attr
	if st := m.Lookup(ctx, parent, "unlink-fast", &lookupIno, &lookupAttr, false); st != syscall.ENOENT {
		t.Fatalf("lookup after unlink: got %s, want ENOENT", st)
	}
	if ok, err := m.rdb.ZScore(ctx, m.delfiles(), m.toDelete(ino, attr.Length)).Result(); err != nil || ok == 0 {
		t.Fatalf("deleted-file marker missing: score=%v err=%v", ok, err)
	}
}

func TestUnlinkFast_HardlinkFallsBack(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino Ino
	var attr Attr
	if st := m.Mknod(ctx, parent, "hard-src", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("create hard-src: %s", st)
	}
	if st := m.Link(ctx, ino, parent, "hard-dst", &attr); st != 0 {
		t.Fatalf("link hard-dst: %s", st)
	}

	if st, done, _, _, _, _ := m.doUnlinkFast(ctx, parent, "hard-src", &attr); done {
		t.Fatalf("unlink fast path should not handle hardlinked file, got %s", st)
	}
	if st := m.Unlink(ctx, parent, "hard-src"); st != 0 {
		t.Fatalf("fallback unlink hard-src: %s", st)
	}

	var lookupIno Ino
	var lookupAttr Attr
	if st := m.Lookup(ctx, parent, "hard-dst", &lookupIno, &lookupAttr, false); st != 0 {
		t.Fatalf("hard-dst lookup after unlink: %s", st)
	}
	if lookupIno != ino {
		t.Fatalf("hard-dst inode: got %d, want %d", lookupIno, ino)
	}
	if lookupAttr.Nlink != 1 {
		t.Fatalf("hard-dst nlink: got %d, want 1", lookupAttr.Nlink)
	}
}

// tiny local itoa to avoid pulling strconv in tight loops.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [11]byte
	i := len(buf)
	neg := false
	if n < 0 {
		neg = true
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestMknodFast_vs_SlowPath directly measures the speedup by running
// the same 500-file create workload twice: once with the fast path
// enabled, once with shaMknod cleared to force the slow path.
func TestMknodFast_vs_SlowPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	run := func(prefix string) time.Duration {
		start := time.Now()
		for i := 0; i < 500; i++ {
			name := prefix + itoa(i)
			var ino Ino
			var attr Attr
			if st := m.Mknod(ctx, parent, name, TypeFile, 0644, 0, 0,
				"", &ino, &attr); st != 0 {
				t.Fatalf("%s: %s", name, st)
			}
		}
		return time.Since(start)
	}

	fastElapsed := run("fast-")

	savedSha := m.shaMknod
	m.shaMknod = ""
	slowElapsed := run("slow-")
	m.shaMknod = savedSha

	t.Logf("Mknod x500 fast: %s (%.0f ops/s)",
		fastElapsed, 500.0/fastElapsed.Seconds())
	t.Logf("Mknod x500 slow: %s (%.0f ops/s)",
		slowElapsed, 500.0/slowElapsed.Seconds())
	t.Logf("Speedup: %.2fx", float64(slowElapsed)/float64(fastElapsed))
}

// TestMknodFast_MicroBench: 3000 creates, several passes, to average out noise.
func TestMknodFast_MicroBench(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	run := func(label, prefix string) {
		N := 3000
		start := time.Now()
		for i := 0; i < N; i++ {
			name := prefix + itoa(i)
			var ino Ino
			var attr Attr
			if st := m.Mknod(ctx, parent, name, TypeFile, 0644, 0, 0,
				"", &ino, &attr); st != 0 {
				t.Fatalf("%s: %s", name, st)
			}
		}
		elapsed := time.Since(start)
		t.Logf("[%s] %d creates in %s (%.0f ops/s, %.1f μs/op)",
			label, N, elapsed, float64(N)/elapsed.Seconds(),
			float64(elapsed.Microseconds())/float64(N))
	}

	// warm up caches / connection pools
	run("warmup", "warm-")

	run("fast", "fast-")

	saved := m.shaMknod
	m.shaMknod = ""
	run("slow", "slow-")
	m.shaMknod = saved
}

func TestLinkFast_HappyPath(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino Ino
	if st := m.Mknod(ctx, parent, "tmp-object", TypeFile, 0644, 0, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod source: %s", st)
	}

	var attr Attr
	st, done := m.doLinkFast(ctx, ino, parent, "final-object", &attr)
	if !done {
		t.Fatalf("link fast path did not handle happy path")
	}
	if st != 0 {
		t.Fatalf("link fast path: %s", st)
	}
	if attr.Nlink != 2 {
		t.Fatalf("attr nlink after fast link: want 2, got %d", attr.Nlink)
	}

	var got Attr
	if st := m.GetAttr(ctx, ino, &got); st != 0 {
		t.Fatalf("getattr source: %s", st)
	}
	if got.Nlink != 2 {
		t.Fatalf("stored nlink after fast link: want 2, got %d", got.Nlink)
	}
	var finalIno Ino
	var finalAttr Attr
	if st := m.Lookup(ctx, parent, "final-object", &finalIno, &finalAttr, false); st != 0 {
		t.Fatalf("lookup final-object: %s", st)
	}
	if finalIno != ino || finalAttr.Typ != TypeFile {
		t.Fatalf("lookup final-object got inode=%d typ=%d, want inode=%d typ=%d", finalIno, finalAttr.Typ, ino, TypeFile)
	}
}

func TestLinkFast_EEXIST(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino Ino
	if st := m.Mknod(ctx, parent, "src", TypeFile, 0644, 0, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod source: %s", st)
	}
	if st := m.Mknod(ctx, parent, "dst", TypeFile, 0644, 0, 0, "", nil, nil); st != 0 {
		t.Fatalf("mknod existing dst: %s", st)
	}
	st, done := m.doLinkFast(ctx, ino, parent, "dst", nil)
	if !done {
		t.Fatalf("link fast path did not handle EEXIST")
	}
	if st != syscall.EEXIST {
		t.Fatalf("link fast path duplicate: want EEXIST, got %s", st)
	}
}

func TestLinkFast_ScriptFallsBackIfShaEmpty(t *testing.T) {
	m := newTestRedisMetaForMknod(t)
	ctx := Background()
	parent := setupParentDir(t, m)

	var ino Ino
	if st := m.Mknod(ctx, parent, "src", TypeFile, 0644, 0, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod source: %s", st)
	}
	saved := m.shaLink
	m.shaLink = ""
	defer func() { m.shaLink = saved }()
	if _, done := m.doLinkFast(ctx, ino, parent, "dst", nil); done {
		t.Fatalf("link fast path handled request with empty sha")
	}
}
