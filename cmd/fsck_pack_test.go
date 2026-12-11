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
 */

package cmd

import (
	"bytes"
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
)

type fsckCountingMeta struct {
	meta.Meta
	writeBatchEntries []meta.WriteBatchEntry
}

type fsckPackRef struct {
	size  uint32
	total uint32
	live  uint32
}

type fsckPackConsistencyMeta struct {
	meta.Meta
	refs       map[uint64]fsckPackRef
	placements []meta.PackedSlice
	registered int
}

func (m *fsckPackConsistencyMeta) ScanPacks(_ meta.Context, walker func(uint64, uint32, uint32, uint32) bool) syscall.Errno {
	for id, ref := range m.refs {
		if !walker(id, ref.size, ref.total, ref.live) {
			return syscall.EINTR
		}
	}
	return 0
}

func (m *fsckPackConsistencyMeta) ScanPackedSlices(_ meta.Context, walker func(meta.PackedSlice) bool) syscall.Errno {
	for _, placement := range m.placements {
		if !walker(placement) {
			return syscall.EINTR
		}
	}
	return 0
}

func (m *fsckPackConsistencyMeta) ScanPackOwners(_ meta.Context, _ func(meta.PackedSliceOwner) bool) syscall.Errno {
	return 0
}

func (m *fsckPackConsistencyMeta) RegisterPack(_ meta.Context, id uint64, size uint32, entries []meta.PackedSlice) syscall.Errno {
	if _, exists := m.refs[id]; exists {
		return syscall.EEXIST
	}
	m.refs[id] = fsckPackRef{size: size, total: uint32(len(entries)), live: uint32(len(entries))}
	m.registered++
	return 0
}

func (m *fsckPackConsistencyMeta) DeletePack(_ meta.Context, id uint64) syscall.Errno {
	delete(m.refs, id)
	return 0
}

func (m *fsckCountingMeta) WriteBatch(ctx meta.Context, entries []meta.WriteBatchEntry) syscall.Errno {
	m.writeBatchEntries = append(m.writeBatchEntries, append([]meta.WriteBatchEntry(nil), entries...)...)
	return m.Meta.WriteBatch(ctx, entries)
}

func TestFsckPackConsistencyRepairsMissingPackRef(t *testing.T) {
	ctx := context.Background()
	raw, err := object.CreateStorage("mem", t.Name(), "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	packBlob := object.WithPrefix(raw, "packs/")
	placement := meta.PackedSlice{SliceId: 101, Size: 256, PackId: 201, Offset: 0}
	key := fsckPackObjectKey(placement.PackId, placement.Size, false)
	if err := packBlob.Put(ctx, key, bytes.NewReader(make([]byte, placement.Size))); err != nil {
		t.Fatal(err)
	}
	m := &fsckPackConsistencyMeta{
		refs:       make(map[uint64]fsckPackRef),
		placements: []meta.PackedSlice{placement},
	}
	if err := fsckPackConsistency(ctx, m, packBlob, map[string]int64{key: int64(placement.Size)}, false, true, nil); err != nil {
		t.Fatalf("repair missing packRef: %s", err)
	}
	if m.registered != 1 {
		t.Fatalf("RegisterPack calls = %d, want 1", m.registered)
	}
	if ref := m.refs[placement.PackId]; ref.size != placement.Size || ref.total != 1 || ref.live != 1 {
		t.Fatalf("rebuilt ref = %+v", ref)
	}
}

func TestFsckPackConsistencyRejectsMissingObject(t *testing.T) {
	raw, err := object.CreateStorage("mem", t.Name(), "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	m := &fsckPackConsistencyMeta{
		refs:       map[uint64]fsckPackRef{301: {size: 128, total: 1, live: 1}},
		placements: []meta.PackedSlice{{SliceId: 302, Size: 128, PackId: 301}},
	}
	if err := fsckPackConsistency(context.Background(), m, object.WithPrefix(raw, "packs/"), map[string]int64{}, false, true, nil); err == nil {
		t.Fatal("missing live pack object was accepted")
	}
}

func TestFsckPackConsistencyRejectsCounterMismatch(t *testing.T) {
	ctx := context.Background()
	raw, err := object.CreateStorage("mem", t.Name(), "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	packBlob := object.WithPrefix(raw, "packs/")
	key := fsckPackObjectKey(401, 128, false)
	if err := packBlob.Put(ctx, key, bytes.NewReader(make([]byte, 128))); err != nil {
		t.Fatal(err)
	}
	m := &fsckPackConsistencyMeta{
		refs:       map[uint64]fsckPackRef{401: {size: 128, total: 2, live: 2}},
		placements: []meta.PackedSlice{{SliceId: 402, Size: 128, PackId: 401}},
	}
	if err := fsckPackConsistency(ctx, m, packBlob, map[string]int64{key: 128}, false, true, nil); err == nil {
		t.Fatal("pack counter mismatch was accepted")
	}
}

func TestFsckRepairDeferredPackOwners(t *testing.T) {
	m := meta.NewClient("redis://127.0.0.1:6379/13", &meta.Config{})
	if m == nil {
		t.Skip("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed: %s", err)
	}
	format := &meta.Format{
		Name:           "fsck-pack-repair",
		BlockSize:      1024,
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := m.Init(format, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}
	defer func() { _ = m.CloseSession() }()

	ctx := meta.NewContext(0, 0, []uint32{0})
	var ino meta.Ino
	if st := m.Mknod(ctx, meta.RootInode, "recovered", meta.TypeFile, 0644, 022, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var sid uint64
	if st := m.NewSlice(ctx, &sid); st != 0 {
		t.Fatalf("new slice: %s", st)
	}
	var packId uint64
	if st := m.NewSlice(ctx, &packId); st != 0 {
		t.Fatalf("new pack id: %s", st)
	}
	now := time.Now()
	if st := m.RegisterPack(ctx, packId, 4096, []meta.PackedSlice{{
		SliceId:        sid,
		Size:           4096,
		PackId:         packId,
		Offset:         0,
		OwnerInode:     ino,
		OwnerIndx:      0,
		OwnerOff:       0,
		OwnerMtimeUnix: now.Unix(),
		OwnerMtimeNsec: uint32(now.Nanosecond()),
	}}); st != 0 {
		t.Fatalf("register pack: %s", st)
	}
	if st := m.SetInodeLen(ctx, ino, 4096, now); st != 0 {
		t.Fatalf("set inode len: %s", st)
	}

	var before []meta.Slice
	if st := m.Read(ctx, ino, 0, &before); st != 0 {
		t.Fatalf("read before repair: %s", st)
	}
	if len(before) != 0 {
		t.Fatalf("test setup expected missing chunk list before repair, got %+v", before)
	}

	if err := fsckRepairDeferredPackOwners(m, true, map[meta.Ino][]meta.Slice{ino: nil}, map[uint64]bool{packId: true}); err != nil {
		t.Fatalf("repair deferred pack owners: %s", err)
	}

	var after []meta.Slice
	if st := m.Read(ctx, ino, 0, &after); st != 0 {
		t.Fatalf("read after repair: %s", st)
	}
	if len(after) != 1 || after[0].Id != sid || after[0].Size != 4096 || after[0].Len != 4096 {
		t.Fatalf("repair did not rebuild expected slice: %+v", after)
	}
}

func TestFsckRepairDeferredPackOwnersSkipsInconsistentExistingSlice(t *testing.T) {
	m := meta.NewClient("redis://127.0.0.1:6379/13", &meta.Config{})
	if m == nil {
		t.Skip("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed: %s", err)
	}
	format := &meta.Format{
		Name:           "fsck-pack-repair-inconsistent",
		BlockSize:      1024,
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := m.Init(format, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}
	defer func() { _ = m.CloseSession() }()

	ctx := meta.NewContext(0, 0, []uint32{0})
	var ino meta.Ino
	if st := m.Mknod(ctx, meta.RootInode, "inconsistent", meta.TypeFile, 0644, 022, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var sid uint64
	if st := m.NewSlice(ctx, &sid); st != 0 {
		t.Fatalf("new slice: %s", st)
	}
	var packId uint64
	if st := m.NewSlice(ctx, &packId); st != 0 {
		t.Fatalf("new pack id: %s", st)
	}
	now := time.Now()
	if st := m.RegisterPack(ctx, packId, 4096, []meta.PackedSlice{{
		SliceId:        sid,
		Size:           4096,
		PackId:         packId,
		Offset:         0,
		OwnerInode:     ino,
		OwnerIndx:      0,
		OwnerOff:       0,
		OwnerMtimeUnix: now.Unix(),
		OwnerMtimeNsec: uint32(now.Nanosecond()),
	}}); st != 0 {
		t.Fatalf("register pack: %s", st)
	}
	if st := m.WriteBatch(ctx, []meta.WriteBatchEntry{{
		Inode: ino,
		Indx:  1,
		Off:   0,
		Slice: meta.Slice{Id: sid, Size: 4096, Off: 0, Len: 4096},
	}}); st != 0 {
		t.Fatalf("seed inconsistent writebatch: %s", st)
	}

	if err := fsckRepairDeferredPackOwners(m, true, map[meta.Ino][]meta.Slice{
		ino: {{Id: sid, Size: 4096, Len: 4096}},
	}, map[uint64]bool{packId: true}); err != nil {
		t.Fatalf("repair deferred pack owners: %s", err)
	}

	var repaired []meta.Slice
	if st := m.Read(ctx, ino, 0, &repaired); st != 0 {
		t.Fatalf("read owner chunk after repair: %s", st)
	}
	if len(repaired) != 0 {
		t.Fatalf("repair duplicated inconsistent slice into owner chunk: %+v", repaired)
	}
}

func TestFsckRepairDeferredPackOwnersSkipsCoveredRange(t *testing.T) {
	m := meta.NewClient("redis://127.0.0.1:6379/13", &meta.Config{})
	if m == nil {
		t.Skip("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed: %s", err)
	}
	format := &meta.Format{
		Name:           "fsck-pack-repair-covered",
		BlockSize:      1024,
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := m.Init(format, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}
	defer func() { _ = m.CloseSession() }()

	ctx := meta.NewContext(0, 0, []uint32{0})
	var ino meta.Ino
	if st := m.Mknod(ctx, meta.RootInode, "covered", meta.TypeFile, 0644, 022, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var staleSid uint64
	if st := m.NewSlice(ctx, &staleSid); st != 0 {
		t.Fatalf("new stale slice: %s", st)
	}
	var liveSid uint64
	if st := m.NewSlice(ctx, &liveSid); st != 0 {
		t.Fatalf("new live slice: %s", st)
	}
	var packId uint64
	if st := m.NewSlice(ctx, &packId); st != 0 {
		t.Fatalf("new pack id: %s", st)
	}
	now := time.Now()
	if st := m.RegisterPack(ctx, packId, 4096, []meta.PackedSlice{{
		SliceId:        staleSid,
		Size:           4096,
		PackId:         packId,
		Offset:         0,
		OwnerInode:     ino,
		OwnerIndx:      0,
		OwnerOff:       0,
		OwnerMtimeUnix: now.Unix(),
		OwnerMtimeNsec: uint32(now.Nanosecond()),
	}}); st != 0 {
		t.Fatalf("register pack: %s", st)
	}
	if st := m.WriteBatch(ctx, []meta.WriteBatchEntry{{
		Inode: ino,
		Indx:  0,
		Off:   0,
		Slice: meta.Slice{Id: liveSid, Size: 4096, Off: 0, Len: 4096},
	}}); st != 0 {
		t.Fatalf("seed live writebatch: %s", st)
	}

	if err := fsckRepairDeferredPackOwners(m, true, map[meta.Ino][]meta.Slice{
		ino: {{Id: liveSid, Size: 4096, Len: 4096}},
	}, map[uint64]bool{packId: true}); err != nil {
		t.Fatalf("repair deferred pack owners: %s", err)
	}

	var repaired []meta.Slice
	if st := m.Read(ctx, ino, 0, &repaired); st != 0 {
		t.Fatalf("read covered chunk after repair: %s", st)
	}
	if len(repaired) != 1 || repaired[0].Id != liveSid {
		t.Fatalf("repair resurrected stale owner hint: %+v", repaired)
	}
}

func TestFsckRepairDeferredPackOwnersSkipsOverlappingMissingHints(t *testing.T) {
	m := meta.NewClient("redis://127.0.0.1:6379/13", &meta.Config{})
	if m == nil {
		t.Skip("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed: %s", err)
	}
	format := &meta.Format{
		Name:           "fsck-pack-repair-overlap",
		BlockSize:      1024,
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := m.Init(format, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}
	defer func() { _ = m.CloseSession() }()

	ctx := meta.NewContext(0, 0, []uint32{0})
	var ino meta.Ino
	if st := m.Mknod(ctx, meta.RootInode, "overlap", meta.TypeFile, 0644, 022, 0, "", &ino, nil); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var firstSid, secondSid uint64
	if st := m.NewSlice(ctx, &firstSid); st != 0 {
		t.Fatalf("new first slice: %s", st)
	}
	if st := m.NewSlice(ctx, &secondSid); st != 0 {
		t.Fatalf("new second slice: %s", st)
	}
	var packId uint64
	if st := m.NewSlice(ctx, &packId); st != 0 {
		t.Fatalf("new pack id: %s", st)
	}
	now := time.Now()
	entries := []meta.PackedSlice{
		{
			SliceId:        firstSid,
			Size:           4096,
			PackId:         packId,
			Offset:         0,
			OwnerInode:     ino,
			OwnerIndx:      0,
			OwnerOff:       0,
			OwnerMtimeUnix: now.Unix(),
			OwnerMtimeNsec: uint32(now.Nanosecond()),
		},
		{
			SliceId:        secondSid,
			Size:           4096,
			PackId:         packId,
			Offset:         4096,
			OwnerInode:     ino,
			OwnerIndx:      0,
			OwnerOff:       0,
			OwnerMtimeUnix: now.Unix(),
			OwnerMtimeNsec: uint32(now.Nanosecond()),
		},
	}
	if st := m.RegisterPack(ctx, packId, 8192, entries); st != 0 {
		t.Fatalf("register pack: %s", st)
	}
	if st := m.SetInodeLen(ctx, ino, 4096, now); st != 0 {
		t.Fatalf("set inode len: %s", st)
	}

	counting := &fsckCountingMeta{Meta: m}
	if err := fsckRepairDeferredPackOwners(counting, true, map[meta.Ino][]meta.Slice{ino: nil}, map[uint64]bool{packId: true}); err != nil {
		t.Fatalf("repair deferred pack owners: %s", err)
	}
	if len(counting.writeBatchEntries) != 1 {
		t.Fatalf("repair should queue exactly one overlapping owner hint, got %d entries: %+v",
			len(counting.writeBatchEntries), counting.writeBatchEntries)
	}
}
