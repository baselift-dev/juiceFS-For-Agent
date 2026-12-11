/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */

package vfs

import (
	"context"
	"reflect"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
)

type countingInlinePayloadMeta struct {
	meta.Meta

	reads   atomic.Int64
	payload []byte
}

func (m *countingInlinePayloadMeta) StoreInlineSlice(ctx meta.Context, sliceId uint64, payload []byte) syscall.Errno {
	return 0
}

func (m *countingInlinePayloadMeta) ReadInlineSlice(ctx meta.Context, sliceId uint64, out *[]byte) syscall.Errno {
	m.reads.Add(1)
	*out = append((*out)[:0], m.payload...)
	return 0
}

func (m *countingInlinePayloadMeta) DeleteInlineSlice(ctx meta.Context, sliceId uint64) syscall.Errno {
	return 0
}

func TestMergePendingMetaSlicesOverwritesStalePrefix(t *testing.T) {
	stale := []meta.Slice{{Id: 11, Size: 8, Off: 0, Len: 8}}
	pending := []positionedMetaSlice{{
		off:   0,
		slice: meta.Slice{Id: pendingSliceIdBit | 1, Size: 7, Off: 0, Len: 7},
	}}

	got := mergePendingMetaSlices(stale, pending)
	want := []meta.Slice{
		{Id: pendingSliceIdBit | 1, Size: 7, Off: 0, Len: 7},
		{Id: 11, Size: 8, Off: 7, Len: 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("merged slices mismatch:\n got: %+v\nwant: %+v", got, want)
	}
}

func TestMergePendingMetaSlicesOverwritesMiddle(t *testing.T) {
	stale := []meta.Slice{{Id: 11, Size: 10, Off: 0, Len: 10}}
	pending := []positionedMetaSlice{{
		off:   3,
		slice: meta.Slice{Id: pendingSliceIdBit | 2, Size: 4, Off: 0, Len: 4},
	}}

	got := mergePendingMetaSlices(stale, pending)
	want := []meta.Slice{
		{Id: 11, Size: 10, Off: 0, Len: 3},
		{Id: pendingSliceIdBit | 2, Size: 4, Off: 0, Len: 4},
		{Id: 11, Size: 10, Off: 7, Len: 3},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("merged slices mismatch:\n got: %+v\nwant: %+v", got, want)
	}
}

func TestMergePendingMetaSlicesPreservesHole(t *testing.T) {
	pending := []positionedMetaSlice{{
		off:   4,
		slice: meta.Slice{Id: pendingSliceIdBit | 3, Size: 3, Off: 0, Len: 3},
	}}

	got := mergePendingMetaSlices(nil, pending)
	want := []meta.Slice{
		{Size: 4, Len: 4},
		{Id: pendingSliceIdBit | 3, Size: 3, Off: 0, Len: 3},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("merged slices mismatch:\n got: %+v\nwant: %+v", got, want)
	}
}

func TestMergePendingMetaSlicesSkipsRemoteCommittedSlice(t *testing.T) {
	remote := []meta.Slice{{Id: 99, Size: 8, Off: 0, Len: 8}}
	pending := []positionedMetaSlice{{
		off:    0,
		realID: 99,
		slice:  meta.Slice{Id: pendingSliceIdBit | 4, Size: 8, Off: 0, Len: 8},
	}}

	got := mergePendingMetaSlices(remote, pending)
	if !reflect.DeepEqual(got, remote) {
		t.Fatalf("committed pending slice was merged:\n got: %+v\nwant:%+v", got, remote)
	}
}

func TestPendingPayloadCleanupExpiresEntries(t *testing.T) {
	r := &dataReader{}
	beforeEntries := packPendingPayloadEntries.Load()
	beforeBytes := packPendingPayloadBytes.Load()

	s := r.registerPendingPayload(chunk.PendingSliceView{
		SliceId: 1,
		Size:    4,
		Payload: []byte("data"),
	})
	if got := packPendingPayloadEntries.Load() - beforeEntries; got != 1 {
		t.Fatalf("pending entries delta: want 1, got %d", got)
	}
	if got := packPendingPayloadBytes.Load() - beforeBytes; got != 4 {
		t.Fatalf("pending bytes delta: want 4, got %d", got)
	}
	if s.Id&pendingSliceIdBit == 0 {
		t.Fatalf("registered pending slice did not get fake id bit: %x", s.Id)
	}

	r.cleanupPendingPayloads(time.Now().Add(pendingPayloadTTL+time.Second), pendingPayloadTTL)
	if _, ok := r.pendingPayloads.Load(s.Id); ok {
		t.Fatalf("expired pending payload still present")
	}
	if got := packPendingPayloadEntries.Load() - beforeEntries; got != 0 {
		t.Fatalf("pending entries leaked: delta %d", got)
	}
	if got := packPendingPayloadBytes.Load() - beforeBytes; got != 0 {
		t.Fatalf("pending bytes leaked: delta %d", got)
	}
}

func TestReadSlicePendingPayloadDoesNotDeleteImmediately(t *testing.T) {
	r := &dataReader{}
	s := r.registerPendingPayload(chunk.PendingSliceView{
		SliceId: 2,
		Size:    4,
		Payload: []byte("data"),
	})
	defer r.forgetPendingPayload(s.Id)

	page := chunk.NewPage(make([]byte, 2))
	if err := r.readSlice(context.Background(), &s, page, 0); err != nil {
		t.Fatalf("read pending payload: %s", err)
	}
	if string(page.Data) != "da" {
		t.Fatalf("pending read mismatch: %q", string(page.Data))
	}
	if _, ok := r.pendingPayloads.Load(s.Id); !ok {
		t.Fatalf("pending payload was deleted after partial page read")
	}
}

func TestReadSliceInlinePayloadUsesLocalCache(t *testing.T) {
	store := &countingInlinePayloadMeta{payload: []byte("remote")}
	r := &dataReader{m: store}
	s := meta.Slice{Id: meta.InlineSliceIDBit | 123, Size: 6, Off: 0, Len: 6}
	r.cacheInlinePayload(s.Id, []byte("cached"))

	page := chunk.NewPage(make([]byte, 3))
	if err := r.readSlice(context.Background(), &s, page, 1); err != nil {
		t.Fatalf("read cached inline payload: %s", err)
	}
	if string(page.Data) != "ach" {
		t.Fatalf("cached inline read mismatch: %q", string(page.Data))
	}
	if got := store.reads.Load(); got != 0 {
		t.Fatalf("backend ReadInlineSlice calls = %d, want 0", got)
	}
}

func TestInlinePayloadCacheCleanupExpiresEntry(t *testing.T) {
	store := &countingInlinePayloadMeta{payload: []byte("remote")}
	r := &dataReader{m: store}
	s := meta.Slice{Id: meta.InlineSliceIDBit | 124, Size: 6, Off: 0, Len: 6}
	r.cacheInlinePayload(s.Id, []byte("cached"))
	r.cleanupInlinePayloads(time.Now().Add(inlinePayloadCacheTTL+time.Second), inlinePayloadCacheTTL)

	page := chunk.NewPage(make([]byte, 3))
	if err := r.readSlice(context.Background(), &s, page, 0); err != nil {
		t.Fatalf("read expired inline payload: %s", err)
	}
	if string(page.Data) != "rem" {
		t.Fatalf("backend inline read mismatch: %q", string(page.Data))
	}
	if got := store.reads.Load(); got != 1 {
		t.Fatalf("backend ReadInlineSlice calls = %d, want 1", got)
	}
}

func TestLocalPendingSliceCommitRetainsUntilCleanup(t *testing.T) {
	r := &dataReader{}
	inode := meta.Ino(2)
	slice := meta.Slice{Id: 123, Size: 4, Off: 0, Len: 4}
	r.addLocalPendingSlice(inode, 0, 0, slice, []byte("data"))
	r.removeLocalPendingSlice(inode, 0, slice.Id)
	if got := r.lookupLocalPendingSlices(uint64(inode), 0); len(got) != 1 {
		t.Fatalf("committed pending slices before cleanup = %d, want 1", len(got))
	}

	r.cleanupLocalPendingSlices(time.Now().Add(localPendingCommittedTTL+time.Second), localPendingCommittedTTL)
	if got := r.lookupLocalPendingSlices(uint64(inode), 0); len(got) != 0 {
		t.Fatalf("committed pending slices after cleanup = %d, want 0", len(got))
	}
}
