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

package cmd

import (
	"bytes"
	"context"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
)

type fsckInlineStore map[uint64][]byte

func (s fsckInlineStore) StoreInlineSlice(ctx meta.Context, sliceId uint64, payload []byte) syscall.Errno {
	s[sliceId] = payload
	return 0
}

func (s fsckInlineStore) ReadInlineSlice(ctx meta.Context, sliceId uint64, out *[]byte) syscall.Errno {
	payload, ok := s[sliceId]
	if !ok {
		return syscall.ENOENT
	}
	*out = payload
	return 0
}

func (s fsckInlineStore) DeleteInlineSlice(ctx meta.Context, sliceId uint64) syscall.Errno {
	delete(s, sliceId)
	return 0
}

type fsckPackedLookup map[uint64]meta.PackedSlice

func (l fsckPackedLookup) LookupPackedSlice(ctx meta.Context, sliceId uint64, out *meta.PackedSlice) syscall.Errno {
	p, ok := l[sliceId]
	if !ok {
		return syscall.ENOENT
	}
	*out = p
	return 0
}

func TestFsckInlinePayloadStatus(t *testing.T) {
	id := meta.InlineSliceIDBit | 77
	store := fsckInlineStore{id: []byte("abcd")}
	if st := fsckInlinePayloadStatus(meta.Background(), store, meta.Slice{Id: id, Size: 4}); st != 0 {
		t.Fatalf("valid inline payload: %s", st)
	}
	if st := fsckInlinePayloadStatus(meta.Background(), store, meta.Slice{Id: id, Size: 5}); st != syscall.EIO {
		t.Fatalf("short inline payload: want EIO, got %s", st)
	}
	if st := fsckInlinePayloadStatus(meta.Background(), store, meta.Slice{Id: id + 1, Size: 1}); st != syscall.ENOENT {
		t.Fatalf("missing inline payload: want ENOENT, got %s", st)
	}
	if st := fsckInlinePayloadStatus(meta.Background(), nil, meta.Slice{Id: id, Size: 1}); st != syscall.ENOTSUP {
		t.Fatalf("nil inline store: want ENOTSUP, got %s", st)
	}
}

func TestFsckPackedSliceObjectStatus(t *testing.T) {
	ctx := context.Background()
	raw, err := object.CreateStorage("mem", t.Name(), "", "", "")
	if err != nil {
		t.Fatalf("create storage: %s", err)
	}
	packBlob := object.WithPrefix(raw, "packs/")

	sliceId := uint64(123)
	pack := meta.PackedSlice{
		SliceId:  sliceId,
		Size:     4096,
		PackId:   456,
		Offset:   0,
		PackSize: 4096,
	}
	key := fsckPackObjectKey(pack.PackId, pack.PackSize, false)
	if err := packBlob.Put(ctx, key, bytes.NewReader(bytes.Repeat([]byte{1}, int(pack.PackSize)))); err != nil {
		t.Fatalf("put pack object: %s", err)
	}

	lookup := fsckPackedLookup{sliceId: pack}
	packed, gotKey, err := fsckPackedSliceObjectStatus(ctx, meta.Background(), lookup, packBlob, nil, false,
		meta.Slice{Id: sliceId, Size: pack.Size})
	if err != nil {
		t.Fatalf("packed slice with pack object should be valid: %s", err)
	}
	if !packed || gotKey != key {
		t.Fatalf("packed=%v key=%q, want true %q", packed, gotKey, key)
	}

	packed, gotKey, err = fsckPackedSliceObjectStatus(ctx, meta.Background(), lookup, packBlob, map[string]int64{key: int64(pack.PackSize)}, false,
		meta.Slice{Id: sliceId, Size: pack.Size})
	if err != nil {
		t.Fatalf("listed pack object should be valid: %s", err)
	}
	if !packed || gotKey != key {
		t.Fatalf("listed packed=%v key=%q, want true %q", packed, gotKey, key)
	}

	packed, _, err = fsckPackedSliceObjectStatus(ctx, meta.Background(), fsckPackedLookup{}, packBlob, nil, false,
		meta.Slice{Id: 999, Size: 1})
	if err != nil || packed {
		t.Fatalf("unpacked slice: packed=%v err=%v, want false nil", packed, err)
	}

	packed, _, err = fsckPackedSliceObjectStatus(ctx, meta.Background(), lookup, packBlob, map[string]int64{}, false,
		meta.Slice{Id: sliceId, Size: pack.Size})
	if !packed || err == nil {
		t.Fatalf("missing listed pack: packed=%v err=%v, want true error", packed, err)
	}

	packed, _, err = fsckPackedSliceObjectStatus(ctx, meta.Background(), lookup, packBlob, nil, false,
		meta.Slice{Id: sliceId, Size: pack.Size + 1})
	if !packed || err == nil {
		t.Fatalf("mismatched packed slice size: packed=%v err=%v, want true error", packed, err)
	}
}
