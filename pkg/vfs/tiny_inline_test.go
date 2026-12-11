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
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package vfs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/prometheus/client_golang/prometheus"
)

func createTinyInlineTestVFS(t *testing.T) (*VFS, object.ObjectStorage, meta.Meta, func()) {
	t.Helper()
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/jfs"
	m := meta.NewClient("redis://127.0.0.1:6379/14", metaConf)
	if m == nil {
		t.Skipf("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed: %s", err)
	}
	format := &meta.Format{
		Name:      "tiny-inline-test",
		UUID:      uuid.NewString(),
		Storage:   "mem",
		BlockSize: 1024,
		DirStats:  true,
	}
	if err := m.Init(format, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}

	blob, err := object.CreateStorage("mem", "tiny-inline-test", "", "", "")
	if err != nil {
		t.Fatalf("mem storage: %s", err)
	}
	chunkConf := &chunk.Config{
		BlockSize:              format.BlockSize * 1024,
		CacheDir:               filepath.Join(t.TempDir(), "cache"),
		CacheMode:              0600,
		CacheSize:              10 << 20,
		CacheChecksum:          chunk.CsNone,
		CacheScanInterval:      5 * time.Minute,
		MaxUpload:              2,
		MaxDownload:            8,
		MaxRetries:             3,
		PutTimeout:             5 * time.Second,
		GetTimeout:             5 * time.Second,
		AutoCreate:             true,
		BufferSize:             10 << 20,
		Writeback:              true,
		WritebackThresholdSize: 1 << 20,
		UploadDelay:            0,
		CacheFullBlock:         true,
		TinyInlineThreshold:    4096,
	}
	chunkConf.SelfCheck(format.UUID)
	conf := &Config{
		Meta:     metaConf,
		Format:   *format,
		Version:  "Juicefs",
		Chunk:    chunkConf,
		FuseOpts: &FuseOptions{},
	}
	registry := prometheus.NewRegistry()
	registerer := prometheus.WrapRegistererWithPrefix("juicefs_",
		prometheus.WrapRegistererWith(prometheus.Labels{"mp": "/jfs", "vol_name": format.Name}, registry))
	store := chunk.NewCachedStore(blob, *chunkConf, registry)
	v, err := NewVFS(conf, m, store, registerer, registry)
	if err != nil {
		t.Fatalf("create VFS: %s", err)
	}
	cleanup := func() {
		if sp, ok := store.(interface{ StopPacker() }); ok {
			sp.StopPacker()
		}
		_ = m.CloseSession()
	}
	return v, blob, m, cleanup
}

func TestTinyInlineWriteReadRoundTrip(t *testing.T) {
	v, blob, m, cleanup := createTinyInlineTestVFS(t)
	defer cleanup()
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	entry, fh, st := v.Create(ctx, meta.RootInode, "tiny", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	payload := []byte("hello tiny inline")
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}

	var slices []meta.Slice
	if st := m.Read(meta.Background(), entry.Inode, 0, &slices); st != 0 && st != syscall.ENOENT {
		t.Fatalf("read chunk list: %s", st)
	}
	if len(slices) != 1 {
		t.Fatalf("want one slice, got %+v", slices)
	}
	if !meta.IsInlineSliceID(slices[0].Id) {
		t.Fatalf("slice id %d is not inline", slices[0].Id)
	}
	inlineStore, ok := m.(meta.InlineSliceStore)
	if !ok {
		t.Fatalf("redis meta does not implement InlineSliceStore")
	}
	var stored []byte
	if st := inlineStore.ReadInlineSlice(meta.Background(), slices[0].Id, &stored); st != 0 {
		t.Fatalf("ReadInlineSlice: %s", st)
	}
	if !bytes.Equal(stored, payload) {
		t.Fatalf("inline payload mismatch: got %q want %q", stored, payload)
	}

	buf := make([]byte, len(payload))
	n, st := v.Read(ctx, entry.Inode, buf, 0, fh)
	if st != 0 {
		t.Fatalf("read: %s", st)
	}
	if n != len(payload) || !bytes.Equal(buf, payload) {
		t.Fatalf("read mismatch: n=%d buf=%q want %q", n, buf, payload)
	}

	objs, _, _, err := blob.List(context.Background(), "", "", "", "", 1000, true)
	if err != nil {
		t.Fatalf("list objects: %s", err)
	}
	if len(objs) != 0 {
		t.Fatalf("tiny inline write should not create object-storage entries, got %+v", objs)
	}
	v.Release(ctx, entry.Inode, fh)
}
