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
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/prometheus/client_golang/prometheus"
)

func TestSliceWriterMarkDoneWakesAllWaiters(t *testing.T) {
	f := &fileWriter{}
	s := &sliceWriter{
		chunk:  &chunkWriter{file: f},
		notify: utils.NewCond(&f.Mutex),
	}
	ready := make(chan struct{}, 2)
	done := make(chan struct{}, 2)
	wait := func() {
		f.Lock()
		ready <- struct{}{}
		for !s.done {
			s.notify.WaitWithTimeout(time.Second)
		}
		f.Unlock()
		done <- struct{}{}
	}
	go wait()
	go wait()
	<-ready
	<-ready

	s.markDone()
	for range 2 {
		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("markDone did not wake every slice waiter")
		}
	}
}

func createPackDeferTestVFS(t *testing.T, packThreshold int) (*VFS, func()) {
	t.Helper()
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/jfs"
	m := meta.NewClient("memkv://pack-defer-"+uuid.NewString(), metaConf)
	format := &meta.Format{
		Name:           "pack-defer-test",
		UUID:           uuid.NewString(),
		Storage:        "mem",
		BlockSize:      1024,
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("meta init: %s", err)
	}

	blob, err := object.CreateStorage("mem", "pack-defer-test", "", "", "")
	if err != nil {
		t.Fatalf("mem storage: %s", err)
	}
	cacheDir := filepath.Join(t.TempDir(), "cache")
	chunkConf := &chunk.Config{
		BlockSize:              format.BlockSize * 1024,
		CacheDir:               cacheDir,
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
		PackSmallFiles:         true,
		PackThreshold:          packThreshold,
		PackSize:               1 << 20,
		PackMaxWait:            time.Hour,
		PackMaxEntries:         16,
		PackDeferMetaWrite:     true,
	}
	chunkConf.SelfCheck(format.UUID)
	if !chunkConf.PackSmallFiles {
		t.Fatalf("packing disabled by SelfCheck")
	}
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
	if s, ok := store.(interface {
		SetPackedSliceRegistry(chunk.PackedSliceRegistry)
	}); ok {
		s.SetPackedSliceRegistry(NewMetaPackAdapter(m))
	} else {
		t.Fatalf("chunk store does not expose SetPackedSliceRegistry")
	}
	v, err := NewVFS(conf, m, store, registerer, registry)
	if err != nil {
		t.Fatalf("create VFS: %s", err)
	}
	cleanup := func() {
		if sp, ok := store.(interface{ StopPacker() }); ok {
			sp.StopPacker()
		}
	}
	return v, cleanup
}

func TestPackDeferMetaWriteFallsBackWhenSliceNotPacked(t *testing.T) {
	v, cleanup := createPackDeferTestVFS(t, 1024)
	defer cleanup()
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	fe, fh, st := v.Create(ctx, meta.RootInode, "large", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	payload := bytes.Repeat([]byte{0xAB}, 4096)
	if st := v.Write(ctx, fe.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := v.Flush(ctx, fe.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}
	v.Release(ctx, fe.Inode, fh)

	var slices []meta.Slice
	if st := v.Meta.Read(meta.Background(), fe.Inode, 0, &slices); st != 0 && st != syscall.ENOENT {
		t.Fatalf("read chunk list: %s", st)
	}
	if len(slices) == 0 {
		t.Fatalf("PackDeferMetaWrite skipped m.Write for a non-packed slice")
	}
}
