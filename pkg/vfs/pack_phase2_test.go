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

// Phase 2 read-path integration tests for small-file packing (RFC-2).
//
// Complements pack_integration_test.go (Phase 1c write-path tests) with
// read scenarios:
//
//   TestPackerRoundTripRead:
//     Write small slices with packing on, wait for the packer, then read
//     them back via the ChunkStore and assert the bytes returned match
//     what was written. Read path must go through the pack object.
//
//   TestPackerReadFallsBackToLegacy:
//     Slices too large for packing (> PackThreshold) never enter the
//     packer. Reads for those must still work via the legacy per-slice
//     object path -- packing on must not break large-slice reads.
//
//   TestPackerSkipLegacyWrite:
//     With PackSkipLegacyWrite=true, no chunks/... object is produced
//     for packed slices; the pack object alone must be enough for reads.

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
)

// buildPhase2Stack is the same idea as buildIntegrationStack but with
// finer-grained knob control (PackSkipLegacyWrite, PackThreshold).
func buildPhase2Stack(t *testing.T, redisDB int, skipLegacy bool, packThreshold int) (
	chunk.ChunkStore, object.ObjectStorage, meta.Meta, func(),
) {
	t.Helper()

	metaConf := &meta.Config{DirStatFlushPeriod: 100 * time.Millisecond}
	url := "redis://127.0.0.1:6379/" + itoa(redisDB)
	m := meta.NewClient(url, metaConf)
	if m == nil {
		t.Skipf("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed (%s): %s", url, err)
	}
	fmt := &meta.Format{
		Name:           "phase2-" + t.Name(),
		BlockSize:      1024, // KiB
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := m.Init(fmt, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}

	blob, err := object.CreateStorage("mem", "phase2-"+t.Name(), "", "", "")
	if err != nil {
		t.Fatalf("mem storage: %s", err)
	}
	cacheDir := filepath.Join(os.TempDir(), "juicefs-phase2-"+sanitize(t.Name()))
	_ = os.RemoveAll(cacheDir)

	cconf := chunk.Config{
		BlockSize:              1 << 20,
		CacheDir:               cacheDir,
		CacheMode:              0600,
		CacheSize:              10 << 20,
		CacheChecksum:          chunk.CsNone,
		CacheScanInterval:      5 * time.Minute,
		MaxUpload:              4,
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

		PackSmallFiles:      true,
		PackThreshold:       packThreshold,
		PackSize:            1 << 20,
		PackMaxWait:         200 * time.Millisecond,
		PackMaxEntries:      4,
		PackSkipLegacyWrite: skipLegacy,
	}
	cconf.SelfCheck(fmt.UUID)
	if !cconf.PackSmallFiles {
		t.Fatalf("SelfCheck disabled packing")
	}
	store := chunk.NewCachedStore(blob, cconf, nil)
	if s, ok := store.(interface {
		SetPackedSliceRegistry(chunk.PackedSliceRegistry)
	}); ok {
		s.SetPackedSliceRegistry(NewMetaPackAdapter(m))
	}
	cleanup := func() {
		if sp, ok := store.(interface{ StopPacker() }); ok {
			sp.StopPacker()
		}
		_ = m.CloseSession()
		_ = os.RemoveAll(cacheDir)
	}
	return store, blob, m, cleanup
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	s := ""
	for i > 0 {
		s = string(rune('0'+i%10)) + s
		i /= 10
	}
	return s
}

func sanitize(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			out = append(out, r)
		} else {
			out = append(out, '_')
		}
	}
	return string(out)
}

// TestPackerRoundTripRead: write, wait for packer, read back, compare.
func TestPackerRoundTripRead(t *testing.T) {
	store, _, m, cleanup := buildPhase2Stack(t, 3, false /*skipLegacy*/, 256<<10)
	defer cleanup()

	const nSlices = 6
	const sliceLen = 4096

	type slice struct {
		id      uint64
		payload []byte
	}
	slices := make([]slice, nSlices)
	for i := range slices {
		var sid uint64
		if st := m.NewSlice(meta.NewContext(0, 0, []uint32{0}), &sid); st != 0 {
			t.Fatalf("NewSlice: %s", st)
		}
		payload := make([]byte, sliceLen)
		for j := range payload {
			payload[j] = byte((int(sid)*13 + j*7) & 0xff)
		}
		w := store.NewWriter(sid, 0)
		if _, err := w.WriteAt(payload, 0); err != nil {
			t.Fatalf("WriteAt(%d): %s", sid, err)
		}
		if err := w.Finish(sliceLen); err != nil {
			t.Fatalf("Finish(%d): %s", sid, err)
		}
		slices[i] = slice{id: sid, payload: payload}
	}

	// Wait for at least one pack object.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var out meta.PackedSlice
		if st := m.LookupPackedSlice(meta.NewContext(0, 0, []uint32{0}), slices[0].id, &out); st == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// --- IMPORTANT: read via a *fresh* rSlice ---
	// Reading via the same writer's underlying cache would satisfy the
	// request from the local disk cache without touching object storage,
	// which would defeat the whole point of the read-path test.
	// store.NewReader() returns a fresh reader that starts with no
	// slice-level cache state.
	for _, s := range slices {
		r := store.NewReader(s.id, sliceLen)
		got := chunk.NewPage(make([]byte, sliceLen))
		n, err := r.ReadAt(context.Background(), got, 0)
		if err != nil {
			t.Fatalf("ReadAt(%d): n=%d err=%s", s.id, n, err)
		}
		if n != sliceLen {
			t.Fatalf("short read for slice %d: got %d want %d", s.id, n, sliceLen)
		}
		if !bytes.Equal(got.Data, s.payload) {
			t.Fatalf("slice %d: bytes mismatch (first diff at %d)",
				s.id, firstDiffByte(got.Data, s.payload))
		}
	}
}

// TestPackerReadFallsBackToLegacy: slices larger than PackThreshold never
// get packed, so reads must still work via the legacy per-slice objects
// even when packing is enabled overall.
func TestPackerReadFallsBackToLegacy(t *testing.T) {
	// PackThreshold=1024, so a 4KiB write skips the packer entirely.
	store, _, m, cleanup := buildPhase2Stack(t, 4, false, 1024 /*threshold*/)
	defer cleanup()

	var sid uint64
	if st := m.NewSlice(meta.NewContext(0, 0, []uint32{0}), &sid); st != 0 {
		t.Fatalf("NewSlice: %s", st)
	}
	// 4 KiB (larger than 1 KiB threshold) -> legacy only.
	payload := bytes.Repeat([]byte{0xAB}, 4096)
	w := store.NewWriter(sid, 0)
	if _, err := w.WriteAt(payload, 0); err != nil {
		t.Fatalf("WriteAt: %s", err)
	}
	if err := w.Finish(len(payload)); err != nil {
		t.Fatalf("Finish: %s", err)
	}
	time.Sleep(300 * time.Millisecond)

	// Meta must not have a PackedSlice for this id.
	var out meta.PackedSlice
	if st := m.LookupPackedSlice(meta.NewContext(0, 0, []uint32{0}), sid, &out); st == 0 {
		t.Fatalf("slice %d unexpectedly packed: %+v", sid, out)
	}

	// Read should succeed via legacy path.
	r := store.NewReader(sid, len(payload))
	got := chunk.NewPage(make([]byte, len(payload)))
	n, err := r.ReadAt(context.Background(), got, 0)
	if err != nil {
		t.Fatalf("ReadAt: %s", err)
	}
	if n != len(payload) || !bytes.Equal(got.Data, payload) {
		t.Fatalf("mismatch: n=%d", n)
	}
}

// TestPackerSkipLegacyWrite: with PackSkipLegacyWrite=true, packed slices
// only exist as pack objects. Reads must work.
func TestPackerSkipLegacyWrite(t *testing.T) {
	store, blob, m, cleanup := buildPhase2Stack(t, 5, true /*skipLegacy*/, 256<<10)
	defer cleanup()

	const sliceLen = 4096
	var sid uint64
	if st := m.NewSlice(meta.NewContext(0, 0, []uint32{0}), &sid); st != 0 {
		t.Fatalf("NewSlice: %s", st)
	}
	payload := make([]byte, sliceLen)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	w := store.NewWriter(sid, 0)
	if _, err := w.WriteAt(payload, 0); err != nil {
		t.Fatalf("WriteAt: %s", err)
	}
	if err := w.Finish(sliceLen); err != nil {
		t.Fatalf("Finish: %s", err)
	}

	// Wait for packer to commit.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var out meta.PackedSlice
		if st := m.LookupPackedSlice(meta.NewContext(0, 0, []uint32{0}), sid, &out); st == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Verify no legacy per-slice object exists in object storage for this
	// slice. (chunks/.../{sid}_0_4096)
	legacy := 0
	for _, obj := range listBlobs(t, blob, "chunks/") {
		legacy++
		t.Logf("unexpected legacy object present: %s", obj)
	}
	if legacy != 0 {
		t.Fatalf("expected 0 legacy per-slice objects with PackSkipLegacyWrite=true, got %d", legacy)
	}

	// Read must still work.
	r := store.NewReader(sid, sliceLen)
	got := chunk.NewPage(make([]byte, sliceLen))
	n, err := r.ReadAt(context.Background(), got, 0)
	if err != nil {
		t.Fatalf("ReadAt: %s", err)
	}
	if n != sliceLen || !bytes.Equal(got.Data, payload) {
		t.Fatalf("mismatch: n=%d, first diff at %d",
			n, firstDiffByte(got.Data, payload))
	}
}

// ---- helpers ----

func listBlobs(t *testing.T, blob object.ObjectStorage, prefix string) []string {
	t.Helper()
	ctx := context.Background()
	var keys []string
	marker := ""
	for {
		objs, more, next, err := blob.List(ctx, prefix, marker, "", "", 1000, true)
		if err != nil {
			t.Fatalf("List(%q): %s", prefix, err)
		}
		for _, o := range objs {
			if o != nil {
				keys = append(keys, o.Key())
			}
		}
		if !more {
			break
		}
		if next == "" && len(objs) > 0 {
			marker = objs[len(objs)-1].Key()
		} else {
			marker = next
		}
	}
	return keys
}

func firstDiffByte(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return -1
}
