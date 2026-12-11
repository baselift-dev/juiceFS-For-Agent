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

// Phase 4b benchmarks for small-file packing (RFC-2).
//
// These are not go-testing benchmarks (testing.B) because the primary
// metrics of interest are COUNTS (PutObject calls, bytes to storage,
// number of GET calls to satisfy a read set) rather than wall time.
// They are regular tests that report through t.Logf, and produce the
// same numbers reliably regardless of host clock jitter.
//
// The comparison drives one workload three times, exchanging only the
// chunk.Config gates:
//   - baseline    : PackSmallFiles=false                                 (legacy path)
//   - double-write: PackSmallFiles=true,  PackSkipLegacyWrite=false      (Phase 1b)
//   - pack-only   : PackSmallFiles=true,  PackSkipLegacyWrite=true       (Phase 2+3)
//
// The workload is a fixed set of N small writes plus a full read pass
// through a fresh reader (to force cache-miss reads and thus real GETs).
// Deletes + a mini-GC pass then measure how much storage is reclaimed.

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
)

// countingBlob wraps another object.ObjectStorage and counts the number
// of Put/Get/Head/Delete calls and the bytes read/written.
type countingBlob struct {
	object.ObjectStorage
	puts       atomic.Int64
	gets       atomic.Int64
	deletes    atomic.Int64
	heads      atomic.Int64
	putBytes   atomic.Int64
	getBytes   atomic.Int64
}

func (c *countingBlob) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	// Peek the length by teeing into a counter. object.ObjectStorage.Put
	// reads the whole reader, so we route through io.TeeReader with an
	// io.Discard sibling. Actually simpler: read into a buffer, count,
	// then delegate. mem storage is fast enough that this doesn't matter.
	data, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	c.puts.Add(1)
	c.putBytes.Add(int64(len(data)))
	return c.ObjectStorage.Put(ctx, key, byteReader(data), getters...)
}

func (c *countingBlob) Get(ctx context.Context, key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	c.gets.Add(1)
	rc, err := c.ObjectStorage.Get(ctx, key, off, limit, getters...)
	if err != nil {
		return nil, err
	}
	return &countingReadCloser{ReadCloser: rc, bytes: &c.getBytes}, nil
}

func (c *countingBlob) Head(ctx context.Context, key string) (object.Object, error) {
	c.heads.Add(1)
	return c.ObjectStorage.Head(ctx, key)
}

func (c *countingBlob) Delete(ctx context.Context, key string, getters ...object.AttrGetter) error {
	c.deletes.Add(1)
	return c.ObjectStorage.Delete(ctx, key, getters...)
}

func byteReader(b []byte) io.Reader {
	return &byteReaderT{b: b}
}

type byteReaderT struct{ b []byte }

func (b *byteReaderT) Read(p []byte) (int, error) {
	if len(b.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.b)
	b.b = b.b[n:]
	return n, nil
}

type countingReadCloser struct {
	io.ReadCloser
	bytes *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	if n > 0 {
		c.bytes.Add(int64(n))
	}
	return n, err
}

// benchStats captures the numbers a benchmark run reports.
type benchStats struct {
	label       string
	puts        int64
	gets        int64
	putBytes    int64
	getBytes    int64
	storageAfterWrite int64
	storageAfterGc    int64
}

// runBenchScenario drives one write + read + delete + gc cycle on a
// freshly-provisioned stack, and returns the counters. It intentionally
// uses direct chunk.Config manipulation to control the three scenarios.
func runBenchScenario(t *testing.T, label string, redisDB int, packOn bool, skipLegacy bool,
	nSlices, sliceLen int) benchStats {
	t.Helper()

	// -------- stack setup --------
	metaConf := &meta.Config{DirStatFlushPeriod: 100 * time.Millisecond}
	url := fmt.Sprintf("redis://127.0.0.1:6379/%d", redisDB)
	m := meta.NewClient(url, metaConf)
	if m == nil {
		t.Skipf("cannot create redis meta client")
	}
	if err := m.Reset(); err != nil {
		t.Skipf("redis reset failed (%s): %s", url, err)
	}
	fmt2 := &meta.Format{
		Name: "bench-" + label, BlockSize: 1024, DirStats: true,
		PackSmallFiles: packOn, // Format gate follows the scenario.
	}
	if err := m.Init(fmt2, false); err != nil {
		t.Fatalf("meta init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}
	defer m.CloseSession()

	rawBlob, err := object.CreateStorage("mem", "bench-"+label, "", "", "")
	if err != nil {
		t.Fatalf("mem storage: %s", err)
	}
	cnt := &countingBlob{ObjectStorage: rawBlob}

	cacheDir := filepath.Join(os.TempDir(), "juicefs-bench-"+label)
	_ = os.RemoveAll(cacheDir)
	defer os.RemoveAll(cacheDir)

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

		PackSmallFiles:      packOn,
		PackThreshold:       256 << 10,
		PackSize:            1 << 20,
		PackMaxWait:         200 * time.Millisecond,
		PackMaxEntries:      8,
		PackSkipLegacyWrite: skipLegacy,
	}
	cconf.SelfCheck(fmt2.UUID)
	store := chunk.NewCachedStore(cnt, cconf, nil)
	if s, ok := store.(interface {
		SetPackedSliceRegistry(chunk.PackedSliceRegistry)
	}); ok {
		s.SetPackedSliceRegistry(NewMetaPackAdapter(m))
	}
	defer func() {
		if sp, ok := store.(interface{ StopPacker() }); ok {
			sp.StopPacker()
		}
	}()

	// -------- workload: writes --------
	sliceIds := make([]uint64, nSlices)
	for i := 0; i < nSlices; i++ {
		var sid uint64
		if st := m.NewSlice(meta.NewContext(0, 0, []uint32{0}), &sid); st != 0 {
			t.Fatalf("NewSlice: %s", st)
		}
		sliceIds[i] = sid
		w := store.NewWriter(sid, 0)
		payload := make([]byte, sliceLen)
		for j := range payload {
			payload[j] = byte(i*13 + j*7)
		}
		if _, err := w.WriteAt(payload, 0); err != nil {
			t.Fatalf("write: %s", err)
		}
		if err := w.Finish(sliceLen); err != nil {
			t.Fatalf("finish: %s", err)
		}
	}
	// Wait for the packer to have flushed the last batch. Best signal:
	// last slice becomes visible via LookupPackedSlice when packOn=true.
	if packOn {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			var out meta.PackedSlice
			if st := m.LookupPackedSlice(meta.NewContext(0, 0, []uint32{0}),
				sliceIds[nSlices-1], &out); st == 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	// Give the delayed staging scanner a moment to have finished writes.
	time.Sleep(100 * time.Millisecond)

	writePuts := cnt.puts.Load()
	writeBytes := cnt.putBytes.Load()
	storageAfterWrite := currentStorageBytes(t, rawBlob)

	// -------- workload: cache-miss reads --------
	// The writer stack has a warm disk cache from writeback staging, so
	// reads through it would satisfy from the cache and never hit
	// object storage -- exactly what we DON'T want to measure.
	//
	// Build a SECOND chunk store on top of the same countingBlob, with
	// its own empty cache directory, and read through that. This is
	// what a fresh mount on the same volume would look like.
	readCacheDir := filepath.Join(os.TempDir(), "juicefs-bench-r-"+label)
	_ = os.RemoveAll(readCacheDir)
	defer os.RemoveAll(readCacheDir)
	rconf := cconf
	rconf.CacheDir = readCacheDir
	// Read stack also needs the registry (via SetPackedSliceRegistry)
	// so it knows to consult packedSlices on cache miss. Otherwise reads
	// would go through the legacy chunks/... path and never touch pack
	// objects. In pack-only mode that would return 404 -- we want the
	// correct-path measurement.
	readerStore := chunk.NewCachedStore(cnt, rconf, nil)
	if s, ok := readerStore.(interface {
		SetPackedSliceRegistry(chunk.PackedSliceRegistry)
	}); ok {
		s.SetPackedSliceRegistry(NewMetaPackAdapter(m))
	}
	defer func() {
		if sp, ok := readerStore.(interface{ StopPacker() }); ok {
			sp.StopPacker()
		}
	}()

	preGets := cnt.gets.Load()
	preGetBytes := cnt.getBytes.Load()
	for _, sid := range sliceIds {
		r := readerStore.NewReader(sid, sliceLen)
		got := chunk.NewPage(make([]byte, sliceLen))
		if n, err := r.ReadAt(context.Background(), got, 0); err != nil || n != sliceLen {
			t.Fatalf("read %d: n=%d err=%v", sid, n, err)
		}
	}
	readGets := cnt.gets.Load() - preGets
	readBytes := cnt.getBytes.Load() - preGetBytes

	// -------- workload: delete every slice, run GC --------
	for _, sid := range sliceIds {
		// deleteSlice_ is unexported; drive the pack release path
		// explicitly (equivalent to what unlink -> baseMeta.deleteSlice_
		// would do). For packOn=false, this returns ENOENT and is a no-op.
		_, _, _, _ = m.ReleasePackedSlice(meta.NewContext(0, 0, []uint32{0}), sid)
		// Also delete legacy per-slice object if present:
		_ = store.Remove(sid, sliceLen)
	}
	// A single mini-GC pass that mirrors cmd/gc.go scanPackObjects.
	if packOn {
		runMiniPackGc(t, m, rawBlob)
	}
	storageAfterGc := currentStorageBytes(t, rawBlob)

	stats := benchStats{
		label:             label,
		puts:              writePuts,
		gets:              readGets,
		putBytes:          writeBytes,
		getBytes:          readBytes,
		storageAfterWrite: storageAfterWrite,
		storageAfterGc:    storageAfterGc,
	}
	return stats
}

func currentStorageBytes(t *testing.T, blob object.ObjectStorage) int64 {
	t.Helper()
	var total int64
	for _, prefix := range []string{"chunks/", "packs/"} {
		for _, key := range listBlobs(t, blob, prefix) {
			obj, err := blob.Head(context.Background(), key)
			if err != nil {
				t.Fatalf("head %s: %s", key, err)
			}
			total += obj.Size()
		}
	}
	return total
}

// TestPackBenchmarkComparison drives the same 32 x 4KiB workload through
// the three scenarios and prints a table t.Log the CI/dev can read.
// It also enforces expected orderings so a regression breaks the test.
func TestPackBenchmarkComparison(t *testing.T) {
	const N = 32
	const L = 4096 // 4 KiB slices

	// Isolate each scenario onto its own Redis DB to avoid cross-talk.
	baseline := runBenchScenario(t, "baseline", 6, false, false, N, L)
	double := runBenchScenario(t, "double-write", 7, true, false, N, L)
	packOnly := runBenchScenario(t, "pack-only", 8, true, true, N, L)

	rows := []benchStats{baseline, double, packOnly}

	t.Logf("=== Phase 4b benchmark: N=%d writes of %d bytes each ===", N, L)
	t.Logf("%-13s | %6s | %10s | %6s | %10s | %10s | %10s",
		"scenario", "PUTs", "PUT bytes", "GETs", "GET bytes", "obj bytes/W", "obj bytes/GC")
	t.Logf("%s", "----------------------------------------------------------------------------------------------")
	for _, s := range rows {
		t.Logf("%-13s | %6d | %10d | %6d | %10d | %10d | %10d",
			s.label, s.puts, s.putBytes, s.gets, s.getBytes, s.storageAfterWrite, s.storageAfterGc)
	}

	// ---- correctness ordering assertions ----
	//
	// (1) Number of PUTs to object storage:
	//     baseline PUTs 32 chunks + writeback flushes.
	//     double-write PUTs 32 legacy + 4 packs = 36.
	//     pack-only PUTs 4 packs (32/PackMaxEntries=32/8).
	//     So: baseline >= pack-only; double-write >= baseline; pack-only < baseline.
	if packOnly.puts >= baseline.puts {
		t.Errorf("pack-only PUTs (%d) should be strictly less than baseline (%d) "+
			"for a small-file workload", packOnly.puts, baseline.puts)
	}

	// (2) Storage after writes:
	//     pack-only < baseline (pack collapses N small chunks into a few packs
	//     minus per-chunk overhead; N x L payload is same but object count and
	//     object metadata overhead differ). Payload bytes are identical
	//     because we compare byte-for-byte identical payloads; the win is
	//     really in PUT/object COUNT and in GC reclaim, not raw bytes.
	//     Do not assert byte totals: mem storage doesn't add overhead.
	//     Instead assert double >= baseline (double writes are additive).
	if double.storageAfterWrite < baseline.storageAfterWrite {
		t.Errorf("double-write storage (%d) should be >= baseline (%d) "+
			"because pack objects are additive", double.storageAfterWrite,
			baseline.storageAfterWrite)
	}

	// (3) After GC, pack-only must have released all pack objects
	//     (all slices were released). Storage must drop to 0.
	if packOnly.storageAfterGc != 0 {
		t.Errorf("pack-only storage after GC = %d; want 0 (all slices released)",
			packOnly.storageAfterGc)
	}
	// (4) Baseline "gc" is just Remove() called per slice, which for a
	//     freshly-written legacy object deletes it. But nothing here calls
	//     the store's Remove for baseline (deletes were skipped when
	//     packOn=false). Actually we DO call store.Remove in the delete
	//     loop above, so baseline should also reclaim.
	if baseline.storageAfterGc != 0 {
		t.Errorf("baseline storage after Remove pass = %d; want 0",
			baseline.storageAfterGc)
	}
}
