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

package chunk

// Unit tests for the pack-aware read cache (RFC-2, Phase 5, optim #1).
//
// Behaviour under test: when a slice is packed, a Read of that slice
// must
//   (a) return the correct bytes for THIS slice;
//   (b) after the first read, subsequent reads of NEIGHBOR slices in the
//       same pack must be served from the local disk cache without any
//       further ObjectStorage.Get() call;
//   (c) singleflight-dedup concurrent readers of the same pack down to
//       one Get().
//
// We use a real mem object storage but wrap it to count Get() calls, and
// a fake registry (reused from packer_test.go) that already knows how to
// answer LookupPackedSlice.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// getCounterStorage wraps an object.ObjectStorage and counts Get() calls
// per key. Everything else is delegated to the inner storage.
type getCounterStorage struct {
	object.ObjectStorage
	mu     sync.Mutex
	counts map[string]int
}

func newGetCounterStorage(inner object.ObjectStorage) *getCounterStorage {
	return &getCounterStorage{ObjectStorage: inner, counts: make(map[string]int)}
}

func (s *getCounterStorage) Get(ctx context.Context, key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	s.mu.Lock()
	s.counts[key]++
	s.mu.Unlock()
	return s.ObjectStorage.Get(ctx, key, off, limit, getters...)
}

func (s *getCounterStorage) getCount(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[key]
}

// putPackObject writes a synthetic pack object directly to the object
// storage. Layout: entries are laid out end-to-end starting at offset 0
// (matches how packer.doFlush writes; the packer never leaves gaps).
type packedEntry struct {
	sliceID uint64
	payload []byte
}

func putPackObject(t *testing.T, storage object.ObjectStorage, packId uint64, entries []packedEntry, hashPrefix bool) (packKey string, placements []PackedSlice) {
	t.Helper()
	var buf []byte
	placements = make([]PackedSlice, 0, len(entries))
	for _, e := range entries {
		placements = append(placements, PackedSlice{
			SliceId: e.sliceID,
			PackId:  packId,
			Offset:  uint32(len(buf)),
			Size:    uint32(len(e.payload)),
		})
		buf = append(buf, e.payload...)
	}
	packSize := uint32(len(buf))
	// set PackSize on every placement now that we know it
	for i := range placements {
		placements[i].PackSize = packSize
	}
	packKey = packObjectKey(packId, packSize, hashPrefix)
	if err := storage.Put(context.Background(), packKey, bytesReader(buf)); err != nil {
		t.Fatalf("seed pack object: %s", err)
	}
	return packKey, placements
}

func bytesReader(b []byte) io.ReadSeeker {
	return &memBufReader{buf: b}
}

type memBufReader struct {
	buf []byte
	pos int
}

func (r *memBufReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.buf) {
		return 0, io.EOF
	}
	n := copy(p, r.buf[r.pos:])
	r.pos += n
	return n, nil
}
func (r *memBufReader) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.pos = int(off)
	case io.SeekCurrent:
		r.pos += int(off)
	case io.SeekEnd:
		r.pos = len(r.buf) + int(off)
	}
	return int64(r.pos), nil
}

// registryFromPlacements builds a fakeRegistry that answers LookupPackedSlice
// for the given placements.
type staticRegistry struct {
	fakeRegistry
	placements []PackedSlice
	packSize   uint32
	packId     uint64
}

func (r *staticRegistry) LookupPackedSlice(ctx context.Context, sliceId uint64) (PackedSlice, error) {
	for _, p := range r.placements {
		if p.SliceId == sliceId {
			// packSize is filled in by putPackObject already.
			return p, nil
		}
	}
	return PackedSlice{}, ErrPackedSliceNotFound
}

// LookupPackByID implements the optional packByIDer interface used by the
// read-ahead code path.
func (r *staticRegistry) LookupPackByID(ctx context.Context, packId uint64) (uint32, error) {
	for _, p := range r.placements {
		if p.PackId == packId {
			return p.PackSize, nil
		}
	}
	return 0, ErrPackedSliceNotFound
}

// buildStoreForPackedRead creates a cachedStore backed by real disk cache
// and mem object storage, with packerSet installed and pointed at a
// staticRegistry.
func buildStoreForPackedRead(t *testing.T) (
	store *cachedStore,
	counter *getCounterStorage,
	reg *staticRegistry,
) {
	t.Helper()
	mem, err := object.CreateStorage("mem", "", "", "", "")
	if err != nil {
		t.Fatalf("mem storage: %s", err)
	}
	counter = newGetCounterStorage(mem)

	cacheDir := filepath.Join(os.TempDir(), fmt.Sprintf("packread-cache-%d-%d", os.Getpid(), time.Now().UnixNano()))
	// NOTE: order matters here. t.Cleanup runs in LIFO, so we register
	//   1) directory rm    (LAST to run)
	//   2) StopPacker      (registered later below, runs FIRST)
	//   3) drain barrier   (registered right before, runs SECOND)
	// This way any in-flight prefetch goroutine sees StopPacker cancel
	// its context, exits, and only then we RemoveAll the cache dir.
	t.Cleanup(func() {
		// give any stuck prefetch a brief moment to unwind
		time.Sleep(200 * time.Millisecond)
		_ = os.RemoveAll(cacheDir)
	})

	conf := Config{
		BlockSize:         4 << 20, // 4 MiB: pack objects (few hundred bytes) are << BlockSize
		CacheDir:          cacheDir,
		CacheMode:         0600,
		CacheSize:         10 << 20,
		CacheChecksum:     CsNone,
		CacheScanInterval: 300 * time.Second,
		MaxUpload:         1,
		MaxDownload:       10,
		MaxRetries:        3,
		PutTimeout:        time.Second,
		GetTimeout:        2 * time.Second,
		AutoCreate:        true,
		// 128 MiB buffer -> pendingPages = 128*0.2/4 = 6.4 -> 6 slots,
		// enough for the small packs (few hundred bytes each) our tests
		// emit. Without a nonzero pending queue the disk_cache will
		// silently drop cache-write requests when force=false.
		BufferSize: 128 << 20,

		PackSmallFiles: true,
		PackThreshold:  256 * 1024,
		PackSize:       128 * 1024,
		PackMaxWait:    time.Second,
		PackMaxEntries: 32,
	}
	rawStore := NewCachedStore(counter, conf, nil).(*cachedStore)
	// Install packerSet directly with a fake registry. We don't need the
	// packer WRITE path for this test, only the LookupPackedSlice hook.
	reg = &staticRegistry{}
	packer, err := newPackerSet(
		packerConfigFromStoreConfig(&rawStore.conf),
		reg,
		packerUploaderAdapter{store: rawStore},
		rawStore.storage,
	)
	if err != nil {
		t.Fatalf("new packer: %s", err)
	}
	rawStore.packerSet = packer
	t.Cleanup(func() { rawStore.StopPacker() })
	store = rawStore
	return store, counter, reg
}

// newRSliceForRead is a small helper that mints an rSlice usable for
// exercising the read path. length must equal the payload length so
// lookupPack's plausibility check passes.
func newRSliceForRead(store *cachedStore, sliceId uint64, length int) *rSlice {
	return sliceForRead(sliceId, length, store)
}

// readSlice is a wrapper around rSlice.ReadAt that hides page management.
// Returns (bytesRead, dataCopy, err).
func readSlice(r *rSlice, off, length int) (int, []byte, error) {
	page := NewOffPage(length)
	defer page.Release()
	n, err := r.ReadAt(context.Background(), page, off)
	out := make([]byte, n)
	copy(out, page.Data[:n])
	return n, out, err
}

// TestPackedRead_SameSliceServedFromCache: first read of slice A causes
// exactly one GET of the pack object; a second read of the SAME slice A
// (from a fresh rSlice) must be served from cache with zero additional
// GETs.
func TestPackedRead_SameSliceServedFromCache(t *testing.T) {
	store, counter, reg := buildStoreForPackedRead(t)

	payloadA := []byte("aaaaAAAA1111!!!!") // 16 bytes
	packKey, placements := putPackObject(t, store.storage, 1001, []packedEntry{
		{sliceID: 5001, payload: payloadA},
	}, store.conf.HashPrefix)
	reg.placements = placements

	// First read
	r1 := newRSliceForRead(store, 5001, len(payloadA))
	n, buf1, err := readSlice(r1, 0, len(payloadA))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("first ReadAt: %s", err)
	}
	if n != len(payloadA) || string(buf1) != string(payloadA) {
		t.Fatalf("first read: got %q (n=%d), want %q", buf1, n, payloadA)
	}
	if got := counter.getCount(packKey); got != 1 {
		t.Fatalf("first read: expected 1 GET on pack, got %d", got)
	}

	// Second read: fresh rSlice, cache should hit.
	waitForCache(t, store, packKey, time.Second)

	r2 := newRSliceForRead(store, 5001, len(payloadA))
	n, buf2, err := readSlice(r2, 0, len(payloadA))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("second ReadAt: %s", err)
	}
	if n != len(payloadA) || string(buf2) != string(payloadA) {
		t.Fatalf("second read: got %q, want %q", buf2, payloadA)
	}
	if got := counter.getCount(packKey); got != 1 {
		t.Fatalf("second read: expected still 1 GET (cache hit), got %d", got)
	}
}

func TestSkipLegacyStagingWaitsForPackThenRemoves(t *testing.T) {
	store, _, reg := buildStoreForPackedRead(t)
	store.conf.PackSkipLegacyWrite = true
	key := "chunks/0/5/5001_0_7"
	stagingPath, err := store.bcache.stage(key, []byte("payload"), 0)
	if err != nil {
		t.Fatalf("stage: %s", err)
	}
	item := &pendingItem{key: key, fpath: stagingPath, ts: time.Now(), packed: true}
	item.uploading.Store(true)
	store.pendingMutex.Lock()
	store.pendingKeys[key] = item
	store.pendingMutex.Unlock()

	store.uploadStagingFile(key, stagingPath)
	if _, err := os.Stat(stagingPath); err != nil {
		t.Fatalf("unregistered pack stage was removed: %s", err)
	}
	if !store.isPendingValid(key) {
		t.Fatal("unregistered pack stage left the pending queue")
	}
	if _, err := store.storage.Head(context.Background(), key); err == nil {
		t.Fatal("unregistered pack stage was uploaded as a legacy object")
	}

	reg.placements = []PackedSlice{{SliceId: 5001, PackId: 10, PackSize: 7, Size: 7}}
	item.uploading.Store(true)
	store.uploadStagingFile(key, stagingPath)
	if _, err := os.Stat(stagingPath); !os.IsNotExist(err) {
		t.Fatalf("registered pack stage still exists: %v", err)
	}
	if store.isPendingValid(key) {
		t.Fatal("registered pack stage remains pending")
	}
	if _, err := store.storage.Head(context.Background(), key); err == nil {
		t.Fatal("registered pack stage was uploaded as a legacy object")
	}
}

// TestPackedRead_NeighborSliceServedFromCache: read slice A, then read
// slice B which is in the SAME pack. Total GET count of the pack object
// must be exactly 1.
func TestPackedRead_NeighborSliceServedFromCache(t *testing.T) {
	store, counter, reg := buildStoreForPackedRead(t)

	entries := []packedEntry{
		{sliceID: 6001, payload: []byte("hello-world-file-A")},
		{sliceID: 6002, payload: []byte("the-second-file-payload")},
		{sliceID: 6003, payload: []byte("third-buddy-in-same-pack")},
	}
	packKey, placements := putPackObject(t, store.storage, 2001, entries, store.conf.HashPrefix)
	reg.placements = placements

	// Read slice A (triggers pack download+cache).
	rA := newRSliceForRead(store, 6001, len(entries[0].payload))
	_, bufA, err := readSlice(rA, 0, len(entries[0].payload))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read A: %s", err)
	}
	if string(bufA) != string(entries[0].payload) {
		t.Fatalf("A payload mismatch: got %q want %q", bufA, entries[0].payload)
	}
	if got := counter.getCount(packKey); got != 1 {
		t.Fatalf("after A: expected 1 GET, got %d", got)
	}

	waitForCache(t, store, packKey, time.Second)

	// Read slice B (should hit cache; NO new GET).
	rB := newRSliceForRead(store, 6002, len(entries[1].payload))
	_, bufB, err := readSlice(rB, 0, len(entries[1].payload))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read B: %s", err)
	}
	if string(bufB) != string(entries[1].payload) {
		t.Fatalf("B payload mismatch: got %q want %q", bufB, entries[1].payload)
	}
	if got := counter.getCount(packKey); got != 1 {
		t.Fatalf("after B: expected still 1 GET (locality hit), got %d", got)
	}

	// Read slice C likewise.
	rC := newRSliceForRead(store, 6003, len(entries[2].payload))
	_, bufC, err := readSlice(rC, 0, len(entries[2].payload))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read C: %s", err)
	}
	if string(bufC) != string(entries[2].payload) {
		t.Fatalf("C payload mismatch")
	}
	if got := counter.getCount(packKey); got != 1 {
		t.Fatalf("after C: expected still 1 GET, got %d", got)
	}
}

// TestPackedRead_ConcurrentSlicesInSamePackDedup: N goroutines simultaneously
// read distinct slices in the same pack from a cold cache. Only ONE GET of
// the pack object must reach the object storage.
func TestPackedRead_ConcurrentSlicesInSamePackDedup(t *testing.T) {
	store, counter, reg := buildStoreForPackedRead(t)

	var entries []packedEntry
	for i := 0; i < 8; i++ {
		entries = append(entries, packedEntry{
			sliceID: uint64(7000 + i),
			payload: []byte(fmt.Sprintf("payload-for-slice-%d-xxx", 7000+i)),
		})
	}
	packKey, placements := putPackObject(t, store.storage, 3001, entries, store.conf.HashPrefix)
	reg.placements = placements

	var wg sync.WaitGroup
	errs := make(chan error, len(entries))
	for i, e := range entries {
		wg.Add(1)
		go func(i int, e packedEntry) {
			defer wg.Done()
			r := newRSliceForRead(store, e.sliceID, len(e.payload))
			_, buf, err := readSlice(r, 0, len(e.payload))
			if err != nil && !errors.Is(err, io.EOF) {
				errs <- fmt.Errorf("slice %d: %w", e.sliceID, err)
				return
			}
			if string(buf) != string(e.payload) {
				errs <- fmt.Errorf("slice %d: got %q want %q", e.sliceID, buf, e.payload)
				return
			}
		}(i, e)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("%s", err)
	}
	if got := counter.getCount(packKey); got != 1 {
		t.Fatalf("concurrent: expected 1 GET (singleflight dedup), got %d", got)
	}
}

// TestPackedRead_PartialRange: reading a byte range in the middle of a
// slice returns the correct bytes.
func TestPackedRead_PartialRange(t *testing.T) {
	store, _, reg := buildStoreForPackedRead(t)

	pay := make([]byte, 64)
	for i := range pay {
		pay[i] = byte('A' + i%26)
	}
	_, placements := putPackObject(t, store.storage, 4001, []packedEntry{{sliceID: 8001, payload: pay}}, store.conf.HashPrefix)
	reg.placements = placements

	r := newRSliceForRead(store, 8001, len(pay))
	n, buf, err := readSlice(r, 5, 10)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("partial ReadAt: %s", err)
	}
	if n != 10 {
		t.Fatalf("partial read: got n=%d, want 10", n)
	}
	if string(buf) != string(pay[5:15]) {
		t.Fatalf("partial read: got %q, want %q", buf, pay[5:15])
	}
}

// waitForCache polls until bcache.load(key) succeeds or the deadline passes.
// disk_cache writes are asynchronous; without this test can race with the
// pending-file drainer.
func waitForCache(t *testing.T, store *cachedStore, key string, deadline time.Duration) {
	t.Helper()
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		if rc, err := store.bcache.load(key); err == nil {
			_ = rc.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Not fatal: some scenarios (cache disabled, race) still validate
	// via GET count; leave the check to the caller.
}

// TestPackedRead_SequentialTriggersPrefetch: after reading a slice in
// pack P, the next pack (P+1) is asynchronously prefetched. Reading a
// slice in P+1 shortly after must be a cache hit with NO extra S3 GET
// beyond what the prefetch already did.
//
// Verifies:
//   - one read of pack P triggers exactly one GET of P and one GET of P+1
//   - a subsequent read of any slice in P+1 causes 0 additional GETs
func TestPackedRead_SequentialTriggersPrefetch(t *testing.T) {
	store, counter, reg := buildStoreForPackedRead(t)

	// Two packs, adjacent ids.
	entries1 := []packedEntry{{sliceID: 9001, payload: []byte("A-pack-slice-content-one")}}
	packKey1, placements1 := putPackObject(t, store.storage, 5001, entries1, store.conf.HashPrefix)

	entries2 := []packedEntry{{sliceID: 9002, payload: []byte("B-pack-slice-content-two")}}
	packKey2, placements2 := putPackObject(t, store.storage, 5002, entries2, store.conf.HashPrefix)

	reg.placements = append(reg.placements, placements1...)
	reg.placements = append(reg.placements, placements2...)

	// Read pack 1 -> triggers prefetch of pack 2.
	r1 := newRSliceForRead(store, 9001, len(entries1[0].payload))
	_, buf1, err := readSlice(r1, 0, len(entries1[0].payload))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read slice 9001: %s", err)
	}
	if string(buf1) != string(entries1[0].payload) {
		t.Fatalf("slice 9001 payload wrong: %q", buf1)
	}
	if c := counter.getCount(packKey1); c != 1 {
		t.Fatalf("pack1: expected 1 GET, got %d", c)
	}

	// The prefetch is async. Poll for its completion (bcache.load OK).
	waitForCache(t, store, packKey2, 2*time.Second)

	// The prefetch itself must have hit S3 exactly once.
	if c := counter.getCount(packKey2); c != 1 {
		t.Fatalf("pack2: expected exactly 1 GET (from prefetch), got %d", c)
	}

	// Now actually read a slice in pack 2. Must be a cache hit;
	// counter.getCount(packKey2) must stay at 1.
	r2 := newRSliceForRead(store, 9002, len(entries2[0].payload))
	_, buf2, err := readSlice(r2, 0, len(entries2[0].payload))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read slice 9002: %s", err)
	}
	if string(buf2) != string(entries2[0].payload) {
		t.Fatalf("slice 9002 payload wrong: %q", buf2)
	}
	if c := counter.getCount(packKey2); c != 1 {
		t.Fatalf("pack2: after real read expected still 1 GET (prefetch hit), got %d", c)
	}
}

// TestPackedRead_PrefetchSkipsWhenNextPackMissing: reading the LAST
// pack (no P+1 in registry) must not error out or crash. The prefetch
// must simply be a no-op.
func TestPackedRead_PrefetchSkipsWhenNextPackMissing(t *testing.T) {
	store, counter, reg := buildStoreForPackedRead(t)

	entries := []packedEntry{{sliceID: 10001, payload: []byte("only-pack-content")}}
	packKey, placements := putPackObject(t, store.storage, 6001, entries, store.conf.HashPrefix)
	reg.placements = placements

	r := newRSliceForRead(store, 10001, len(entries[0].payload))
	_, _, err := readSlice(r, 0, len(entries[0].payload))
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read: %s", err)
	}
	if c := counter.getCount(packKey); c != 1 {
		t.Fatalf("expected 1 GET, got %d", c)
	}
	// Wait a bit to be sure the (missing) prefetch attempt completed.
	time.Sleep(200 * time.Millisecond)
	// No spurious GET on non-existent next pack:
	missingKey := packObjectKey(6002, 100, store.conf.HashPrefix)
	if c := counter.getCount(missingKey); c != 0 {
		t.Fatalf("expected 0 GET on missing pack, got %d", c)
	}
}

// TestPackedRead_PrefetchDedupConcurrent: 8 goroutines all read slices
// in the same pack P simultaneously. Only ONE prefetch of P+1 must be
// enqueued (the atomic CAS guard), so pack P+1 must have exactly 1 GET
// after all reads settle.
func TestPackedRead_PrefetchDedupConcurrent(t *testing.T) {
	store, counter, reg := buildStoreForPackedRead(t)

	// Fill pack 1 with 8 slices; pack 2 with 1 slice.
	var entries1 []packedEntry
	for i := 0; i < 8; i++ {
		entries1 = append(entries1, packedEntry{
			sliceID: uint64(11000 + i),
			payload: []byte(fmt.Sprintf("payload-%d-xx", 11000+i)),
		})
	}
	packKey1, placements1 := putPackObject(t, store.storage, 7001, entries1, store.conf.HashPrefix)
	entries2 := []packedEntry{{sliceID: 11100, payload: []byte("next-pack-only-slice")}}
	packKey2, placements2 := putPackObject(t, store.storage, 7002, entries2, store.conf.HashPrefix)
	reg.placements = append(reg.placements, placements1...)
	reg.placements = append(reg.placements, placements2...)

	var wg sync.WaitGroup
	for _, e := range entries1 {
		wg.Add(1)
		go func(e packedEntry) {
			defer wg.Done()
			r := newRSliceForRead(store, e.sliceID, len(e.payload))
			_, buf, err := readSlice(r, 0, len(e.payload))
			if err != nil && !errors.Is(err, io.EOF) {
				t.Errorf("slice %d: %s", e.sliceID, err)
			}
			if string(buf) != string(e.payload) {
				t.Errorf("slice %d: bad payload", e.sliceID)
			}
		}(e)
	}
	wg.Wait()

	// Pack1 has exactly 1 GET (singleflight-dedup of read).
	if c := counter.getCount(packKey1); c != 1 {
		t.Fatalf("pack1: expected 1 GET, got %d", c)
	}
	// Wait for the prefetch to complete.
	waitForCache(t, store, packKey2, 2*time.Second)
	// Pack2 has exactly 1 GET (single prefetch, atomic CAS guard).
	if c := counter.getCount(packKey2); c != 1 {
		t.Fatalf("pack2: expected 1 GET (dedup), got %d", c)
	}
}

// silence "declared and not used" for atomic import when tests grow.
var _ = atomic.LoadInt32
