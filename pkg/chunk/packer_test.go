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

// Unit tests for the small-file packer (RFC-2, Phase 1b).
//
// These tests exercise packer.go in isolation: no real cachedStore, no
// real Redis. They use:
//   * a fake PackedSliceRegistry that records every RegisterPack call in
//     memory (fakeRegistry);
//   * a fake packerUploader that captures uploaded payloads keyed by
//     object key (fakeUploader).
//
// The tests verify:
//   * flush-on-size triggers when the next AddSlice would exceed PackSize;
//   * flush-on-count triggers when entry count reaches PackMaxEntries;
//   * flush-on-age triggers via the background timer loop;
//   * FlushAll drains any pending buffer;
//   * every entry recorded in RegisterPack has a valid offset+size that
//     matches the bytes actually written to the uploaded pack object;
//   * concurrent AddSlice from many goroutines does not lose data.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// ---- fakes ----

type fakeRegistry struct {
	mu        sync.Mutex
	nextID    uint64
	registers []registerCall // in call order
	batches   [][]BatchWriteEntry
	committed map[uint64]bool
	batchErr  error // if non-nil, WriteBatch returns it
	forceErr  error // if non-nil, RegisterPack returns it
	sliceErr  error // if non-nil, NewSliceID returns it
	checkErr  error // if non-nil, SliceCommitted returns it

	registerFailures int
	batchFailures    int
	registerAttempts int
	batchAttempts    int
}

type registerCall struct {
	packId   uint64
	packSize uint32
	entries  []PackedSlice
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{nextID: 1000, committed: make(map[uint64]bool)}
}

func (r *fakeRegistry) NewSliceID(ctx context.Context) (uint64, error) {
	if r.sliceErr != nil {
		return 0, r.sliceErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	return r.nextID, nil
}

func (r *fakeRegistry) RegisterPack(ctx context.Context, packId uint64, packSize uint32, entries []PackedSlice) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registerAttempts++
	if r.registerFailures > 0 {
		r.registerFailures--
		return errors.New("transient register failure")
	}
	if r.forceErr != nil {
		return r.forceErr
	}
	// Defensive copy so subsequent mutations by the caller don't confuse us.
	e := make([]PackedSlice, len(entries))
	copy(e, entries)
	r.registers = append(r.registers, registerCall{packId: packId, packSize: packSize, entries: e})
	return nil
}

// LookupPackedSlice returns the placement recorded by a prior RegisterPack.
// This implementation is O(N*M) but the test payload is small.
func (r *fakeRegistry) LookupPackedSlice(ctx context.Context, sliceId uint64) (PackedSlice, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, call := range r.registers {
		for _, e := range call.entries {
			if e.SliceId == sliceId {
				e.PackSize = call.packSize
				return e, nil
			}
		}
	}
	return PackedSlice{}, ErrPackedSliceNotFound
}

// WriteBatch records the batch for later assertion. The test bodies don't
// currently exercise Phase C wiring, but the fake must satisfy the
// interface to compile.
func (r *fakeRegistry) WriteBatch(ctx context.Context, entries []BatchWriteEntry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batchAttempts++
	if r.batchFailures > 0 {
		r.batchFailures--
		return errors.New("transient batch failure")
	}
	if r.batchErr != nil {
		return r.batchErr
	}
	e := make([]BatchWriteEntry, len(entries))
	copy(e, entries)
	r.batches = append(r.batches, e)
	for _, entry := range entries {
		r.committed[entry.SliceId] = true
	}
	return nil
}

func (r *fakeRegistry) SliceCommitted(ctx context.Context, inode uint64, indx uint32, sliceId uint64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.checkErr != nil {
		return false, r.checkErr
	}
	return r.committed[sliceId], nil
}

func (r *fakeRegistry) snapshot() []registerCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]registerCall, len(r.registers))
	copy(out, r.registers)
	return out
}

type fakeUploader struct {
	mu       sync.Mutex
	uploads  map[string][]byte // key -> payload
	forceErr error
	attempts int
}

func newFakeUploader() *fakeUploader {
	return &fakeUploader{uploads: make(map[string][]byte)}
}

func (u *fakeUploader) upload(ctx context.Context, key string, payload []byte, tierID uint8) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.attempts++
	if u.forceErr != nil {
		return u.forceErr
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	u.uploads[key] = cp
	return nil
}

func (u *fakeUploader) get(key string) ([]byte, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	v, ok := u.uploads[key]
	return v, ok
}

func (u *fakeUploader) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.uploads)
}

func (u *fakeUploader) attemptCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.attempts
}

type unsupportedPackingRegistry struct {
	*fakeRegistry
}

func (r *unsupportedPackingRegistry) PackingSupported() error {
	return errors.New("packing is not supported")
}

// stubObjectStorage: the packer wiring uses object.ObjectStorage only to
// check storage != nil in AddSlice; a real mem storage is cheap and lets us
// avoid maintaining a fake that implements every method of the interface.
func newStubStorage(t *testing.T) object.ObjectStorage {
	t.Helper()
	s, err := object.CreateStorage("mem", "", "", "", "")
	if err != nil {
		t.Fatalf("create mem storage: %s", err)
	}
	return s
}

// Helper: build a packerSet with fakes.
func newTestPackerSet(t *testing.T, cfg packerConfig, reg *fakeRegistry, up *fakeUploader) *packerSet {
	t.Helper()
	ps := &packerSet{
		cfg:            cfg,
		registry:       reg,
		uploader:       up,
		storage:        newStubStorage(t),
		packers:        make(map[uint8]*packer),
		flushCh:        make(chan flushRequest, 16),
		stopCh:         make(chan struct{}),
		pendingByInode: make(map[uint64][]*PendingSlice),
	}
	ps.wg.Add(2)
	go ps.flushLoop()
	go ps.timerLoop()
	t.Cleanup(func() { ps.Stop() })
	return ps
}

// newSynchronousTestPackerSet builds a packerSet without background
// goroutines. Its nil flushCh makes dispatchFlush run doFlush inline, which
// is useful for ordering-sensitive tests.
func newSynchronousTestPackerSet(t *testing.T, cfg packerConfig, reg *fakeRegistry, up *fakeUploader) *packerSet {
	t.Helper()
	return &packerSet{
		cfg:            cfg,
		registry:       reg,
		uploader:       up,
		storage:        newStubStorage(t),
		packers:        make(map[uint8]*packer),
		pendingByInode: make(map[uint64][]*PendingSlice),
	}
}

func newWALTestPackerSet(t *testing.T, cfg packerConfig, reg *fakeRegistry, up *fakeUploader) *packerSet {
	t.Helper()
	ps, err := newPackerSet(cfg, reg, up, newStubStorage(t))
	if err != nil {
		t.Fatalf("new packer: %s", err)
	}
	t.Cleanup(func() { ps.Stop() })
	return ps
}

func TestReadOnlyPackerRejectsWritesButKeepsLookup(t *testing.T) {
	reg := newFakeRegistry()
	reg.registers = append(reg.registers, registerCall{
		packId:   2001,
		packSize: 64,
		entries:  []PackedSlice{{SliceId: 1001, Size: 8, PackId: 2001, Offset: 4}},
	})
	ps := newSynchronousTestPackerSet(t, packerConfig{
		PackSize:       4 << 20,
		PackMaxEntries: 64,
		ReadOnly:       true,
	}, reg, newFakeUploader())
	if err := ps.AddSlice(1002, 0, []byte("new data")); !errors.Is(err, ErrPackerDisabled) {
		t.Fatalf("read-only AddSlice error = %v, want %v", err, ErrPackerDisabled)
	}
	packed, ok := ps.LookupPackedSlice(context.Background(), 1001)
	if !ok || packed.PackId != 2001 || packed.Offset != 4 {
		t.Fatalf("read-only lookup = %+v, %v", packed, ok)
	}
}

func stopPackerWithoutFlush(t *testing.T, ps *packerSet) {
	t.Helper()
	close(ps.stopCh)
	ps.wg.Wait()
	if ps.wal != nil {
		if err := ps.wal.Close(); err != nil {
			t.Fatalf("close wal: %s", err)
		}
	}
}

// ---- tests ----

func TestPackerFlushOnSize(t *testing.T) {
	cfg := packerConfig{PackSize: 16, PackMaxEntries: 128, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	// 3 slices of 6 bytes each: after slice 3 (18 total > 16), the packer
	// must flush before appending slice 3, so pack #1 has 2 slices (12B)
	// and pack #2 remains open with just slice 3 (6B). We then FlushAll
	// to close pack #2.
	for i, sid := range []uint64{1, 2, 3} {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 6)
		if err := ps.AddSlice(sid, 0, payload); err != nil {
			t.Fatalf("AddSlice(%d): %s", sid, err)
		}
	}
	ps.FlushAll(context.Background())

	// Wait for background flushes.
	waitFlushes(t, reg, 2, 2*time.Second)

	calls := reg.snapshot()
	if len(calls) != 2 {
		t.Fatalf("expected 2 register calls, got %d: %+v", len(calls), calls)
	}
	if got := len(calls[0].entries); got != 2 {
		t.Fatalf("first pack: %d entries, want 2", got)
	}
	if got := len(calls[1].entries); got != 1 {
		t.Fatalf("second pack: %d entries, want 1", got)
	}
	// Verify offsets in first pack: entry 0 at offset 0, entry 1 at offset 6.
	if calls[0].entries[0].Offset != 0 || calls[0].entries[1].Offset != 6 {
		t.Fatalf("bad offsets in first pack: %+v", calls[0].entries)
	}
	// Verify pack size matches the concatenated payload.
	if calls[0].packSize != 12 || calls[1].packSize != 6 {
		t.Fatalf("bad packSizes: %d, %d", calls[0].packSize, calls[1].packSize)
	}
}

func TestPackerFlushOnCount(t *testing.T) {
	// PackSize huge so size never triggers; PackMaxEntries = 3.
	cfg := packerConfig{PackSize: 1 << 20, PackMaxEntries: 3, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	for i, sid := range []uint64{10, 20, 30, 40, 50} {
		payload := []byte{byte(i)}
		if err := ps.AddSlice(sid, 0, payload); err != nil {
			t.Fatalf("AddSlice(%d): %s", sid, err)
		}
	}
	ps.FlushAll(context.Background())
	waitFlushes(t, reg, 2, 2*time.Second)

	calls := reg.snapshot()
	if len(calls) != 2 {
		t.Fatalf("expected 2 register calls, got %d", len(calls))
	}
	if len(calls[0].entries) != 3 || len(calls[1].entries) != 2 {
		t.Fatalf("entry counts: %d, %d; want 3, 2",
			len(calls[0].entries), len(calls[1].entries))
	}
}

func TestPackerFlushOnAge(t *testing.T) {
	// Short max-wait so the timer loop fires quickly.
	cfg := packerConfig{PackSize: 1 << 20, PackMaxEntries: 128, PackMaxWait: 250 * time.Millisecond}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	// One slice, then wait for the timer to expire it.
	if err := ps.AddSlice(42, 0, []byte("hello")); err != nil {
		t.Fatalf("AddSlice: %s", err)
	}
	// Timer ticks at max-wait/2 = 125ms, so within ~500ms we should see a flush.
	waitFlushes(t, reg, 1, 2*time.Second)

	calls := reg.snapshot()
	if len(calls) != 1 || len(calls[0].entries) != 1 {
		t.Fatalf("expected 1 pack with 1 entry, got %+v", calls)
	}
	if calls[0].entries[0].SliceId != 42 {
		t.Fatalf("wrong sliceId: %d", calls[0].entries[0].SliceId)
	}
}

func TestPackerPayloadIntegrity(t *testing.T) {
	// Verify that the uploaded pack object contains the exact bytes we
	// added, at the offsets recorded in RegisterPack.
	cfg := packerConfig{PackSize: 1024, PackMaxEntries: 128, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	payloads := map[uint64][]byte{
		101: []byte("first-slice-payload"),
		102: []byte("second"),
		103: bytes.Repeat([]byte{'x'}, 128),
	}
	// Iterate in a stable order.
	for _, sid := range []uint64{101, 102, 103} {
		if err := ps.AddSlice(sid, 7, payloads[sid]); err != nil {
			t.Fatalf("AddSlice(%d): %s", sid, err)
		}
	}
	ps.FlushAll(context.Background())
	waitFlushes(t, reg, 1, 2*time.Second)

	calls := reg.snapshot()
	if len(calls) != 1 {
		t.Fatalf("expected 1 pack, got %d", len(calls))
	}
	c := calls[0]
	// Fetch the uploaded pack payload by key.
	key := packObjectKey(c.packId, c.packSize, false /*hashPrefix*/)
	got, ok := up.get(key)
	if !ok {
		t.Fatalf("uploader has no entry for key %s; uploads=%v",
			key, listKeys(up))
	}
	if uint32(len(got)) != c.packSize {
		t.Fatalf("uploaded pack size %d != registered packSize %d", len(got), c.packSize)
	}
	// Verify each entry's bytes.
	for _, e := range c.entries {
		expected, ok := payloads[e.SliceId]
		if !ok {
			t.Fatalf("unexpected slice id %d", e.SliceId)
		}
		slice := got[e.Offset : e.Offset+e.Size]
		if !bytes.Equal(slice, expected) {
			t.Fatalf("slice %d: bytes mismatch\n got: %q\nwant: %q", e.SliceId, slice, expected)
		}
	}
}

func TestPackerAddSliceValidation(t *testing.T) {
	cfg := packerConfig{PackSize: 100, PackMaxEntries: 4, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	// sliceId=0 -> error
	if err := ps.AddSlice(0, 0, []byte("x")); err == nil {
		t.Fatalf("expected error for sliceId=0")
	}
	// empty payload -> error
	if err := ps.AddSlice(1, 0, nil); err == nil {
		t.Fatalf("expected error for empty payload")
	}
	// payload > PackSize -> error
	if err := ps.AddSlice(1, 0, bytes.Repeat([]byte{'a'}, 101)); err == nil {
		t.Fatalf("expected error for oversized payload")
	}
}

func TestPackerDisabled(t *testing.T) {
	// nil registry -> AddSlice must return ErrPackerDisabled.
	cfg := packerConfig{PackSize: 100, PackMaxEntries: 4, PackMaxWait: time.Hour}
	up := newFakeUploader()
	ps := &packerSet{
		cfg:      cfg,
		uploader: up,
		storage:  newStubStorage(t),
		packers:  make(map[uint8]*packer),
		flushCh:  make(chan flushRequest, 4),
		stopCh:   make(chan struct{}),
	}
	ps.wg.Add(2)
	go ps.flushLoop()
	go ps.timerLoop()
	t.Cleanup(func() { close(ps.stopCh); ps.wg.Wait() })

	if err := ps.AddSlice(1, 0, []byte("x")); !errors.Is(err, ErrPackerDisabled) {
		t.Fatalf("got %v, want ErrPackerDisabled", err)
	}
}

func TestPackerRegisterPackFailureDoesNotPanic(t *testing.T) {
	cfg := packerConfig{PackSize: 100, PackMaxEntries: 128, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	reg.forceErr = errors.New("simulated register failure")
	ps := newTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSlice(1, 0, []byte("hello")); err != nil {
		t.Fatalf("AddSlice: %s", err)
	}
	ps.FlushAll(context.Background())
	// Give the flusher a moment to run.
	time.Sleep(200 * time.Millisecond)

	// The pack object should still have been uploaded (we PUT before Register).
	if up.count() != 1 {
		t.Fatalf("expected 1 upload, got %d", up.count())
	}
	// But no successful register call.
	if len(reg.snapshot()) != 0 {
		t.Fatalf("expected 0 successful registers, got %d", len(reg.snapshot()))
	}
}

func TestPackerUploadFailureSkipsRegister(t *testing.T) {
	cfg := packerConfig{PackSize: 100, PackMaxEntries: 128, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	up.forceErr = errors.New("simulated upload failure")
	ps := newTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSlice(1, 0, []byte("hello")); err != nil {
		t.Fatalf("AddSlice: %s", err)
	}
	ps.FlushAll(context.Background())
	time.Sleep(200 * time.Millisecond)

	if up.count() != 0 {
		t.Fatalf("expected 0 uploads (all failed), got %d", up.count())
	}
	if len(reg.snapshot()) != 0 {
		t.Fatalf("expected 0 registers (upload failed first), got %d", len(reg.snapshot()))
	}
}

func TestPackerRetriesRegisterWithoutReupload(t *testing.T) {
	cfg := packerConfig{PackSize: 100, PackMaxEntries: 128, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	reg.registerFailures = 1
	ps := newTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSlice(1, 0, []byte("hello")); err != nil {
		t.Fatalf("AddSlice: %s", err)
	}
	ps.FlushAll(context.Background())
	waitFlushes(t, reg, 1, 2*time.Second)

	reg.mu.Lock()
	attempts := reg.registerAttempts
	reg.mu.Unlock()
	if attempts != 2 {
		t.Fatalf("register attempts = %d, want 2", attempts)
	}
	if got := up.attemptCount(); got != 1 {
		t.Fatalf("upload attempts = %d, want 1", got)
	}
}

func TestPackerRetriesWriteBatchWithoutDuplicateCommit(t *testing.T) {
	cfg := packerConfig{
		PackSize:       100,
		PackMaxEntries: 128,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: true,
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	reg.batchFailures = 1
	ps := newTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSliceWithOwner(11, 0, []byte("hello"), SliceOwner{
		Inode: 20, Indx: 0, MtimeUnix: 1000,
	}); err != nil {
		t.Fatalf("AddSliceWithOwner: %s", err)
	}
	ps.FlushAll(context.Background())
	waitCondition(t, 2*time.Second, func() bool {
		return len(ps.LookupPendingByInode(20, 0)) == 0
	})

	reg.mu.Lock()
	registerAttempts := reg.registerAttempts
	batchAttempts := reg.batchAttempts
	batches := len(reg.batches)
	reg.mu.Unlock()
	if registerAttempts != 1 {
		t.Fatalf("register attempts = %d, want 1", registerAttempts)
	}
	if batchAttempts != 2 {
		t.Fatalf("batch attempts = %d, want 2", batchAttempts)
	}
	if batches != 1 {
		t.Fatalf("successful batches = %d, want 1", batches)
	}
	if got := up.attemptCount(); got != 1 {
		t.Fatalf("upload attempts = %d, want 1", got)
	}
}

func TestPackerConcurrentAddSlice(t *testing.T) {
	// PackSize is tight enough that many flushes happen.
	cfg := packerConfig{PackSize: 4096, PackMaxEntries: 32, PackMaxWait: time.Hour}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	const nWorkers = 8
	const nPerWorker = 200
	var nextId uint64 = 10000
	var wg sync.WaitGroup
	failed := int32(0)
	for w := 0; w < nWorkers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < nPerWorker; i++ {
				sid := atomic.AddUint64(&nextId, 1)
				payload := []byte(fmt.Sprintf("w%d-i%d", w, i))
				if err := ps.AddSlice(sid, 0, payload); err != nil {
					atomic.StoreInt32(&failed, 1)
					t.Errorf("AddSlice: %s", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if failed != 0 {
		t.Fatalf("worker failed")
	}
	ps.FlushAll(context.Background())
	// Allow all in-flight flushes to complete.
	waitCondition(t, 3*time.Second, func() bool {
		calls := reg.snapshot()
		total := 0
		for _, c := range calls {
			total += len(c.entries)
		}
		return total == nWorkers*nPerWorker
	})

	// Sanity check: no slice id was recorded twice.
	seen := make(map[uint64]bool)
	for _, c := range reg.snapshot() {
		for _, e := range c.entries {
			if seen[e.SliceId] {
				t.Fatalf("slice %d registered twice", e.SliceId)
			}
			seen[e.SliceId] = true
			if e.Size == 0 || e.Size > c.packSize {
				t.Fatalf("bad size for slice %d: %d (packSize %d)", e.SliceId, e.Size, c.packSize)
			}
			if uint32(e.Offset)+e.Size > c.packSize {
				t.Fatalf("slice %d overflows pack: off=%d size=%d packSize=%d",
					e.SliceId, e.Offset, e.Size, c.packSize)
			}
		}
	}
	if len(seen) != nWorkers*nPerWorker {
		t.Fatalf("got %d unique slices, want %d", len(seen), nWorkers*nPerWorker)
	}
}

// ---- helpers ----

func waitFlushes(t *testing.T, reg *fakeRegistry, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(reg.snapshot()) >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d flushes; got %d", want, len(reg.snapshot()))
}

func waitCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition")
}

func listKeys(u *fakeUploader) []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	keys := make([]string, 0, len(u.uploads))
	for k := range u.uploads {
		keys = append(keys, k)
	}
	return keys
}

// TestPendingByInode_InsertLookupEvict is a focused unit test for the
// RFC-3 Phase C read-side coordination path.
//
// Contract:
//   - AddSliceWithOwner with a non-zero Inode + DeferMetaWrite=true
//     inserts an entry into pendingByInode.
//   - LookupPendingByInode(inode, indx) returns that entry.
//   - After pack flush + WriteBatch success, the entry is evicted.
//   - Entries for other (inode, indx) tuples are untouched.
func TestPendingByInode_InsertLookupEvict(t *testing.T) {
	// PackMaxWait long enough that we control flushes via FlushAll.
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: true,
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	// Insert 3 slices for inode=100, indx=0.
	for i, sid := range []uint64{1001, 1002, 1003} {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 8)
		owner := SliceOwner{Inode: 100, Indx: 0, Off: uint32(i * 8), MtimeUnix: 1000, MtimeNsec: 0}
		if err := ps.AddSliceWithOwner(sid, 0, payload, owner); err != nil {
			t.Fatalf("AddSliceWithOwner(%d): %s", sid, err)
		}
	}
	// And one for inode=100, indx=1 (different chunk, must not leak).
	if err := ps.AddSliceWithOwner(2001, 0, []byte("XXXX"),
		SliceOwner{Inode: 100, Indx: 1, Off: 0, MtimeUnix: 1000, MtimeNsec: 0}); err != nil {
		t.Fatal(err)
	}
	// And one for inode=200 (must not leak either).
	if err := ps.AddSliceWithOwner(3001, 0, []byte("YYYY"),
		SliceOwner{Inode: 200, Indx: 0, Off: 0, MtimeUnix: 1000, MtimeNsec: 0}); err != nil {
		t.Fatal(err)
	}

	got := ps.LookupPendingByInode(100, 0)
	if len(got) != 3 {
		t.Fatalf("inode=100 indx=0: want 3 pending, got %d", len(got))
	}
	// Ordering: by Off ascending.
	for i, p := range got {
		if p.Off != uint32(i*8) {
			t.Errorf("entry %d: want Off=%d, got %d", i, i*8, p.Off)
		}
		if p.SliceId != uint64(1001+i) {
			t.Errorf("entry %d: want SliceId=%d, got %d", i, 1001+i, p.SliceId)
		}
		if p.Size != 8 {
			t.Errorf("entry %d: want Size=8, got %d", i, p.Size)
		}
		wantPayload := bytes.Repeat([]byte{byte('a' + i)}, 8)
		if !bytes.Equal(p.Payload, wantPayload) {
			t.Errorf("entry %d: payload mismatch", i)
		}
	}

	// Check indx=1 isolation.
	got1 := ps.LookupPendingByInode(100, 1)
	if len(got1) != 1 || got1[0].SliceId != 2001 {
		t.Errorf("inode=100 indx=1: want [2001], got %+v", got1)
	}

	// Check inode=200 isolation.
	got2 := ps.LookupPendingByInode(200, 0)
	if len(got2) != 1 || got2[0].SliceId != 3001 {
		t.Errorf("inode=200 indx=0: want [3001], got %+v", got2)
	}

	// Now trigger pack flush. WriteBatch should be called and entries
	// evicted after success.
	ps.FlushAll(context.Background())
	waitFlushes(t, reg, 1, 2*time.Second)

	// All pending entries should be evicted.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		g100 := ps.LookupPendingByInode(100, 0)
		g100b := ps.LookupPendingByInode(100, 1)
		g200 := ps.LookupPendingByInode(200, 0)
		if len(g100) == 0 && len(g100b) == 0 && len(g200) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("pending entries not evicted after WriteBatch success:\n  inode=100 indx=0: %d\n  inode=100 indx=1: %d\n  inode=200 indx=0: %d",
		len(ps.LookupPendingByInode(100, 0)),
		len(ps.LookupPendingByInode(100, 1)),
		len(ps.LookupPendingByInode(200, 0)))
}

// TestPendingByInode_NoDeferMetaWrite verifies that AddSliceWithOwner
// with DeferMetaWrite=false does NOT populate the pending index. This
// matters because the legacy path relies on vfs's commitThread doing
// m.Write itself — we don't want a stray pending entry keeping a
// payload alive after commit.
func TestPendingByInode_NoDeferMetaWrite(t *testing.T) {
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: false, // explicitly off
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSliceWithOwner(999, 0, []byte("hello"),
		SliceOwner{Inode: 42, Indx: 0, Off: 0, MtimeUnix: 1000, MtimeNsec: 0}); err != nil {
		t.Fatal(err)
	}
	if got := ps.LookupPendingByInode(42, 0); len(got) != 0 {
		t.Errorf("DeferMetaWrite=false: want no pending entries, got %d", len(got))
	}
}

// TestPendingByInode_WriteBatchFailureKeepsEntries verifies that if
// WriteBatch fails, pending entries STAY in the index so readers can
// still see the payload. This protects against "readers zero-fill
// after a partial Redis failure" scenarios.
func TestPendingByInode_WriteBatchFailureKeepsEntries(t *testing.T) {
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: true,
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	reg.batchErr = errors.New("simulated redis timeout")
	ps := newTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSliceWithOwner(555, 0, []byte("data"),
		SliceOwner{Inode: 77, Indx: 0, Off: 0, MtimeUnix: 1000, MtimeNsec: 0}); err != nil {
		t.Fatal(err)
	}
	if got := ps.LookupPendingByInode(77, 0); len(got) != 1 {
		t.Fatalf("pre-flush: want 1 pending, got %d", len(got))
	}

	ps.FlushAll(context.Background())
	waitFlushes(t, reg, 1, 2*time.Second)
	// Give the flushLoop a moment past WriteBatch (which returns error).
	time.Sleep(100 * time.Millisecond)

	// Entry MUST still be there — reader safety net.
	if got := ps.LookupPendingByInode(77, 0); len(got) != 1 {
		t.Errorf("post-flush (batch err): want entry preserved, got %d", len(got))
	}
}

// TestPendingByInode_ImmediateFlushEvictsOwner verifies that an owner-tagged
// slice that itself triggers a flush is inserted into pending before doFlush
// can run and remove it. The old order inserted pending after addSliceInternal
// returned, leaving a stale pending entry behind when dispatchFlush ran inline.
func TestPendingByInode_ImmediateFlushEvictsOwner(t *testing.T) {
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		PackMinPayload: 1,
		DeferMetaWrite: true,
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newSynchronousTestPackerSet(t, cfg, reg, up)

	if err := ps.AddSliceWithOwner(777, 0, []byte("data"),
		SliceOwner{Inode: 88, Indx: 0, Off: 0, MtimeUnix: 1000}); err != nil {
		t.Fatal(err)
	}
	if got := len(reg.snapshot()); got != 1 {
		t.Fatalf("want one synchronous flush, got %d", got)
	}
	if got := ps.LookupPendingByInode(88, 0); len(got) != 0 {
		t.Fatalf("pending entry leaked after successful immediate WriteBatch: %+v", got)
	}
}

func TestPackLocalWALReplayRequeuesUncommitted(t *testing.T) {
	walDir := t.TempDir()
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: true,
		PackLocalWAL:   true,
		PackWALDir:     walDir,
	}

	reg1, up1 := newFakeRegistry(), newFakeUploader()
	ps1, err := newPackerSet(cfg, reg1, up1, newStubStorage(t))
	if err != nil {
		t.Fatalf("new first packer: %s", err)
	}
	payload := []byte("wal-replay-payload")
	owner := SliceOwner{Inode: 100, Indx: 0, Off: 0, MtimeUnix: 1000}
	if err := ps1.AddSliceWithOwner(4242, 0, payload, owner); err != nil {
		t.Fatalf("AddSliceWithOwner: %s", err)
	}
	stopPackerWithoutFlush(t, ps1)

	reg2, up2 := newFakeRegistry(), newFakeUploader()
	ps2 := newWALTestPackerSet(t, cfg, reg2, up2)
	got := ps2.LookupPendingByInode(100, 0)
	if len(got) != 1 {
		t.Fatalf("want one replayed pending slice, got %d", len(got))
	}
	if got[0].SliceId != 4242 || !bytes.Equal(got[0].Payload, payload) {
		t.Fatalf("bad replayed pending slice: %+v", got[0])
	}

	ps2.FlushAll(context.Background())
	waitFlushes(t, reg2, 1, 2*time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(ps2.LookupPendingByInode(100, 0)) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := ps2.LookupPendingByInode(100, 0); len(got) != 0 {
		t.Fatalf("pending slice was not evicted after replay WriteBatch: %+v", got)
	}

	reg3, up3 := newFakeRegistry(), newFakeUploader()
	ps3 := newWALTestPackerSet(t, cfg, reg3, up3)
	if got := ps3.LookupPendingByInode(100, 0); len(got) != 0 {
		t.Fatalf("WAL done tombstone was not durable, got replayed pending: %+v", got)
	}
}

func TestPackLocalWALReplayCompletesRegisteredPack(t *testing.T) {
	walDir := t.TempDir()
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: true,
		PackLocalWAL:   true,
		PackWALDir:     walDir,
	}
	payload := []byte("registered-pack-payload")
	wal, _, err := openPackWAL(walDir)
	if err != nil {
		t.Fatalf("open WAL: %s", err)
	}
	if err := wal.AppendAdd(5252, 0, payload, SliceOwner{Inode: 200, Indx: 0, Off: 8, MtimeUnix: 1000}); err != nil {
		t.Fatalf("append WAL: %s", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close WAL: %s", err)
	}

	reg, up := newFakeRegistry(), newFakeUploader()
	reg.registers = append(reg.registers, registerCall{
		packId:   9001,
		packSize: uint32(len(payload)),
		entries:  []PackedSlice{{SliceId: 5252, Size: uint32(len(payload)), PackId: 9001}},
	})
	ps := newWALTestPackerSet(t, cfg, reg, up)

	if got := up.count(); got != 0 {
		t.Fatalf("registered-pack replay must not upload a duplicate pack, got %d uploads", got)
	}
	if got := ps.LookupPendingByInode(200, 0); len(got) != 0 {
		t.Fatalf("registered-pack replay should not leave pending after WriteBatch success: %+v", got)
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if len(reg.batches) != 1 || len(reg.batches[0]) != 1 || reg.batches[0][0].SliceId != 5252 {
		t.Fatalf("want one recovery WriteBatch for slice 5252, got %+v", reg.batches)
	}
}

func TestPackWALRejectsMalformedCompleteRecord(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, packWALFileName)
	if err := os.WriteFile(path, []byte("{\"op\":\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openPackWAL(dir); err == nil {
		t.Fatal("openPackWAL accepted malformed complete record")
	}
}

func TestPackWALTruncatesIncompleteTail(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := openPackWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	owner := SliceOwner{Inode: 10, MtimeUnix: 1000}
	if err := wal.AppendAdd(11, 0, []byte("payload"), owner); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, packWALFileName)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("{\"op\":\"done\""); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	wal, live, err := openPackWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 || live[0].SliceId != 11 {
		t.Fatalf("live records = %+v, want slice 11", live)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("truncated size = %d, want %d", after.Size(), before.Size())
	}
	if err := wal.AppendDone(11); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	live, err = readPackWALLive(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 0 {
		t.Fatalf("live records after completion = %+v", live)
	}
}

func TestPackWALCheckpointKeepsOnlyLiveRecords(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := openPackWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	owner := SliceOwner{Inode: 10, MtimeUnix: 1000}
	if err := wal.AppendAdd(11, 0, []byte("first"), owner); err != nil {
		t.Fatal(err)
	}
	if err := wal.AppendAdd(12, 0, []byte("second"), owner); err != nil {
		t.Fatal(err)
	}
	if err := wal.AppendDone(11); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(filepath.Join(dir, packWALFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.checkpoint(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(filepath.Join(dir, packWALFileName))
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("checkpoint size = %d, want less than %d", after.Size(), before.Size())
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	live, err := readPackWALLive(filepath.Join(dir, packWALFileName))
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 || live[0].SliceId != 12 || string(live[0].Payload) != "second" {
		t.Fatalf("checkpoint live records = %+v", live)
	}
}

func TestPackWALReplayFailureRejectsStartup(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := openPackWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.AppendAdd(11, 0, []byte("payload"), SliceOwner{Inode: 10, MtimeUnix: 1000}); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	reg := newFakeRegistry()
	reg.checkErr = errors.New("metadata unavailable")
	_, err = newPackerSet(packerConfig{
		PackSize:       100,
		PackMaxEntries: 16,
		PackMaxWait:    time.Hour,
		DeferMetaWrite: true,
		PackLocalWAL:   true,
		PackWALDir:     dir,
	}, reg, newFakeUploader(), newStubStorage(t))
	if err == nil {
		t.Fatal("newPackerSet accepted a WAL it could not replay")
	}
}

func TestPackerSetRequiresWALAndSupportedRegistry(t *testing.T) {
	cfg := packerConfig{
		PackSize:        100,
		PackMaxEntries:  16,
		PackMaxWait:     time.Hour,
		DeferMetaWrite:  true,
		RequireLocalWAL: true,
	}
	if _, err := newPackerSet(cfg, newFakeRegistry(), newFakeUploader(), newStubStorage(t)); err == nil {
		t.Fatal("newPackerSet accepted deferred metadata without a local WAL")
	}

	cfg.RequireLocalWAL = false
	reg := &unsupportedPackingRegistry{fakeRegistry: newFakeRegistry()}
	if _, err := newPackerSet(cfg, reg, newFakeUploader(), newStubStorage(t)); err == nil {
		t.Fatal("newPackerSet accepted an unsupported metadata backend")
	}
}

// TestPackerFlushOnMinPayload exercises the RFC-3 Phase C follow-up
// "flush as soon as buffered payload reaches PackMinPayload" trigger.
//
// Config: PackSize=1MiB, PackMaxWait=1h (won't fire), PackMinPayload=32B.
// Adding 4 slices of 10 bytes each: after slice #4 (buf=40B >= 32B),
// the packer must flush without waiting for size/count/age.
func TestPackerFlushOnMinPayload(t *testing.T) {
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 128,
		PackMaxWait:    time.Hour,
		PackMinPayload: 32,
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	for i, sid := range []uint64{1, 2, 3, 4} {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 10)
		if err := ps.AddSlice(sid, 0, payload); err != nil {
			t.Fatalf("AddSlice(%d): %s", sid, err)
		}
	}
	// We should observe exactly one flushed pack (all 4 slices, 40 B).
	waitFlushes(t, reg, 1, 2*time.Second)
	regs := reg.snapshot()
	if len(regs) != 1 {
		t.Fatalf("want 1 flushed pack, got %d", len(regs))
	}
	if len(regs[0].entries) != 4 {
		t.Errorf("want 4 entries in the flushed pack, got %d", len(regs[0].entries))
	}
	if regs[0].packSize != 40 {
		t.Errorf("want packSize=40, got %d", regs[0].packSize)
	}
}

// TestPackerNoFlushWhenMinPayloadDisabled asserts that PackMinPayload=0
// (the default) preserves the old behaviour: 4 tiny slices sit in the
// buffer until FlushAll drains them, no early flush triggered.
func TestPackerNoFlushWhenMinPayloadDisabled(t *testing.T) {
	cfg := packerConfig{
		PackSize:       1 << 20,
		PackMaxEntries: 128,
		PackMaxWait:    time.Hour,
		PackMinPayload: 0,
	}
	reg, up := newFakeRegistry(), newFakeUploader()
	ps := newTestPackerSet(t, cfg, reg, up)

	for i, sid := range []uint64{10, 11, 12, 13} {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 10)
		if err := ps.AddSlice(sid, 0, payload); err != nil {
			t.Fatalf("AddSlice(%d): %s", sid, err)
		}
	}
	// Nothing should have flushed yet.
	time.Sleep(50 * time.Millisecond)
	if regs := reg.snapshot(); len(regs) != 0 {
		t.Errorf("want no early flush with PackMinPayload=0, got %d packs", len(regs))
	}
	ps.FlushAll(context.Background())
	waitFlushes(t, reg, 1, 2*time.Second)
}
