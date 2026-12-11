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

package meta

// Unit tests for small-file packing (RFC-2, Phase 1) on the Redis engine.
//
// Requires a Redis server on 127.0.0.1:6379 (same requirement as
// TestRedisClient in base_test.go). Uses DB 11 to isolate from other tests.

import (
	"bytes"
	"fmt"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
)

// newTestRedisMetaForPacking creates a redisMeta on DB 11 with PackSmallFiles=true.
// It resets the DB before returning so each test starts from a clean state.
func newTestRedisMetaForPacking(t *testing.T) *redisMeta {
	t.Helper()
	// DB 11 chosen to not collide with TestRedisClient (DB 10) or other tests.
	m, err := newRedisMeta("redis", "127.0.0.1:6379/11", testConfig())
	if err != nil {
		t.Skipf("redis not available: %s", err)
	}
	rm, ok := m.(*redisMeta)
	if !ok {
		t.Fatalf("expected *redisMeta, got %T", m)
	}
	// Wipe DB 11 so we start clean.
	if err := rm.rdb.FlushDB(Background()).Err(); err != nil {
		t.Fatalf("flushdb: %s", err)
	}
	// Init the volume with a testing Format that has packing enabled. This
	// mirrors what production code does at mount time.
	format := &Format{
		Name:           "test-packing",
		DirStats:       true,
		PackSmallFiles: true,
	}
	if err := rm.Init(format, false); err != nil {
		t.Fatalf("init: %s", err)
	}
	return rm
}

func TestRedisInlineSliceStoreRoundTrip(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	ctx := Background()
	id := InlineSliceIDBit | 123
	payload := []byte("tiny-inline-payload")
	if st := m.StoreInlineSlice(ctx, id, payload); st != 0 {
		t.Fatalf("StoreInlineSlice: %s", st)
	}
	var got []byte
	if st := m.ReadInlineSlice(ctx, id, &got); st != 0 {
		t.Fatalf("ReadInlineSlice: %s", st)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("inline payload mismatch: got %q want %q", got, payload)
	}
	if st := m.DeleteInlineSlice(ctx, id); st != 0 {
		t.Fatalf("DeleteInlineSlice: %s", st)
	}
	if st := m.ReadInlineSlice(ctx, id, &got); st != syscall.ENOENT {
		t.Fatalf("ReadInlineSlice after delete: want ENOENT, got %s", st)
	}
}

func TestRedisInlineSliceBinaryDumpLoad(t *testing.T) {
	src := newTestRedisMetaForPacking(t)
	ctx := Background()
	ino := mkTestFile(t, src, "tiny-bin")
	id := InlineSliceIDBit | 34567
	payload := []byte("redis binary inline payload")
	if st := src.StoreInlineSlice(ctx, id, payload); st != 0 {
		t.Fatalf("StoreInlineSlice: %s", st)
	}
	if st := src.Write(ctx, ino, 0, 0, Slice{Id: id, Size: uint32(len(payload)), Len: uint32(len(payload))}, time.Now()); st != 0 {
		t.Fatalf("write inline slice: %s", st)
	}

	var dump bytes.Buffer
	if err := src.DumpMetaV2(ctx, &dump, &DumpOption{KeepSecret: true, Threads: 1}); err != nil {
		t.Fatalf("DumpMetaV2: %s", err)
	}

	m, err := newRedisMeta("redis", "127.0.0.1:6379/12", testConfig())
	if err != nil {
		t.Skipf("redis not available: %s", err)
	}
	dst := m.(*redisMeta)
	if err := dst.rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush dst: %s", err)
	}
	t.Cleanup(func() { _ = dst.rdb.FlushDB(ctx).Err() })
	if err := dst.LoadMetaV2(ctx, bytes.NewReader(dump.Bytes()), &LoadOption{Threads: 2}); err != nil {
		t.Fatalf("LoadMetaV2: %s", err)
	}
	if _, err := dst.Load(true); err != nil {
		t.Fatalf("Load setting: %s", err)
	}

	var slices []Slice
	if st := dst.Read(ctx, ino, 0, &slices); st != 0 {
		t.Fatalf("Read: %s", st)
	}
	if len(slices) != 1 || slices[0].Id != id {
		t.Fatalf("restored slices: %+v", slices)
	}
	var got []byte
	if st := dst.ReadInlineSlice(ctx, id, &got); st != 0 {
		t.Fatalf("ReadInlineSlice: %s", st)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %q want %q", got, payload)
	}
}

// ---- Marshaling round-trip ----

func TestPackedSliceMarshalRoundTrip(t *testing.T) {
	cases := []PackedSlice{
		{SliceId: 1, Size: 4096, PackId: 100, Offset: 0},
		{SliceId: 0xdeadbeefcafebabe, Size: 1<<20 - 1, PackId: 0xffffffffffffffff, Offset: 1<<24 - 7},
		{SliceId: 42, Size: 1, PackId: 43, Offset: 0},
	}
	for i, c := range cases {
		buf := marshalPackedSlice(c)
		if got := len(buf); got != PackedSliceBytes {
			t.Fatalf("case %d: len=%d, want %d", i, got, PackedSliceBytes)
		}
		var back PackedSlice
		if !unmarshalPackedSlice(buf, &back) {
			t.Fatalf("case %d: unmarshal failed", i)
		}
		// PackSize is not stored in the packedSlice value; ignore it for
		// this comparison (must be zero after unmarshal).
		if back.PackSize != 0 {
			t.Fatalf("case %d: expected PackSize=0 (not stored), got %d", i, back.PackSize)
		}
		back.PackSize = c.PackSize
		if back != c {
			t.Fatalf("case %d: round-trip mismatch: got %+v, want %+v", i, back, c)
		}
	}
}

func TestPackedSliceUnmarshalRejectsBadLen(t *testing.T) {
	var p PackedSlice
	for _, badLen := range []int{0, 1, 23, 25, 100} {
		buf := make([]byte, badLen)
		if unmarshalPackedSlice(buf, &p) {
			t.Fatalf("expected false for len=%d", badLen)
		}
	}
}

func TestPackRefMarshalRoundTrip(t *testing.T) {
	buf := marshalPackRef(4<<20, 32, 30)
	if len(buf) != packRefBytes {
		t.Fatalf("len=%d, want %d", len(buf), packRefBytes)
	}
	var packSize, total, live uint32
	if !unmarshalPackRef(buf, &packSize, &total, &live) {
		t.Fatalf("unmarshal failed")
	}
	if packSize != 4<<20 || total != 32 || live != 30 {
		t.Fatalf("got %d %d %d", packSize, total, live)
	}
}

// ---- Live-Redis integration tests ----

// TestRedisRegisterAndLookupPack covers the happy path and a few error paths.
func TestRedisRegisterAndLookupPack(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	ctx := Background()

	packId := uint64(1000)
	packSize := uint32(4 * 1024 * 1024)
	entries := []PackedSlice{
		{SliceId: 1, Size: 4096, PackId: packId, Offset: 0},
		{SliceId: 2, Size: 4096, PackId: packId, Offset: 4096},
		{SliceId: 3, Size: 8192, PackId: packId, Offset: 8192},
	}
	if st := m.RegisterPack(ctx, packId, packSize, entries); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}

	// Look up each entry.
	for _, want := range entries {
		var got PackedSlice
		if st := m.LookupPackedSlice(ctx, want.SliceId, &got); st != 0 {
			t.Fatalf("LookupPackedSlice(%d): %s", want.SliceId, st)
		}
		want.PackSize = packSize
		if got != want {
			t.Fatalf("mismatch for slice %d: got %+v, want %+v", want.SliceId, got, want)
		}
	}

	// Look up a non-existent slice.
	var absent PackedSlice
	if st := m.LookupPackedSlice(ctx, 9999, &absent); st != syscall.ENOENT {
		t.Fatalf("LookupPackedSlice(absent): got %v, want ENOENT", st)
	}

	// Duplicate pack id should be rejected.
	if st := m.RegisterPack(ctx, packId, packSize, entries); st != syscall.EEXIST {
		t.Fatalf("duplicate RegisterPack: got %v, want EEXIST", st)
	}
}

// TestRedisRegisterPackValidatesInput drives every validation path.
func TestRedisRegisterPackValidatesInput(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Empty entries -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 4<<20, nil); st != syscall.EINVAL {
		t.Fatalf("empty entries: got %v, want EINVAL", st)
	}
	// packSize=0 -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 0, []PackedSlice{{SliceId: 1, Size: 4096, PackId: 1}}); st != syscall.EINVAL {
		t.Fatalf("packSize=0: got %v, want EINVAL", st)
	}
	// SliceId=0 -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 4<<20, []PackedSlice{{SliceId: 0, Size: 4096, PackId: 1}}); st != syscall.EINVAL {
		t.Fatalf("sliceId=0: got %v, want EINVAL", st)
	}
	// Size=0 -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 4<<20, []PackedSlice{{SliceId: 1, Size: 0, PackId: 1}}); st != syscall.EINVAL {
		t.Fatalf("size=0: got %v, want EINVAL", st)
	}
	// Mismatched PackId -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 4<<20, []PackedSlice{{SliceId: 1, Size: 4096, PackId: 99}}); st != syscall.EINVAL {
		t.Fatalf("wrong PackId: got %v, want EINVAL", st)
	}
	// Offset+Size overflow -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 4096, []PackedSlice{{SliceId: 1, Size: 4096, PackId: 1, Offset: 1}}); st != syscall.EINVAL {
		t.Fatalf("overflow: got %v, want EINVAL", st)
	}
	// Duplicate SliceId inside entries -> EINVAL.
	if st := m.RegisterPack(ctx, 1, 4<<20, []PackedSlice{
		{SliceId: 5, Size: 4096, PackId: 1},
		{SliceId: 5, Size: 4096, PackId: 1, Offset: 4096},
	}); st != syscall.EINVAL {
		t.Fatalf("dup sliceId: got %v, want EINVAL", st)
	}
}

// TestRedisRegisterPackDisabledFormat verifies that when PackSmallFiles=false
// the API refuses to run even if callers manage to call it.
func TestRedisRegisterPackDisabledFormat(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	// Flip the flag off after Init.
	f := *m.getFormat()
	f.PackSmallFiles = false
	m.fmt = &f

	st := m.RegisterPack(Background(), 1, 4<<20,
		[]PackedSlice{{SliceId: 1, Size: 4096, PackId: 1}})
	if st != syscall.ENOTSUP {
		t.Fatalf("got %v, want ENOTSUP", st)
	}
}

// TestRedisReleasePackedSliceRefcount drives the release path all the way to
// pack-object destruction (remainingLive==0).
func TestRedisReleasePackedSliceRefcount(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	ctx := Background()

	packId := uint64(2000)
	packSize := uint32(64 * 1024)
	entries := []PackedSlice{
		{SliceId: 10, Size: 4096, PackId: packId, Offset: 0},
		{SliceId: 11, Size: 4096, PackId: packId, Offset: 4096},
		{SliceId: 12, Size: 4096, PackId: packId, Offset: 8192},
	}
	if st := m.RegisterPack(ctx, packId, packSize, entries); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}

	// Release two slices; pack should still be alive.
	for i, sliceId := range []uint64{10, 11} {
		got, remaining, size, st := m.ReleasePackedSlice(ctx, sliceId)
		if st != 0 {
			t.Fatalf("Release(%d): %s", sliceId, st)
		}
		if got != packId {
			t.Fatalf("Release(%d): packId=%d, want %d", sliceId, got, packId)
		}
		wantRemain := int64(2 - i)
		if remaining != wantRemain {
			t.Fatalf("Release(%d): remaining=%d, want %d", sliceId, remaining, wantRemain)
		}
		if size != packSize {
			t.Fatalf("Release(%d): packSize=%d, want %d", sliceId, size, packSize)
		}
	}

	// After the last release, remaining must be 0 and the pack ref record
	// must be gone.
	got, remaining, size, st := m.ReleasePackedSlice(ctx, 12)
	if st != 0 {
		t.Fatalf("Release(12): %s", st)
	}
	if got != packId || remaining != 0 || size != packSize {
		t.Fatalf("last release: got packId=%d remaining=%d size=%d", got, remaining, size)
	}

	// Verify packRefs has no field for this pack anymore.
	exists, err := m.rdb.HExists(ctx, m.packRefsKey(), packRefField(packId)).Result()
	if err != nil {
		t.Fatalf("HExists: %s", err)
	}
	if exists {
		t.Fatalf("packRefs still has an entry for packId=%d after last release", packId)
	}

	// Verify packedSlices has no fields for any of the released slice ids.
	for _, sid := range []uint64{10, 11, 12} {
		e, err := m.rdb.HExists(ctx, m.packedSlicesKey(), packedSliceField(sid)).Result()
		if err != nil {
			t.Fatalf("HExists slice %d: %s", sid, err)
		}
		if e {
			t.Fatalf("packedSlices still has slice %d after release", sid)
		}
	}

	// Look up after release -> ENOENT.
	var out PackedSlice
	if st := m.LookupPackedSlice(ctx, 10, &out); st != syscall.ENOENT {
		t.Fatalf("Lookup after release: got %v, want ENOENT", st)
	}
}

// TestRedisReleasePackedSliceNotFound covers the ENOENT path.
func TestRedisReleasePackedSliceNotFound(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	_, _, _, st := m.ReleasePackedSlice(Background(), 99999)
	if st != syscall.ENOENT {
		t.Fatalf("got %v, want ENOENT", st)
	}
}

// TestRedisReleasePackedSliceConcurrent stresses the WATCH/MULTI txn: many
// goroutines release different slices from the same pack. The final state
// must have exactly one release returning remaining==0 and the pack ref
// record must be deleted.
func TestRedisReleasePackedSliceConcurrent(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	ctx := Background()

	const packId = uint64(3000)
	const nSlices = 32
	packSize := uint32(nSlices * 4096)
	entries := make([]PackedSlice, nSlices)
	for i := range entries {
		entries[i] = PackedSlice{
			SliceId: 100 + uint64(i),
			Size:    4096,
			PackId:  packId,
			Offset:  uint32(i * 4096),
		}
	}
	if st := m.RegisterPack(ctx, packId, packSize, entries); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}

	// Release concurrently.
	var wg sync.WaitGroup
	zeroSeen := make(chan uint64, 1)
	var mu sync.Mutex
	errs := []string{}
	for i := 0; i < nSlices; i++ {
		sid := 100 + uint64(i)
		wg.Add(1)
		go func(sid uint64) {
			defer wg.Done()
			_, remaining, _, st := m.ReleasePackedSlice(ctx, sid)
			if st != 0 {
				mu.Lock()
				errs = append(errs, "release "+strconv.FormatUint(sid, 10)+": "+st.Error())
				mu.Unlock()
				return
			}
			if remaining == 0 {
				// There must be exactly one goroutine that observes 0.
				select {
				case zeroSeen <- sid:
				default:
					mu.Lock()
					errs = append(errs, "multiple releases observed remaining==0")
					mu.Unlock()
				}
			}
		}(sid)
	}
	wg.Wait()
	close(zeroSeen)

	if len(errs) > 0 {
		t.Fatalf("concurrent errors: %v", errs)
	}
	// Exactly one goroutine should have observed remaining==0.
	n := 0
	for range zeroSeen {
		n++
	}
	if n != 1 {
		t.Fatalf("expected exactly 1 remaining==0 observation, got %d", n)
	}

	// Final state: packRefs and packedSlices for this pack are clean.
	exists, err := m.rdb.HExists(ctx, m.packRefsKey(), packRefField(packId)).Result()
	if err != nil {
		t.Fatalf("HExists packRefs: %s", err)
	}
	if exists {
		t.Fatalf("packRefs still has entry for packId=%d", packId)
	}
	n2, err := m.rdb.HLen(ctx, m.packedSlicesKey()).Result()
	if err != nil {
		t.Fatalf("HLen: %s", err)
	}
	if n2 != 0 {
		t.Fatalf("packedSlices has %d leftover entries", n2)
	}
}

// TestPackedSliceIndependentFromLegacySlice verifies that enabling packing
// does NOT touch the existing sliceRefs HashSet (which is the legacy per-slice
// refcount table). This is a critical isolation invariant: legacy readers on
// the same volume must not be perturbed.
func TestPackedSliceIndependentFromLegacySlice(t *testing.T) {
	m := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Seed a legacy slice ref entry directly (mimicking what NewSlice+doWrite
	// would eventually do).
	if err := m.rdb.HSet(ctx, m.sliceRefs(), m.sliceKey(500, 4096), "1").Err(); err != nil {
		t.Fatalf("seed sliceRefs: %s", err)
	}

	// Now run a full pack lifecycle on unrelated ids.
	if st := m.RegisterPack(ctx, 700, 8192,
		[]PackedSlice{{SliceId: 501, Size: 4096, PackId: 700}}); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}
	if _, _, _, st := m.ReleasePackedSlice(ctx, 501); st != 0 {
		t.Fatalf("Release: %s", st)
	}

	// The legacy sliceRef must still be there and untouched.
	v, err := m.rdb.HGet(ctx, m.sliceRefs(), m.sliceKey(500, 4096)).Result()
	if err != nil {
		t.Fatalf("legacy sliceRef gone: %s", err)
	}
	if v != "1" {
		t.Fatalf("legacy sliceRef changed: got %q, want %q", v, "1")
	}
}

// ---- Phase 3: ScanPacks + DeletePack ----

// TestRedisScanPacks verifies that ScanPacks visits every registered pack
// exactly once and reports the correct (packSize, totalSlices, liveSlices)
// tuple.
func TestRedisScanPacks(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Register three packs with distinct id+size+slice-count triples.
	// Pack A: 3 slices
	// Pack B: 5 slices
	// Pack C: 1 slice
	packSpecs := []struct {
		packId   uint64
		packSize uint32
		sliceIds []uint64
	}{
		{packId: 1001, packSize: 4096, sliceIds: []uint64{1, 2, 3}},
		{packId: 1002, packSize: 8192, sliceIds: []uint64{4, 5, 6, 7, 8}},
		{packId: 1003, packSize: 1024, sliceIds: []uint64{9}},
	}
	for _, spec := range packSpecs {
		entries := make([]PackedSlice, len(spec.sliceIds))
		for i, sid := range spec.sliceIds {
			entries[i] = PackedSlice{
				SliceId: sid,
				Size:    uint32(spec.packSize / uint32(len(spec.sliceIds))),
				PackId:  spec.packId,
				Offset:  uint32(i) * (spec.packSize / uint32(len(spec.sliceIds))),
			}
		}
		if st := rm.RegisterPack(ctx, spec.packId, spec.packSize, entries); st != 0 {
			t.Fatalf("RegisterPack(%d): %s", spec.packId, st)
		}
	}

	// Now release one slice from pack 1002 so its live count drops.
	if _, remaining, _, st := rm.ReleasePackedSlice(ctx, 4); st != 0 {
		t.Fatalf("Release slice 4: %s", st)
	} else if remaining != 4 {
		t.Fatalf("expected 4 remaining, got %d", remaining)
	}

	// ScanPacks should now visit all three packs with the expected counts.
	type observed struct {
		packSize    uint32
		totalSlices uint32
		liveSlices  uint32
	}
	seen := map[uint64]observed{}
	st := rm.ScanPacks(ctx, func(packId uint64, packSize, total, live uint32) bool {
		if _, dup := seen[packId]; dup {
			t.Errorf("ScanPacks visited pack %d twice", packId)
		}
		seen[packId] = observed{packSize, total, live}
		return true
	})
	if st != 0 {
		t.Fatalf("ScanPacks: %s", st)
	}

	if len(seen) != 3 {
		t.Fatalf("expected 3 packs, saw %d: %+v", len(seen), seen)
	}
	if got := seen[1001]; got != (observed{4096, 3, 3}) {
		t.Fatalf("pack 1001: got %+v, want {4096, 3, 3}", got)
	}
	if got := seen[1002]; got != (observed{8192, 5, 4}) {
		t.Fatalf("pack 1002: got %+v, want {8192, 5, 4}", got)
	}
	if got := seen[1003]; got != (observed{1024, 1, 1}) {
		t.Fatalf("pack 1003: got %+v, want {1024, 1, 1}", got)
	}
}

// TestRedisScanPacksEmpty exercises the ScanPacks path when no packs have
// been registered. walker must not be called; syscall must be 0.
func TestRedisScanPacksEmpty(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	called := 0
	st := rm.ScanPacks(Background(), func(uint64, uint32, uint32, uint32) bool {
		called++
		return true
	})
	if st != 0 {
		t.Fatalf("ScanPacks empty: %s", st)
	}
	if called != 0 {
		t.Fatalf("walker called %d times on empty registry", called)
	}
}

// TestRedisScanPacksEarlyStop verifies walker returning false halts iteration
// and ScanPacks reports EINTR.
func TestRedisScanPacksEarlyStop(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Register two packs so iteration has something to stop early.
	for i, packId := range []uint64{2001, 2002} {
		entries := []PackedSlice{
			{SliceId: uint64(100 + i), Size: 512, PackId: packId, Offset: 0},
		}
		if st := rm.RegisterPack(ctx, packId, 512, entries); st != 0 {
			t.Fatalf("RegisterPack(%d): %s", packId, st)
		}
	}

	visited := 0
	st := rm.ScanPacks(ctx, func(uint64, uint32, uint32, uint32) bool {
		visited++
		return false // stop immediately after first visit
	})
	if st != syscall.EINTR {
		t.Fatalf("expected EINTR on early stop, got %s", st)
	}
	if visited != 1 {
		t.Fatalf("expected walker called once, got %d", visited)
	}
}

func TestRedisScanPacksRejectsCorruption(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()
	tests := []struct {
		name  string
		field string
		value []byte
	}{
		{name: "field", field: "not-a-pack-id", value: []byte("bad")},
		{name: "value", field: "42", value: []byte("bad")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := rm.rdb.Del(ctx, rm.packRefsKey()).Err(); err != nil {
				t.Fatal(err)
			}
			if err := rm.rdb.HSet(ctx, rm.packRefsKey(), test.field, test.value).Err(); err != nil {
				t.Fatal(err)
			}
			if st := rm.ScanPacks(ctx, func(uint64, uint32, uint32, uint32) bool { return true }); st != syscall.EIO {
				t.Fatalf("corrupt ScanPacks: got %s, want EIO", st)
			}
		})
	}
}

func TestRedisScanPackedSlices(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()
	entries := []PackedSlice{
		{SliceId: 21, Size: 128, PackId: 31, Offset: 0},
		{SliceId: 22, Size: 256, PackId: 31, Offset: 128},
	}
	if st := rm.RegisterPack(ctx, 31, 384, entries); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}
	got := make(map[uint64]PackedSlice)
	if st := rm.ScanPackedSlices(ctx, func(slice PackedSlice) bool {
		got[slice.SliceId] = slice
		return true
	}); st != 0 {
		t.Fatalf("ScanPackedSlices: %s", st)
	}
	if len(got) != len(entries) {
		t.Fatalf("ScanPackedSlices returned %d entries, want %d", len(got), len(entries))
	}
	for _, want := range entries {
		if actual := got[want.SliceId]; actual.SliceId != want.SliceId || actual.Size != want.Size ||
			actual.PackId != want.PackId || actual.Offset != want.Offset || actual.PackSize != 0 {
			t.Fatalf("placement %d = %+v, want %+v with PackSize=0", want.SliceId, actual, want)
		}
	}
	if st := rm.ScanPackedSlices(ctx, func(PackedSlice) bool { return false }); st != syscall.EINTR {
		t.Fatalf("early ScanPackedSlices stop: got %s, want EINTR", st)
	}
}

func TestRedisScanPackedSlicesRejectsCorruption(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()
	if err := rm.rdb.HSet(ctx, rm.packedSlicesKey(), "41", []byte("bad")).Err(); err != nil {
		t.Fatal(err)
	}
	if st := rm.ScanPackedSlices(ctx, func(PackedSlice) bool { return true }); st != syscall.EIO {
		t.Fatalf("corrupt ScanPackedSlices: got %s, want EIO", st)
	}
}

func TestRedisScanPackOwnersRejectsCorruption(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()
	tests := []struct {
		name  string
		field string
		value []byte
	}{
		{name: "field", field: "not-a-slice-id", value: []byte("bad")},
		{name: "value", field: "42", value: []byte("bad")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := rm.rdb.Del(ctx, rm.packedSliceOwnersKey()).Err(); err != nil {
				t.Fatal(err)
			}
			if err := rm.rdb.HSet(ctx, rm.packedSliceOwnersKey(), test.field, test.value).Err(); err != nil {
				t.Fatal(err)
			}
			if st := rm.ScanPackOwners(ctx, func(PackedSliceOwner) bool { return true }); st != syscall.EIO {
				t.Fatalf("corrupt ScanPackOwners: got %s, want EIO", st)
			}
		})
	}
}

// TestRedisDeletePackIdempotent verifies DeletePack(nonexistent) returns 0
// and successive DeletePack on the same id also succeed.
func TestRedisDeletePackIdempotent(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Never-registered id -> 0 (no-op).
	if st := rm.DeletePack(ctx, 9999); st != 0 {
		t.Fatalf("DeletePack(nonexistent): got %s, want 0", st)
	}
	// packId=0 must be rejected as invalid input.
	if st := rm.DeletePack(ctx, 0); st != syscall.EINVAL {
		t.Fatalf("DeletePack(0): got %s, want EINVAL", st)
	}
}

// TestRedisDeletePackRefusesLive verifies that DeletePack refuses to nuke
// a pack that still has live slices, protecting against accidental data
// loss during manual repair.
func TestRedisDeletePackRefusesLive(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()

	entries := []PackedSlice{
		{SliceId: 555, Size: 100, PackId: 3001, Offset: 0},
		{SliceId: 556, Size: 100, PackId: 3001, Offset: 100},
	}
	if st := rm.RegisterPack(ctx, 3001, 200, entries); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}
	// Try to delete while live=2 -> EBUSY.
	if st := rm.DeletePack(ctx, 3001); st != syscall.EBUSY {
		t.Fatalf("DeletePack(live pack): got %s, want EBUSY", st)
	}
	// Release both to drop live to 0.
	for _, sid := range []uint64{555, 556} {
		if _, _, _, st := rm.ReleasePackedSlice(ctx, sid); st != 0 {
			t.Fatalf("Release(%d): %s", sid, st)
		}
	}
	// After the last release, packRefs was already deleted (Phase 1a
	// contract): DeletePack should now find nothing and return 0.
	if st := rm.DeletePack(ctx, 3001); st != 0 {
		t.Fatalf("DeletePack after full release: got %s, want 0", st)
	}
}

// TestBaseMetaDeleteSliceReleasesPack verifies the deleteSlice_ hook: when
// a slice is packed, deleteSlice_ must call ReleasePackedSlice under the
// hood, decrementing the pack's live count.
func TestBaseMetaDeleteSliceReleasesPack(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Register a pack with 2 slices.
	entries := []PackedSlice{
		{SliceId: 701, Size: 100, PackId: 4001, Offset: 0},
		{SliceId: 702, Size: 100, PackId: 4001, Offset: 100},
	}
	if st := rm.RegisterPack(ctx, 4001, 200, entries); st != 0 {
		t.Fatalf("RegisterPack: %s", st)
	}

	// Simulate a file being unlinked: the base meta layer will call
	// deleteSlice_ under the hood. We call the method directly to
	// exercise just the packed-slice branch without wiring a whole VFS.
	//
	// deleteSlice_ takes (id, size); size is the LEGACY size which for a
	// packed slice is the slice payload size (100).
	//
	// NOTE: deleteSlice_ also tries to send a DeleteSlice message and
	// delete the legacy sliceRefs entry, both of which are no-ops here
	// because we never wired newMsg and never registered a legacy
	// sliceRef for id=701. The base method logs but does not fail.
	rm.deleteSlice_(701, 100)

	// Verify LiveSlices dropped from 2 -> 1.
	saw := map[uint64]uint32{}
	if st := rm.ScanPacks(ctx, func(packId uint64, _, _, live uint32) bool {
		saw[packId] = live
		return true
	}); st != 0 {
		t.Fatalf("ScanPacks: %s", st)
	}
	if got := saw[4001]; got != 1 {
		t.Fatalf("after deleteSlice_ of one packed slice: live=%d, want 1", got)
	}

	// And packedSlices[701] must be gone (release removes it).
	var out PackedSlice
	if st := rm.LookupPackedSlice(ctx, 701, &out); st != syscall.ENOENT {
		t.Fatalf("expected ENOENT for released slice 701, got %s (out=%+v)", st, out)
	}
	// Slice 702 remains packed.
	if st := rm.LookupPackedSlice(ctx, 702, &out); st != 0 {
		t.Fatalf("slice 702 should still be packed, got %s", st)
	}
}

// TestPlanPackCompaction: planner returns packs below fill threshold.
func TestPlanPackCompaction(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := Background()

	// Register three packs with different fill ratios after releases:
	//   A: 4 total -> release 3 -> 1 live (0.25)
	//   B: 4 total -> release 2 -> 2 live (0.50)
	//   C: 4 total -> release 0 -> 4 live (1.00)
	setups := []struct {
		packId    uint64
		total     int
		toRelease int
	}{
		{5001, 4, 3},
		{5002, 4, 2},
		{5003, 4, 0},
	}
	nextSid := uint64(6000)
	for _, s := range setups {
		entries := make([]PackedSlice, s.total)
		for i := 0; i < s.total; i++ {
			nextSid++
			entries[i] = PackedSlice{SliceId: nextSid, Size: 256, PackId: s.packId, Offset: uint32(i) * 256}
		}
		if st := rm.RegisterPack(ctx, s.packId, uint32(s.total*256), entries); st != 0 {
			t.Fatalf("RegisterPack: %s", st)
		}
		for i := 0; i < s.toRelease; i++ {
			if _, _, _, st := rm.ReleasePackedSlice(ctx, entries[i].SliceId); st != 0 {
				t.Fatalf("Release: %s", st)
			}
		}
	}

	// threshold=0.4 -> only A (0.25) qualifies
	got, err := PlanPackCompaction(rm, 0.4, 0)
	if err != nil {
		t.Fatalf("PlanPackCompaction: %s", err)
	}
	if len(got) != 1 {
		t.Fatalf("threshold=0.4: got %d, want 1: %+v", len(got), got)
	}
	if got[0].PackId != 5001 || got[0].LiveSlices != 1 || got[0].TotalSlices != 4 {
		t.Fatalf("threshold=0.4: unexpected candidate %+v", got[0])
	}

	// threshold=0.8 -> A and B qualify (C is full)
	got, err = PlanPackCompaction(rm, 0.8, 0)
	if err != nil {
		t.Fatalf("PlanPackCompaction: %s", err)
	}
	if len(got) != 2 {
		t.Fatalf("threshold=0.8: got %d, want 2: %+v", len(got), got)
	}

	// maxCandidates=1 caps the returned list
	got, err = PlanPackCompaction(rm, 0.8, 1)
	if err != nil {
		t.Fatalf("PlanPackCompaction: %s", err)
	}
	if len(got) != 1 {
		t.Fatalf("maxCandidates=1: got %d, want 1", len(got))
	}

	// bad threshold -> nil, nil
	got, err = PlanPackCompaction(rm, 1.5, 0)
	if err != nil || got != nil {
		t.Fatalf("bad threshold: got=%v err=%v, want nil, nil", got, err)
	}
	got, err = PlanPackCompaction(rm, 0.0, 0)
	if err != nil || got != nil {
		t.Fatalf("threshold=0: got=%v err=%v, want nil, nil", got, err)
	}
}

func TestSetInodeLenDoesNotClobberHardlinkUnlink(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := NewContext(0, 0, []uint32{0})

	var ino Ino
	var attr Attr
	if st := rm.Mknod(ctx, RootInode, "setlen-hardlink", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = rm.SetInodeLen(ctx, ino, 64, time.Now())
			}
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	for i := 0; i < 500; i++ {
		name := fmt.Sprintf("hardlink-%03d", i)
		if st := rm.Link(ctx, ino, RootInode, name, &attr); st != 0 {
			t.Fatalf("link %s: %s", name, st)
		}
		if st := rm.Unlink(ctx, RootInode, name); st != 0 {
			t.Fatalf("unlink %s: %s", name, st)
		}
		var got Attr
		if st := rm.GetAttr(ctx, ino, &got); st != 0 {
			t.Fatalf("getattr after %s: %s", name, st)
		}
		if got.Typ != TypeFile || got.Nlink != 1 || got.Mode&0777 != 0644 {
			t.Fatalf("attr clobbered after %s: %+v", name, got)
		}
	}
}

func TestWriteBatchDoesNotClobberHardlinkUnlink(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := NewContext(0, 0, []uint32{0})

	var ino Ino
	var attr Attr
	if st := rm.Mknod(ctx, RootInode, "writebatch-hardlink", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var sid uint64
	if st := rm.NewSlice(ctx, &sid); st != 0 {
		t.Fatalf("new slice: %s", st)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					now := time.Now()
					_ = rm.WriteBatch(ctx, []WriteBatchEntry{{
						Inode:     ino,
						Indx:      0,
						Off:       0,
						Slice:     Slice{Id: sid, Size: 64, Off: 0, Len: 64},
						MtimeUnix: now.Unix(),
						MtimeNsec: uint32(now.Nanosecond()),
					}})
				}
			}
		}()
	}
	defer func() {
		close(stop)
		wg.Wait()
	}()

	for i := 0; i < 500; i++ {
		name := fmt.Sprintf("writebatch-hardlink-%03d", i)
		if st := rm.Link(ctx, ino, RootInode, name, &attr); st != 0 {
			t.Fatalf("link %s: %s", name, st)
		}
		if st := rm.Unlink(ctx, RootInode, name); st != 0 {
			t.Fatalf("unlink %s: %s", name, st)
		}
		var got Attr
		if st := rm.GetAttr(ctx, ino, &got); st != 0 {
			t.Fatalf("getattr after %s: %s", name, st)
		}
		if got.Typ != TypeFile || got.Nlink != 1 || got.Mode&0777 != 0644 {
			t.Fatalf("attr clobbered after %s: %+v", name, got)
		}
	}
}

func TestWriteBatchSkipsDeletedInodeAndCommitsLiveEntries(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	ctx := NewContext(0, 0, []uint32{0})

	var live, deleted Ino
	if st := rm.Mknod(ctx, RootInode, "writebatch-live", TypeFile, 0644, 0, 0, "", &live, nil); st != 0 {
		t.Fatalf("mknod live: %s", st)
	}
	if st := rm.Mknod(ctx, RootInode, "writebatch-deleted", TypeFile, 0644, 0, 0, "", &deleted, nil); st != 0 {
		t.Fatalf("mknod deleted: %s", st)
	}
	if st := rm.Unlink(ctx, RootInode, "writebatch-deleted"); st != 0 {
		t.Fatalf("unlink deleted: %s", st)
	}
	var liveSid, deletedSid uint64
	if st := rm.NewSlice(ctx, &liveSid); st != 0 {
		t.Fatalf("new live slice: %s", st)
	}
	if st := rm.NewSlice(ctx, &deletedSid); st != 0 {
		t.Fatalf("new deleted slice: %s", st)
	}
	now := time.Now()
	if st := rm.WriteBatch(ctx, []WriteBatchEntry{
		{
			Inode:     deleted,
			Indx:      0,
			Off:       0,
			Slice:     Slice{Id: deletedSid, Size: 64, Off: 0, Len: 64},
			MtimeUnix: now.Unix(),
			MtimeNsec: uint32(now.Nanosecond()),
		},
		{
			Inode:     live,
			Indx:      0,
			Off:       0,
			Slice:     Slice{Id: liveSid, Size: 64, Off: 0, Len: 64},
			MtimeUnix: now.Unix(),
			MtimeNsec: uint32(now.Nanosecond()),
		},
	}); st != 0 {
		t.Fatalf("writebatch: %s", st)
	}

	var slices []Slice
	if st := rm.Read(ctx, live, 0, &slices); st != 0 {
		t.Fatalf("read live chunk: %s", st)
	}
	if len(slices) != 1 || slices[0].Id != liveSid {
		t.Fatalf("live entry not committed: %+v", slices)
	}
}

func TestLinkClearsSustainedInode(t *testing.T) {
	rm := newTestRedisMetaForPacking(t)
	if err := rm.NewSession(true); err != nil {
		t.Fatalf("new session: %s", err)
	}
	defer func() { _ = rm.CloseSession() }()
	ctx := NewContext(0, 0, []uint32{0})

	var ino Ino
	var attr Attr
	if st := rm.Mknod(ctx, RootInode, "tmp-object", TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	if st := rm.Open(ctx, ino, 0, &attr); st != 0 {
		t.Fatalf("open: %s", st)
	}
	if st := rm.Unlink(ctx, RootInode, "tmp-object", true); st != 0 {
		t.Fatalf("unlink tmp-object: %s", st)
	}
	if st := rm.Link(ctx, ino, RootInode, "final-object", &attr); st != 0 {
		t.Fatalf("link final-object: %s", st)
	}
	if st := rm.Close(ctx, ino); st != 0 {
		t.Fatalf("close: %s", st)
	}

	var gotIno Ino
	var got Attr
	if st := rm.Lookup(ctx, RootInode, "final-object", &gotIno, &got, false); st != 0 {
		t.Fatalf("lookup final-object after close: %s", st)
	}
	if gotIno != ino {
		t.Fatalf("lookup inode=%d, want %d", gotIno, ino)
	}
	if got.Nlink != 1 || got.Typ != TypeFile || got.Mode&0777 != 0644 {
		t.Fatalf("linked inode attr corrupted after close: %+v", got)
	}
}
