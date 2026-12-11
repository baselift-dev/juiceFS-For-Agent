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

// Small-file packing (RFC-2, Phase 1b).
//
// This file implements the chunk-layer packer that concatenates multiple
// small slice payloads into a single packed object.
//
// PHASE 1b SCOPE — DOUBLE-WRITE ONLY.
//
// In this phase the packer runs alongside the legacy per-slice upload path:
// every small slice is *still* PUT as its own object at chunks/.../{id}_...
// (via the normal wSlice.upload flow), AND its payload is copied into a
// packer buffer that eventually PUTs a packed object at packs/.../{packId}_...
// This burns 2x storage during Phase 1b but guarantees that:
//   * legacy readers on the same volume are unaffected;
//   * if RegisterPack or the pack PUT fails, we still have the per-slice
//     object so the user data is safe.
// Phase 2 will remove the per-slice PUT and switch reads to the packed
// object; Phase 3 adds GC.
//
// CONCURRENCY MODEL.
//
// Every tierID gets its own packer instance (packerSet.get). A packer keeps
// an in-memory buffer of concatenated payloads and a list of entries. It
// flushes when any of these triggers fires:
//   1. adding the next slice would exceed cfg.PackSize;
//   2. the number of entries reached cfg.PackMaxEntries;
//   3. the first entry has been sitting for more than cfg.PackMaxWait.
//
// AddSlice is the only mutation entrypoint. It returns after the payload is
// safely copied into the packer buffer; the actual PUT happens asynchronously
// on a background goroutine. Callers must NOT rely on the packed object being
// present when AddSlice returns — the legacy per-slice PUT is what provides
// read-your-writes durability in Phase 1b.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// PackedSlice mirrors meta.PackedSlice but lives in the chunk package to
// avoid an import cycle between chunk and meta. The vfs layer bridges the
// two types (see pkg/vfs/pack_adapter.go).
//
// PackSize is only populated by LookupPackedSlice (needed to build the pack
// object key). RegisterPack callers leave it zero.
type PackedSlice struct {
	SliceId  uint64
	Size     uint32
	PackId   uint64
	Offset   uint32
	PackSize uint32

	OwnerInode     uint64
	OwnerIndx      uint32
	OwnerOff       uint32
	OwnerMtimeUnix int64
	OwnerMtimeNsec uint32
}

// PackedSliceRegistry is the narrow interface the packer + reader need
// from the metadata layer. In production this is implemented by
// vfs.metaPackAdapter wrapping meta.Meta; in tests it is a fake.
//
// All calls MUST be safe against concurrent use.
type PackedSliceRegistry interface {
	// NewSliceID allocates a fresh unique id for a packed object.
	// Implementations SHOULD reuse the same id-space as regular slices.
	NewSliceID(ctx context.Context) (uint64, error)

	// RegisterPack atomically records that entries have been packed into
	// (packId, packSize). Must return non-nil error on failure so the
	// caller can drop the pack and rely on legacy per-slice objects.
	RegisterPack(ctx context.Context, packId uint64, packSize uint32, entries []PackedSlice) error

	// LookupPackedSlice returns the packed placement for a sliceId, or
	// ErrPackedSliceNotFound if it is not in a pack. This is the read
	// path's gate: rSlice.ReadAt consults it on cache miss to decide
	// whether to fetch chunks/... or packs/... .
	//
	// Implementations MUST return ErrPackedSliceNotFound (not any other
	// error) for the "not packed" case, so the reader can cleanly fall
	// back to the legacy path.
	LookupPackedSlice(ctx context.Context, sliceId uint64) (PackedSlice, error)

	// WriteBatch atomically commits a batch of "slice belongs to inode
	// at (indx, off) with size and mtime" records. Implementations MUST
	// pipeline all the underlying metadata writes into as few Redis
	// roundtrips as possible.
	//
	// Called by packerSet.doFlush ONLY when cfg.DeferMetaWrite is true
	// and at least one entry in the pack has hasOwner=true; the caller
	// (vfs writer's commitThread) has skipped its own m.Write for these
	// entries, so if this returns an error the pack is considered
	// half-committed and the caller MUST log-and-retry. Partial-success
	// semantics are the same as for the individual m.Write calls this
	// replaces: successful entries stay, failed ones need retry.
	//
	// May be a no-op (return nil immediately) for registries that
	// don't support Phase C batching; in that case doFlush emits
	// individual metadata writes serially as a fallback.
	WriteBatch(ctx context.Context, entries []BatchWriteEntry) error
}

type packingCapability interface {
	PackingSupported() error
}

// SliceCommitChecker is an optional recovery hook used by the local pack WAL.
// A registry that implements it lets the packer decide whether a WAL record
// still needs replay after a mount restart.
type SliceCommitChecker interface {
	SliceCommitted(ctx context.Context, inode uint64, indx uint32, sliceId uint64) (bool, error)
}

// BatchWriteEntry is one row for PackedSliceRegistry.WriteBatch. Each
// entry corresponds to exactly one previously-issued NewSliceID + a
// specific placement (inode, chunk index, chunk offset) on the file
// system, plus the payload metadata the caller would have passed to
// meta.Meta.Write.
type BatchWriteEntry struct {
	Inode     uint64
	Indx      uint32
	Off       uint32 // offset inside the chunk
	SliceId   uint64
	SliceSize uint32
	SliceOff  uint32 // offset inside the slice (0 for freshly created slices)
	SliceLen  uint32
	MtimeUnix int64 // seconds
	MtimeNsec uint32
}

// ErrPackedSliceNotFound is returned by PackedSliceRegistry.LookupPackedSlice
// when the given sliceId does not correspond to a packed slice. Readers
// treat this as a signal to fall through to the legacy per-slice path.
var ErrPackedSliceNotFound = errors.New("packed slice not found")

// packByIDer is an optional interface: registries that implement it let
// the read path derive a pack's object-storage key from just its pack id.
// Used for read-ahead of the next pack (RFC-2 Phase 5, optim #3).
//
// The concrete Redis meta engine implements this via one HGET on the
// packRefs hash. Registries that don't implement it are simply skipped
// by the read-ahead code (no functional impact, only miss the perf win).
type packByIDer interface {
	LookupPackByID(ctx context.Context, packId uint64) (packSize uint32, err error)
}

// LookupPackedSlice consults the registry (if any) for slice's pack
// placement. Returns (PackedSlice, true) if the slice is packed and the
// caller should read from the pack object; (_, false) if not packed or
// packing is disabled and the caller should fall back to the legacy path.
//
// This is the read-path gate used by rSlice.ReadAt.
func (ps *packerSet) LookupPackedSlice(ctx context.Context, sliceId uint64) (PackedSlice, bool) {
	if ps == nil || ps.registry == nil {
		return PackedSlice{}, false
	}
	p, err := ps.registry.LookupPackedSlice(ctx, sliceId)
	if err != nil {
		// ErrPackedSliceNotFound is the common case; log others softly.
		if !errors.Is(err, ErrPackedSliceNotFound) {
			logger.Debugf("packer: LookupPackedSlice(%d): %s", sliceId, err)
		}
		return PackedSlice{}, false
	}
	return p, true
}

// LookupPackByID resolves a pack id to its total pack size. Returns
// (0, false) if the registry does not implement packByIDer (older meta
// engines), if the pack does not exist yet, or on any transient error.
//
// Used by the read-ahead code (RFC-2 Phase 5, optim #3) to construct the
// object-storage key of the next pack without having a sliceId inside it.
// Callers must treat a false return as "just skip prefetch this time",
// never as a fatal error.
func (ps *packerSet) LookupPackByID(ctx context.Context, packId uint64) (uint32, bool) {
	if ps == nil || ps.registry == nil {
		return 0, false
	}
	iface, ok := ps.registry.(packByIDer)
	if !ok {
		return 0, false
	}
	size, err := iface.LookupPackByID(ctx, packId)
	if err != nil {
		return 0, false
	}
	if size == 0 {
		return 0, false
	}
	return size, true
}

// packObjectKey returns the object-storage key for a packed object.
//
// The layout deliberately uses a "packs/" prefix (distinct from "chunks/")
// so that:
//   - gc/list can iterate packs and chunks separately;
//   - a bug in the packer cannot accidentally overwrite legacy per-slice
//     data.
//
// The trailing "_<packSize>" mirrors the "_<blockSize>" suffix used for
// regular blocks and lets a reader recover packSize from just the key.
func packObjectKey(packId uint64, packSize uint32, hashPrefix bool) string {
	if hashPrefix {
		return fmt.Sprintf("packs/%02X/%d/%d_%d",
			packId%256, packId/1000000, packId, packSize)
	}
	return fmt.Sprintf("packs/%d/%d/%d_%d",
		packId/1000000, packId/1000, packId, packSize)
}

// packerConfig captures just the packer-relevant knobs so that tests can
// construct a packer without a full cachedStore.
type packerConfig struct {
	PackSize       int
	PackMaxWait    time.Duration
	PackMaxEntries int
	HashPrefix     bool

	// PackMinPayload (RFC-3 Phase C follow-up) is an additional
	// "flush now" trigger. The regular flush conditions optimise for
	// throughput (fill a full 4 MiB pack before uploading), but the
	// latency-sensitive workload — npm install / tar extract / cat >
	// file — is sequential, so a client's next read may arrive well
	// before the packer would naturally flush.
	//
	// When >0, the packer flushes as soon as the current buffered
	// payload total for a tier reaches this many bytes, EVEN IF the
	// pack is still small and PackMaxWait hasn't fired. Typical values:
	//   0 (default)             — old behaviour, wait for size/count/age
	//   64 KiB - 256 KiB        — cut close→read latency to a few ms
	//   >= PackSize             — same as PackSize (no early flush)
	PackMinPayload int

	// DeferMetaWrite enables Phase C's batched m.Write path: when a slice
	// arrives via AddSliceWithOwner (i.e. the caller passed inode/indx/off/mtime),
	// the packerSet takes responsibility for issuing the metadata write
	// at pack-flush time — pipelined for the whole pack — instead of the
	// caller doing one Redis txn per slice.
	//
	// Off by default because it changes the failure mode: if the mount
	// process crashes between "slice buffered in packer" and "pack
	// uploaded + BatchWrite committed", the file appears empty on
	// remount. In writeback mode the raw bytes are still on local stage,
	// but the inode chunk list is missing until pack flush. Callers
	// wanting this should also set --pack-skip-legacy-write to make the
	// intent explicit.
	DeferMetaWrite bool

	// PackLocalWAL persists owner-tagged deferred metadata writes before the
	// packer accepts ownership. On restart, live records are replayed into
	// the packer or completed with WriteBatch if the pack was already
	// registered.
	PackLocalWAL bool
	PackWALDir   string
	// RequireLocalWAL is enabled by the production cachedStore path whenever
	// metadata writes are delegated. Tests that exercise the packer in
	// isolation can leave it false and provide their own durability model.
	RequireLocalWAL bool
	ReadOnly        bool
}

func packerConfigFromStoreConfig(c *Config) packerConfig {
	return packerConfig{
		PackSize:        c.PackSize,
		PackMaxWait:     c.PackMaxWait,
		PackMaxEntries:  c.PackMaxEntries,
		PackMinPayload:  c.PackMinPayload,
		HashPrefix:      c.HashPrefix,
		DeferMetaWrite:  c.PackDeferMetaWrite,
		PackLocalWAL:    c.PackLocalWAL,
		PackWALDir:      c.PackWALDir,
		RequireLocalWAL: c.PackDeferMetaWrite,
		ReadOnly:        c.PackReadOnly,
	}
}

// packerUploader is the subset of *cachedStore that the packer uses to
// upload the concatenated payload. Kept as an interface so tests can stub
// it out without wiring a full cachedStore.
type packerUploader interface {
	// upload writes the given payload to object storage under key. It is
	// expected to already handle compression, rate limiting, retries and
	// the currentUpload semaphore.
	upload(ctx context.Context, key string, payload []byte, tierID uint8) error
}

type packedStageCleaner interface {
	cleanupPacked(entries []PackedSlice)
}

// pendingEntry records one slice sitting inside a packer buffer.
type pendingEntry struct {
	sliceId uint64
	size    uint32
	offset  uint32 // offset inside the current buffer

	// Optional owner metadata for the "batch m.Write" path (Phase C).
	// Populated iff the caller invoked AddSliceWithOwner. When set, the
	// packerSet MAY (with cfg.DeferMetaWrite) skip the caller's per-slice
	// m.Write and instead pipe all of these entries through
	// registry.WriteBatch(...) at pack-flush time, cutting one Redis
	// txn per file down to one pipelined batch per pack.
	//
	// hasOwner=false means "old contract" — packer just uploads the pack,
	// caller is responsible for m.Write. This keeps the flag opt-in.
	hasOwner   bool
	ownerInode uint64
	ownerIndx  uint32
	ownerOff   uint32
	ownerMtime int64
	pending    *PendingSlice
}

// packer accumulates payloads for one tier. Not safe for concurrent use;
// callers must hold packer.mu.
type packer struct {
	mu       sync.Mutex
	tierID   uint8
	buf      bytes.Buffer   // pending concatenated payload
	entries  []pendingEntry // pending slice descriptors
	firstAdd time.Time      // when the first pending entry was added
}

// snapshot copies out the current pending payload+entries and resets the
// packer for the next batch. Caller must hold p.mu.
func (p *packer) snapshot() (payload []byte, entries []pendingEntry) {
	if len(p.entries) == 0 {
		return nil, nil
	}
	// Copy so we can release the packer's mu quickly.
	payload = make([]byte, p.buf.Len())
	copy(payload, p.buf.Bytes())
	entries = make([]pendingEntry, len(p.entries))
	copy(entries, p.entries)
	p.buf.Reset()
	p.entries = p.entries[:0]
	p.firstAdd = time.Time{}
	return
}

// wouldFlushOnAdd returns true if adding a slice of the given size would
// require flushing first. Caller must hold p.mu.
func (p *packer) wouldFlushOnAdd(sliceSize int, cfg *packerConfig) bool {
	if len(p.entries) >= cfg.PackMaxEntries {
		return true
	}
	if p.buf.Len()+sliceSize > cfg.PackSize {
		return true
	}
	return false
}

// isExpired reports whether the oldest pending entry is older than
// cfg.PackMaxWait. Caller must hold p.mu.
func (p *packer) isExpired(now time.Time, cfg *packerConfig) bool {
	if len(p.entries) == 0 {
		return false
	}
	return now.Sub(p.firstAdd) >= cfg.PackMaxWait
}

// ---- packerSet: one packer per tier, plus background flusher. ----

// packerSet owns all packers for a cachedStore. It is the ONLY type in this
// file that is safe to call concurrently from foreign goroutines.
type packerSet struct {
	cfg       packerConfig
	registry  PackedSliceRegistry
	uploader  packerUploader
	storage   object.ObjectStorage // for direct pack-object PUT
	packers   map[uint8]*packer    // tierID -> packer
	packersMu sync.Mutex

	// Background flusher plumbing.
	flushCh  chan flushRequest
	stopCh   chan struct{}
	wg       sync.WaitGroup
	stopping atomic.Bool

	// pendingByInode (RFC-3 Phase C read-side coordination) tracks
	// slice payloads that have been handed to the packer via
	// AddSliceWithOwner but whose chunk-list metadata has NOT yet been
	// committed to Redis (i.e. WriteBatch has not run or hasn't
	// succeeded yet).
	//
	// Purpose: vfs's sliceReader.run consults this on `m.Read` returning
	// an empty slice list AND the inode having non-zero length. Without
	// this index, that combination triggers the zero-fill path in
	// pkg/vfs/reader.go and a concurrent open+read after close would
	// see stale zero bytes. This is exactly the POSIX read-after-close
	// race that blocked enabling --pack-defer-meta-write in RFC-3 §8.3.
	//
	// Entry lifetime:
	//   1. AddSliceWithOwner(...)                — insert
	//   2. doFlush(): PUT pack + RegisterPack + WriteBatch — leave in
	//      until WriteBatch confirmed (chunk list now visible in Redis)
	//   3. After WriteBatch success                — evict
	//
	// Memory bound: entries hold a reference (not a copy) to the
	// payload byte slice. The packer's own buf.Bytes() is copied at
	// snapshot() time; that copy is what we keep here. Total memory is
	// therefore ~= sum of pending packs' payloads (capped by pack size
	// × in-flight packs), typically <= 32 MiB even under load.
	pendingMu      sync.RWMutex
	pendingByInode map[uint64][]*PendingSlice // inode -> ordered by (indx, off)

	wal *packWAL
}

// PendingSlice is one entry in packerSet.pendingByInode. It records
// enough to serve a read: the location in the file, the slice id (so a
// reader can plausibly recognize it), and a copy of the payload bytes.
//
// Immutable after publication. Safe for concurrent readers.
type PendingSlice struct {
	Inode   uint64
	Indx    uint32
	Off     uint32 // offset inside the chunk
	SliceId uint64
	Size    uint32
	Payload []byte
	// AddedAt is used only for logging / diagnostics. Not for eviction:
	// eviction is driven by pack flush completion, never by age.
	AddedAt time.Time
}

// flushRequest is submitted to the background flusher when a packer decides
// to flush. The payload/entries have already been snapshot()'d off the
// packer, so the flusher does not need to lock anything on the packer path.
type flushRequest struct {
	tierID     uint8
	payload    []byte
	entries    []pendingEntry
	packId     uint64
	packSize   uint32
	key        string
	uploaded   bool
	registered bool
	attempts   int
}

// newPackerSet constructs a packerSet. It spawns backgroundFlushers.
// It is legal for registry or storage to be nil in tests that only exercise
// packing/flushing logic; AddSlice will refuse to run in that case.
func newPackerSet(cfg packerConfig, registry PackedSliceRegistry, uploader packerUploader, storage object.ObjectStorage) (*packerSet, error) {
	if cfg.PackSize <= 0 {
		// Shouldn't happen after SelfCheck; guard anyway.
		cfg.PackSize = 4 << 20
	}
	if cfg.PackMaxEntries <= 0 {
		cfg.PackMaxEntries = 128
	}
	if cfg.PackMaxWait <= 0 {
		cfg.PackMaxWait = 10 * time.Second
	}
	ps := &packerSet{
		cfg:            cfg,
		registry:       registry,
		uploader:       uploader,
		storage:        storage,
		packers:        make(map[uint8]*packer),
		flushCh:        make(chan flushRequest, 16),
		stopCh:         make(chan struct{}),
		pendingByInode: make(map[uint64][]*PendingSlice),
	}
	if capability, ok := registry.(packingCapability); ok {
		if err := capability.PackingSupported(); err != nil {
			return nil, err
		}
	}
	if cfg.PackLocalWAL {
		wal, live, err := openPackWAL(cfg.PackWALDir)
		if err != nil {
			return nil, fmt.Errorf("open pack local WAL: %w", err)
		}
		ps.wal = wal
		if err := ps.replayLocalWAL(live); err != nil {
			_ = wal.Close()
			return nil, fmt.Errorf("replay pack local WAL: %w", err)
		}
	} else if cfg.RequireLocalWAL {
		return nil, errors.New("pack-defer-meta-write requires pack-local-wal")
	}
	ps.wg.Add(2)
	go ps.flushLoop()
	go ps.timerLoop()
	return ps, nil
}

// Stop shuts down the packerSet: it flushes any pending packers and joins
// the background goroutines.
func (ps *packerSet) Stop() {
	ps.FlushAll(context.Background())
	ps.stopping.Store(true)
	close(ps.stopCh)
	ps.wg.Wait()
	if ps.wal != nil {
		if err := ps.wal.Close(); err != nil {
			logger.Warnf("packer: close local WAL: %s", err)
		}
	}
}

// getPacker fetches (or creates) the packer for tierID.
func (ps *packerSet) getPacker(tierID uint8) *packer {
	ps.packersMu.Lock()
	defer ps.packersMu.Unlock()
	p := ps.packers[tierID]
	if p == nil {
		p = &packer{tierID: tierID}
		ps.packers[tierID] = p
	}
	return p
}

// ErrPackerDisabled is returned by AddSlice when the packerSet cannot
// serve packing (missing registry/storage). Callers must treat this as a
// non-fatal signal that packing is unavailable and continue with legacy
// per-slice upload.
var ErrPackerDisabled = errors.New("packer disabled: registry or storage not wired")

// AddSlice copies payload into the tier's packer buffer, and returns after
// the buffer state has been safely updated. If the resulting buffer state
// satisfies a flush trigger, a snapshot is taken and dispatched to the
// background flusher (this happens synchronously inside AddSlice so at
// most one buffer flush is in flight per tier).
//
// AddSlice does NOT wait for the pack object to be uploaded. It returns
// nil as soon as the payload has been copied — durability at this point
// comes from the legacy per-slice PUT that wSlice.upload performs.
//
// Preconditions:
//   - sliceId > 0 and unique across the process lifetime;
//   - len(payload) > 0 and <= cfg.PackSize.
func (ps *packerSet) AddSlice(sliceId uint64, tierID uint8, payload []byte) error {
	return ps.addSliceInternal(sliceId, tierID, payload, pendingEntry{})
}

// SliceOwner is the metadata a caller passes to AddSliceWithOwner when
// running with --pack-defer-meta-write. Bundling these fields avoids a
// growing parameter list and makes the call site self-documenting.
type SliceOwner struct {
	Inode     uint64
	Indx      uint32
	Off       uint32 // offset inside the chunk
	MtimeUnix int64
	MtimeNsec uint32
}

// AddSliceWithOwner is the Phase-C entry point. Same contract as AddSlice,
// but also records the (inode, indx, off, mtime) metadata that the packer
// will later hand back to PackedSliceRegistry.WriteBatch during pack flush.
// Only useful when cfg.DeferMetaWrite is true — otherwise the owner info
// is stored but never used, and the vfs commitThread still runs m.Write
// as usual, so it's harmless to always call this variant.
//
// Callers that pass Inode=0 or a zero mtime are treated as if they had
// called AddSlice (no owner recorded for that entry). This lets partial
// callers (e.g. the compact path) coexist with packing-eligible writes
// without a separate code branch.
func (ps *packerSet) AddSliceWithOwner(sliceId uint64, tierID uint8, payload []byte, owner SliceOwner) error {
	return ps.addSliceWithOwner(sliceId, tierID, payload, owner, true)
}

func (ps *packerSet) addSliceWithOwner(sliceId uint64, tierID uint8, payload []byte, owner SliceOwner, recordWAL bool) error {
	entry := pendingEntry{}
	walRecorded := false
	if owner.Inode != 0 && owner.MtimeUnix != 0 {
		entry.hasOwner = true
		entry.ownerInode = owner.Inode
		entry.ownerIndx = owner.Indx
		entry.ownerOff = owner.Off
		entry.ownerMtime = owner.MtimeUnix*int64(time.Second) + int64(owner.MtimeNsec)
		if ps.cfg.DeferMetaWrite {
			if ps.cfg.PackLocalWAL && ps.wal == nil && recordWAL {
				return errors.New("packer: local WAL unavailable")
			}
			buf := make([]byte, len(payload))
			copy(buf, payload)
			entry.pending = &PendingSlice{
				Inode:   owner.Inode,
				Indx:    owner.Indx,
				Off:     owner.Off,
				SliceId: sliceId,
				Size:    uint32(len(payload)),
				Payload: buf,
				AddedAt: time.Now(),
			}
			if recordWAL && ps.wal != nil {
				if err := ps.wal.AppendAdd(sliceId, tierID, payload, owner); err != nil {
					observePackWALRecord("add", "error")
					return fmt.Errorf("packer: append local WAL: %w", err)
				}
				walRecorded = true
				observePackWALRecord("add", "ok")
			}
		}
	}
	err := ps.addSliceInternal(sliceId, tierID, payload, entry)
	if err != nil && walRecorded {
		if derr := ps.wal.AppendDone(sliceId); derr != nil {
			logger.Warnf("packer: tombstone local WAL after AddSlice failure for slice %d: %s", sliceId, derr)
		} else {
			observePackWALRecord("done", "ok")
		}
	}
	return err
}

// pendingInsert adds one entry to the inode index. Called from
// AddSliceWithOwner. Entries within an inode are kept sorted by (indx, off)
// so LookupPendingByInode can early-exit once it walks past the requested
// chunk index.
func (ps *packerSet) pendingInsert(ps2 *PendingSlice) {
	ps.pendingMu.Lock()
	defer ps.pendingMu.Unlock()
	arr := ps.pendingByInode[ps2.Inode]
	// insertion sort: usually appended, so most inserts hit the tail
	i := len(arr)
	for i > 0 {
		p := arr[i-1]
		if p.Indx < ps2.Indx || (p.Indx == ps2.Indx && p.Off <= ps2.Off) {
			break
		}
		i--
	}
	arr = append(arr, nil)
	copy(arr[i+1:], arr[i:])
	arr[i] = ps2
	ps.pendingByInode[ps2.Inode] = arr
	observePendingAdd(len(ps2.Payload))
}

// pendingRemoveBySliceId evicts one entry after a successful WriteBatch.
// Called from doFlush. Best-effort: if the entry isn't found we log and
// move on (either it was already evicted, or something is very wrong; a
// double-remove is safe).
func (ps *packerSet) pendingRemoveBySliceId(inode uint64, sliceId uint64) {
	ps.pendingMu.Lock()
	defer ps.pendingMu.Unlock()
	arr := ps.pendingByInode[inode]
	for i, p := range arr {
		if p.SliceId == sliceId {
			// Zero the payload eagerly so GC can reclaim it before the
			// slice header itself is freed.
			observePendingRemove(len(p.Payload))
			p.Payload = nil
			arr = append(arr[:i], arr[i+1:]...)
			if len(arr) == 0 {
				delete(ps.pendingByInode, inode)
			} else {
				ps.pendingByInode[inode] = arr
			}
			return
		}
	}
}

// LookupPendingByInode is the read-path entry point. Returns all
// pending slices for (inode, indx). The returned slices are safe for
// concurrent use — the payload byte-slice inside each PendingSlice is
// immutable after insertion and only reclaimed after eviction, which
// removes it from the map first.
//
// Returns nil (not empty slice) when there are no pending entries; the
// caller uses that as the fast-path "there's nothing here, go through
// legacy read" signal.
func (ps *packerSet) LookupPendingByInode(inode uint64, indx uint32) []*PendingSlice {
	ps.pendingMu.RLock()
	defer ps.pendingMu.RUnlock()
	arr := ps.pendingByInode[inode]
	if len(arr) == 0 {
		return nil
	}
	// Copy the pointers we want; the underlying PendingSlice is
	// immutable so we don't need to deep-copy. Callers get a snapshot
	// that survives concurrent eviction.
	var out []*PendingSlice
	for _, p := range arr {
		if p.Indx < indx {
			continue
		}
		if p.Indx > indx {
			break
		}
		out = append(out, p)
	}
	return out
}

// addSliceInternal is the shared body of AddSlice / AddSliceWithOwner.
// The passed-in template pendingEntry provides the hasOwner/owner* fields;
// sliceId/size/offset are filled in here.
func (ps *packerSet) addSliceInternal(sliceId uint64, tierID uint8, payload []byte, template pendingEntry) error {
	if ps.cfg.ReadOnly || ps.registry == nil || ps.storage == nil {
		return ErrPackerDisabled
	}
	if sliceId == 0 {
		return errors.New("packer: sliceId=0 not allowed")
	}
	if len(payload) == 0 {
		return errors.New("packer: empty payload not allowed")
	}
	if len(payload) > ps.cfg.PackSize {
		return fmt.Errorf("packer: payload %d exceeds pack-size %d", len(payload), ps.cfg.PackSize)
	}

	p := ps.getPacker(tierID)
	p.mu.Lock()
	// If adding this payload would exceed pack-size or the entry cap,
	// snapshot the current buffer first and dispatch.
	if p.wouldFlushOnAdd(len(payload), &ps.cfg) {
		payload2, entries := p.snapshot()
		p.mu.Unlock()
		ps.dispatchFlush(tierID, payload2, entries)
		p.mu.Lock()
	}

	off := uint32(p.buf.Len())
	p.buf.Write(payload)
	if len(p.entries) == 0 {
		p.firstAdd = time.Now()
	}
	template.sliceId = sliceId
	template.size = uint32(len(payload))
	template.offset = off
	p.entries = append(p.entries, template)
	// Publish pending before any add-triggered flush can run. This closes
	// the race where PackMinPayload/PackMaxEntries flushed and removed the
	// entry before AddSliceWithOwner inserted it.
	if template.pending != nil {
		ps.pendingInsert(template.pending)
	}
	// One more chance to flush right after add: e.g. entry count exactly
	// hit the cap, or this slice made buf size exactly PackSize, or the
	// buffer just crossed the PackMinPayload low-latency threshold
	// (Phase C follow-up: latency-sensitive workloads want the pack out
	// the door promptly instead of waiting up to PackMaxWait for more
	// slices to arrive).
	minPayloadHit := ps.cfg.PackMinPayload > 0 && p.buf.Len() >= ps.cfg.PackMinPayload
	if len(p.entries) >= ps.cfg.PackMaxEntries || p.buf.Len() >= ps.cfg.PackSize || minPayloadHit {
		payload2, entries := p.snapshot()
		p.mu.Unlock()
		ps.dispatchFlush(tierID, payload2, entries)
		return nil
	}
	p.mu.Unlock()
	return nil
}

// FlushAll snapshots every non-empty packer and dispatches flushes. Used
// by Stop() and by test code that wants to force a boundary.
func (ps *packerSet) FlushAll(ctx context.Context) {
	ps.packersMu.Lock()
	tiers := make([]uint8, 0, len(ps.packers))
	for t := range ps.packers {
		tiers = append(tiers, t)
	}
	ps.packersMu.Unlock()

	for _, t := range tiers {
		p := ps.getPacker(t)
		p.mu.Lock()
		payload, entries := p.snapshot()
		p.mu.Unlock()
		if len(entries) > 0 {
			ps.dispatchFlush(t, payload, entries)
		}
	}
}

func (ps *packerSet) Drain(ctx context.Context) error {
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	for {
		ps.FlushAll(ctx)
		if ps.pendingCount() == 0 && ps.bufferedCount() == 0 && len(ps.flushCh) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (ps *packerSet) pendingCount() int {
	ps.pendingMu.RLock()
	defer ps.pendingMu.RUnlock()
	n := 0
	for _, entries := range ps.pendingByInode {
		n += len(entries)
	}
	return n
}

func (ps *packerSet) bufferedCount() int {
	ps.packersMu.Lock()
	packers := make([]*packer, 0, len(ps.packers))
	for _, p := range ps.packers {
		packers = append(packers, p)
	}
	ps.packersMu.Unlock()

	n := 0
	for _, p := range packers {
		p.mu.Lock()
		n += len(p.entries)
		p.mu.Unlock()
	}
	return n
}

// dispatchFlush queues a snapshot for the background flusher. If the queue
// is full, we run the flush synchronously to apply backpressure rather
// than dropping data.
func (ps *packerSet) dispatchFlush(tierID uint8, payload []byte, entries []pendingEntry) {
	if len(entries) == 0 {
		return
	}
	ps.dispatchFlushRequest(flushRequest{tierID: tierID, payload: payload, entries: entries})
}

func (ps *packerSet) dispatchFlushRequest(req flushRequest) {
	select {
	case ps.flushCh <- req:
	default:
		// Slow path: apply backpressure synchronously.
		ps.doFlush(req)
	}
}

// flushLoop is the background worker for asynchronous flushes.
func (ps *packerSet) flushLoop() {
	defer ps.wg.Done()
	for {
		select {
		case req := <-ps.flushCh:
			ps.doFlush(req)
		case <-ps.stopCh:
			// Drain remaining flushes on shutdown.
			for {
				select {
				case req := <-ps.flushCh:
					ps.doFlush(req)
				default:
					return
				}
			}
		}
	}
}

// timerLoop periodically checks for age-triggered flushes.
func (ps *packerSet) timerLoop() {
	defer ps.wg.Done()
	// Tick at half the max-wait so we catch expiries within ~cfg.PackMaxWait/2.
	period := ps.cfg.PackMaxWait / 2
	if period < 100*time.Millisecond {
		period = 100 * time.Millisecond
	}
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case now := <-tick.C:
			ps.flushExpired(now)
		case <-ps.stopCh:
			return
		}
	}
}

// flushExpired walks all packers and flushes any whose first entry has
// aged past cfg.PackMaxWait.
func (ps *packerSet) flushExpired(now time.Time) {
	ps.packersMu.Lock()
	tiers := make([]uint8, 0, len(ps.packers))
	for t := range ps.packers {
		tiers = append(tiers, t)
	}
	ps.packersMu.Unlock()

	for _, t := range tiers {
		p := ps.getPacker(t)
		p.mu.Lock()
		if p.isExpired(now, &ps.cfg) {
			payload, entries := p.snapshot()
			p.mu.Unlock()
			ps.dispatchFlush(t, payload, entries)
		} else {
			p.mu.Unlock()
		}
	}
}

// doFlush is the actual PUT + RegisterPack operation. It is called on the
// background flusher goroutine (or synchronously as backpressure).
//
// Ordering: PUT the pack object BEFORE calling RegisterPack. If the PUT
// fails, RegisterPack is skipped and the packed slices remain readable
// through their legacy per-slice objects (double-write is our safety net
// in Phase 1b). If RegisterPack fails after a successful PUT, the pack
// object becomes an orphan and will be cleaned by gc in Phase 3.
func (ps *packerSet) doFlush(req flushRequest) {
	if len(req.entries) == 0 || len(req.payload) == 0 {
		return
	}
	start := time.Now()
	status := "ok"
	defer func() {
		observePackFlush(status, len(req.entries), len(req.payload), time.Since(start))
	}()
	ctx := context.Background()

	// 1. Allocate a fresh pack id.
	if req.packId == 0 {
		packId, err := ps.registry.NewSliceID(ctx)
		if err != nil {
			status = "new_slice_error"
			ps.scheduleRetry(req, status, err)
			return
		}
		if packId == 0 {
			status = "new_slice_zero"
			ps.scheduleRetry(req, status, errors.New("registry returned packId=0"))
			return
		}
		req.packId = packId
		req.packSize = uint32(len(req.payload))
		req.key = packObjectKey(req.packId, req.packSize, ps.cfg.HashPrefix)
	}

	// 2. PUT the concatenated payload to object storage.
	if !req.uploaded {
		if err := ps.uploader.upload(ctx, req.key, req.payload, req.tierID); err != nil {
			status = "upload_error"
			ps.scheduleRetry(req, status, err)
			return
		}
		req.uploaded = true
	}

	// 3. Register the pack in the metadata engine.
	metaEntries := make([]PackedSlice, len(req.entries))
	for i, e := range req.entries {
		metaEntries[i] = PackedSlice{
			SliceId:        e.sliceId,
			Size:           e.size,
			PackId:         req.packId,
			Offset:         e.offset,
			OwnerInode:     e.ownerInode,
			OwnerIndx:      e.ownerIndx,
			OwnerOff:       e.ownerOff,
			OwnerMtimeUnix: e.ownerMtime / int64(time.Second),
			OwnerMtimeNsec: uint32(e.ownerMtime % int64(time.Second)),
		}
	}
	if !req.registered {
		if err := ps.registry.RegisterPack(ctx, req.packId, req.packSize, metaEntries); err != nil {
			if !ps.packRegistrationMatches(ctx, req) {
				status = "register_error"
				ps.scheduleRetry(req, status, err)
				return
			}
		}
		req.registered = true
	}

	// 4. (Phase C) If we are in defer-meta-write mode AND at least one
	// entry has owner metadata attached, issue the batched WriteBatch
	// call now. This is the piece that replaces per-slice m.Write().
	//
	// We deliberately do this AFTER RegisterPack so that a reader
	// tumbling in between (pack registered but chunk list not yet
	// updated) can still find the data via LookupPackedSlice(sliceId)
	// — even though the inode.length might be stale. That is a
	// visibility race, not a correctness one; the file will look
	// slightly shorter than reality for up to one Redis roundtrip.
	if ps.cfg.DeferMetaWrite {
		batch, err := ps.uncommittedBatch(ctx, req)
		if err != nil {
			status = "commit_check_error"
			ps.scheduleRetry(req, status, err)
			return
		}
		if len(batch) > 0 {
			wbStart := time.Now()
			if err := ps.registry.WriteBatch(ctx, batch); err != nil {
				observePackWriteBatch("error", len(batch), time.Since(wbStart))
				logger.Warnf("packer: WriteBatch(%d entries) after pack %d failed: %s",
					len(batch), req.packId, err)
				status = "writebatch_error"
				ps.scheduleRetry(req, status, err)
				return
			} else {
				observePackWriteBatch("ok", len(batch), time.Since(wbStart))
			}
		}
		ps.completeDeferredEntries(req)
	}
	if cleaner, ok := ps.uploader.(packedStageCleaner); ok {
		cleaner.cleanupPacked(metaEntries)
	}

	logger.Debugf("packer: flushed pack %d (%d slices, %d bytes)", req.packId, len(metaEntries), req.packSize)
}

func (ps *packerSet) scheduleRetry(req flushRequest, reason string, err error) {
	if ps.flushCh == nil {
		logger.Warnf("packer: synchronous flush failed at %s: %s", reason, err)
		return
	}
	if ps.stopping.Load() {
		logger.Warnf("packer: stop with pending pack commit (%s): %s", reason, err)
		return
	}
	req.attempts++
	delay := 10 * time.Millisecond
	for i := 1; i < req.attempts && delay < 5*time.Second; i++ {
		delay *= 2
	}
	if delay > 5*time.Second {
		delay = 5 * time.Second
	}
	observePackCommitRetry(reason)
	logger.Warnf("packer: retry pack commit in %s after %s: %s", delay, reason, err)
	ps.wg.Add(1)
	go func() {
		defer ps.wg.Done()
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			if !ps.stopping.Load() {
				ps.dispatchFlushRequest(req)
			}
		case <-ps.stopCh:
		}
	}()
}

func (ps *packerSet) packRegistrationMatches(ctx context.Context, req flushRequest) bool {
	for _, entry := range req.entries {
		got, err := ps.registry.LookupPackedSlice(ctx, entry.sliceId)
		if err != nil || got.PackId != req.packId || got.Offset != entry.offset || got.Size != entry.size {
			return false
		}
	}
	return true
}

func (ps *packerSet) uncommittedBatch(ctx context.Context, req flushRequest) ([]BatchWriteEntry, error) {
	checker, canCheck := ps.registry.(SliceCommitChecker)
	batch := make([]BatchWriteEntry, 0, len(req.entries))
	for i := range req.entries {
		e := &req.entries[i]
		if !e.hasOwner {
			continue
		}
		if canCheck {
			committed, err := checker.SliceCommitted(ctx, e.ownerInode, e.ownerIndx, e.sliceId)
			if err != nil {
				return nil, err
			}
			if committed {
				continue
			}
		}
		batch = append(batch, BatchWriteEntry{
			Inode: e.ownerInode, Indx: e.ownerIndx, Off: e.ownerOff,
			SliceId: e.sliceId, SliceSize: e.size, SliceLen: e.size,
			MtimeUnix: e.ownerMtime / int64(time.Second),
			MtimeNsec: uint32(e.ownerMtime % int64(time.Second)),
		})
	}
	return batch, nil
}

func (ps *packerSet) completeDeferredEntries(req flushRequest) {
	for _, e := range req.entries {
		if !e.hasOwner {
			continue
		}
		ps.pendingRemoveBySliceId(e.ownerInode, e.sliceId)
		if ps.wal == nil {
			continue
		}
		if err := ps.wal.AppendDone(e.sliceId); err != nil {
			observePackWALRecord("done", "error")
			logger.Warnf("packer: append local WAL done for slice %d: %s", e.sliceId, err)
		} else {
			observePackWALRecord("done", "ok")
		}
	}
}
