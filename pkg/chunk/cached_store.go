/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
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

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/compress"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juju/ratelimit"
	"github.com/prometheus/client_golang/prometheus"
)

const chunkSize = 1 << 26 // 64M
const pageSize = 1 << 16  // 64K
const SlowRequest = time.Second * time.Duration(10)

var (
	logger = utils.GetLogger("juicefs")
)

type pendingItem struct {
	key       string
	fpath     string    // full path of local file corresponding to the key
	ts        time.Time // timestamp when this item is added
	packed    bool      // wait for packed placement instead of legacy upload
	uploading atomic.Bool
}

// slice for read and remove
type rSlice struct {
	id     uint64
	length int
	store  *cachedStore

	// Small-file packing (RFC-2 Phase 2). Populated lazily on the first
	// ReadAt after we consult the registry. Three states:
	//   packLookupState == 0: not looked up yet
	//   packLookupState == 1: not packed (legacy path)
	//   packLookupState == 2: packed (packInfo is populated)
	packLookupState int32
	packInfo        PackedSlice
}

func sliceForRead(id uint64, length int, store *cachedStore) *rSlice {
	return &rSlice{id: id, length: length, store: store}
}

func (s *rSlice) blockSize(indx int) int {
	bsize := s.length - indx*s.store.conf.BlockSize
	if bsize > s.store.conf.BlockSize {
		bsize = s.store.conf.BlockSize
	}
	return bsize
}

func (s *rSlice) key(indx int) string {
	if s.store.conf.HashPrefix {
		return fmt.Sprintf("chunks/%02X/%v/%v_%v_%v", s.id%256, s.id/1000/1000, s.id, indx, s.blockSize(indx))
	}
	return fmt.Sprintf("chunks/%v/%v/%v_%v_%v", s.id/1000/1000, s.id/1000, s.id, indx, s.blockSize(indx))
}

// lookupPack returns (pack, true) if this slice is packed. The result is
// cached on the rSlice so repeated ReadAts don't hit the registry each
// time. Safe to call from multiple goroutines: the state transition uses
// atomic CAS.
//
// Only single-block slices (length <= BlockSize) can be packed by
// convention (see Phase 1b packer: only slices smaller than PackThreshold
// enter the packer, and PackThreshold < BlockSize). For larger slices
// this returns false immediately without touching the registry.
func (s *rSlice) lookupPack(ctx context.Context) (PackedSlice, bool) {
	if s.store.packerSet == nil {
		return PackedSlice{}, false
	}
	if s.length <= 0 || s.length > s.store.conf.BlockSize {
		return PackedSlice{}, false
	}
	state := atomic.LoadInt32(&s.packLookupState)
	if state == 1 {
		return PackedSlice{}, false
	}
	if state == 2 {
		return s.packInfo, true
	}
	p, ok := s.store.packerSet.LookupPackedSlice(ctx, s.id)
	if !ok {
		atomic.StoreInt32(&s.packLookupState, 1)
		return PackedSlice{}, false
	}
	// Sanity: registry says packed but the placement is impossible
	// (Size mismatches, PackId zero, offset+size overflow). Log and fall
	// back to legacy rather than reading garbage.
	if p.PackId == 0 || p.Size == 0 || p.PackSize == 0 ||
		uint64(p.Offset)+uint64(p.Size) > uint64(p.PackSize) ||
		int(p.Size) != s.length {
		logger.Warnf("packer: implausible PackedSlice for slice %d (length=%d): %+v; falling back to legacy",
			s.id, s.length, p)
		atomic.StoreInt32(&s.packLookupState, 1)
		return PackedSlice{}, false
	}
	s.packInfo = p
	atomic.StoreInt32(&s.packLookupState, 2)
	return p, true
}

// packKey returns the object-storage key of the packed object that
// contains this slice's payload. Must only be called after lookupPack
// returned true.
func (s *rSlice) packKey(p PackedSlice) string {
	return packObjectKey(p.PackId, p.PackSize, s.store.conf.HashPrefix)
}

// readPacked serves a Read for a packed slice.
//
// Pack objects are immutable (see RegisterPack in redis_pack.go: EEXIST if
// a packId is re-registered), so caching the entire pack object is
// always safe. This gives readers of neighbor slices in the same pack
// free hits with zero S3 GETs.
//
// Strategy:
//  1. Try bcache.load(packKey). Hit -> memcpy slice range and return.
//  2. Miss -> singleflight download of the WHOLE pack (dedup concurrent
//     readers of the same pack), cache it, then memcpy slice range.
//
// Called with p already clamped to at most packInfo.Size-boff bytes.
func (s *rSlice) readPacked(ctx context.Context, packInfo PackedSlice, p []byte, boff int) (int, error) {
	packKey := s.packKey(packInfo)
	off := int(packInfo.Offset) + boff
	packSize := int(packInfo.PackSize)

	// --- Fast path: pack already fully cached on local disk ---
	if s.store.conf.CacheEnabled() {
		if rc, err := s.store.bcache.load(packKey); err == nil {
			defer rc.Close()
			n, rerr := rc.ReadAt(p, int64(off))
			// ReadAt may return io.EOF alongside a full-length read when
			// the requested range ends exactly at EOF; that's fine.
			if rerr == nil || (rerr == io.EOF && n == len(p)) {
				s.store.cacheHits.Add(1)
				s.store.cacheHitBytes.Add(float64(n))
				// Even on a cache hit, opportunistically start prefetch
				// of the NEXT pack so a downstream sequential scan stays
				// hot. See maybePrefetchNextPack for the exact policy.
				s.store.maybePrefetchNextPack(packInfo.PackId)
				return n, nil
			}
			// Cache entry is short / corrupt -> force re-download.
			// (We do not remove it here; disk_cache's own checksum path
			// will evict on subsequent bad reads.)
		}
	}
	// --- Miss path: pull the whole pack, cache it, then slice. ---
	// singleflight-dedup by packKey: N goroutines wanting different
	// slices from the same pack all wait for one GET.
	block, err := s.store.group.Execute(packKey, func() (*Page, error) {
		pp := NewOffPage(packSize)
		if err := s.store.loadPackObject(ctx, packKey, pp); err != nil {
			pp.Release()
			return nil, err
		}
		if s.store.conf.CacheEnabled() && s.store.shouldCache(packSize) {
			// force=true: pack objects are expensive to re-fetch (a whole
			// pack per S3 GET), so if the disk cache pending queue is
			// full we prefer to block briefly rather than drop the page
			// and take a re-fetch on the next read.
			s.store.bcache.cache(packKey, pp, true, !s.store.conf.OSCache)
		}
		return pp, nil
	})
	if err != nil {
		return 0, err
	}
	defer block.Release()
	if off+len(p) > len(block.Data) {
		return 0, fmt.Errorf("pack %s truncated: want [%d,%d) got %d bytes",
			packKey, off, off+len(p), len(block.Data))
	}
	n := copy(p, block.Data[off:off+len(p)])
	// Prefetch the next pack after a real (miss-path) fetch too. This
	// covers the typical workload-optimized pattern: extract N small files
	// once (writes into N/32 packs) then read them all back in order.
	s.store.maybePrefetchNextPack(packInfo.PackId)
	return n, nil
}

func (s *rSlice) index(off int) int {
	return off / s.store.conf.BlockSize
}

func (s *rSlice) keys() []string {
	if s.length <= 0 {
		return nil
	}
	lastIndx := (s.length - 1) / s.store.conf.BlockSize
	keys := make([]string, lastIndx+1)
	for i := 0; i <= lastIndx; i++ {
		keys[i] = s.key(i)
	}
	return keys
}

func (s *rSlice) ReadAt(ctx context.Context, page *Page, off int) (n int, err error) {
	p := page.Data
	if len(p) == 0 {
		return 0, nil
	}
	if off >= s.length {
		return 0, io.EOF
	}

	indx := s.index(off)
	boff := off % s.store.conf.BlockSize
	blockSize := s.blockSize(indx)
	if boff+len(p) > blockSize {
		// read beyond current page
		var got int
		for got < len(p) {
			// aligned to current page
			l := min(len(p)-got, s.blockSize(s.index(off))-off%s.store.conf.BlockSize)
			pp := page.Slice(got, l)
			n, err = s.ReadAt(ctx, pp, off)
			pp.Release()
			if err != nil {
				return got + n, err
			}
			if n == 0 {
				return got, io.EOF
			}
			got += n
			off += n
		}
		return got, nil
	}

	key := s.key(indx)
	if s.store.conf.CacheEnabled() {
		start := time.Now()
		r, err := s.store.bcache.load(key)
		if err == nil {
			n, err = r.ReadAt(p, int64(boff))
			if !s.store.conf.OSCache {
				dropOSCache(r)
			}
			_ = r.Close()
			if err == nil {
				s.store.cacheHits.Add(1)
				s.store.cacheHitBytes.Add(float64(n))
				s.store.cacheReadHist.Observe(time.Since(start).Seconds())
				return n, nil
			}
			logger.Warnf("remove partial cached block %s: %d %s", key, n, err)
			s.store.bcache.remove(key, false)
		}
	}

	s.store.cacheMiss.Add(1)
	s.store.cacheMissBytes.Add(float64(len(p)))

	// Small-file packing (RFC-2 Phase 2 + optim #1): if this slice was
	// packed, serve it from the pack object. Pack objects are immutable
	// (a pack id is written exactly once by RegisterPack) so we can
	// aggressively cache the WHOLE pack. Subsequent reads of neighbor
	// slices in the same pack become local disk hits with zero S3 GETs.
	//
	// Two-tier strategy:
	//   1. Fast path: bcache.load(packKey). Hit -> memcpy slice range out.
	//   2. Miss path: load full pack via singleflight (dedup concurrent
	//      readers), cache to bcache, then memcpy slice range out.
	//
	// Fallback: if the pack read fails for any reason we return the
	// error; the caller will surface it. We DO NOT fall back to the
	// legacy per-slice object key here because with --pack-skip-legacy-
	// write that object may not exist.
	if packInfo, ok := s.lookupPack(ctx); ok {
		if boff >= int(packInfo.Size) {
			return 0, io.EOF
		}
		want := len(p)
		if boff+want > int(packInfo.Size) {
			want = int(packInfo.Size) - boff
		}
		return s.readPacked(ctx, packInfo, p[:want], boff)
	}

	if s.store.seekable &&
		(!s.store.conf.CacheEnabled() || (boff > 0 && len(p) <= blockSize/4)) {
		n, err = s.store.loadRange(ctx, key, page, boff)
		if err == nil || !errors.Is(err, errTryFullRead) {
			return n, err
		}
	}

	block, err := s.store.group.Execute(key, func() (*Page, error) {
		tmp := page
		if boff > 0 || len(p) < blockSize {
			tmp = NewOffPage(blockSize)
		} else {
			tmp.Acquire()
		}
		err = s.store.load(ctx, key, tmp, s.store.shouldCache(blockSize), false)
		return tmp, err
	})
	defer block.Release()
	if err != nil {
		return 0, err
	}
	if block != page {
		copy(p, block.Data[boff:])
	}
	return len(p), nil
}

func (s *rSlice) delete(indx int) error {
	key := s.key(indx)
	return s.store.delete(key)
}

func (s *rSlice) Remove() error {
	if s.length == 0 {
		// no block
		return nil
	}

	lastIndx := (s.length - 1) / s.store.conf.BlockSize
	for i := 0; i <= lastIndx; i++ {
		// there could be multiple clients try to remove the same chunk in the same time,
		// any of them should succeed if any blocks is removed
		key := s.key(i)
		s.store.removePending(key)
		s.store.bcache.remove(key, true)
	}

	var err error
	for i := 0; i <= lastIndx; i++ {
		if e := s.delete(i); e != nil {
			err = e
		}
	}
	return err
}

var pagePool = make(chan *Page, 128)

func allocPage(sz int) *Page {
	if sz != pageSize {
		return NewOffPage(sz)
	}
	select {
	case p := <-pagePool:
		return p
	default:
		return NewOffPage(pageSize)
	}
}

func freePage(p *Page) {
	if cap(p.Data) != pageSize {
		p.Release()
		return
	}
	select {
	case pagePool <- p:
	default:
		p.Release()
	}
}

// slice for write only
type wSlice struct {
	rSlice
	pages       [][]*Page
	uploaded    int
	errors      chan error
	uploadError error
	pendings    int
	writeback   bool
	tierID      uint8

	// Phase C: owner metadata for the pack-defer-meta-write path.
	// Populated by SetOwner (which the vfs writer calls right after
	// construction) and consumed by upload() when it hands the payload
	// to the packer. Zero when the caller doesn't opt in.
	ownerInode     uint64
	ownerIndx      uint32
	ownerChunkOff  uint32
	ownerMtimeUnix int64
	ownerMtimeNsec uint32
	ownerDelegated atomic.Bool
}

func sliceForWrite(id uint64, store *cachedStore, tierID uint8) *wSlice {
	return &wSlice{
		rSlice:    rSlice{id: id, length: 0, store: store},
		pages:     make([][]*Page, chunkSize/store.conf.BlockSize),
		errors:    make(chan error, chunkSize/store.conf.BlockSize),
		writeback: store.conf.Writeback,
		tierID:    tierID,
	}
}

func (s *wSlice) SetID(id uint64) {
	s.id = id
}

// SetOwner records the vfs-level location this slice belongs to. When set,
// the pack-defer-meta-write path in upload() will pass this along to the
// packer, and the caller (vfs commitThread) can skip its per-slice
// m.Write. See OwnerSetter in chunk.go.
func (s *wSlice) SetOwner(inode uint64, indx uint32, chunkOff uint32, mtimeUnix int64, mtimeNsec uint32) {
	s.ownerInode = inode
	s.ownerIndx = indx
	s.ownerChunkOff = chunkOff
	s.ownerMtimeUnix = mtimeUnix
	s.ownerMtimeNsec = mtimeNsec
}

// HasOwner reports whether SetOwner was called with a non-zero inode.
func (s *wSlice) HasOwner() bool {
	return s.ownerInode != 0
}

// MetaWriteDelegated reports whether AddSliceWithOwner accepted this slice.
// The vfs commit path uses this as the handoff confirmation before skipping
// the legacy per-slice metadata write.
func (s *wSlice) MetaWriteDelegated() bool {
	return s.ownerDelegated.Load()
}

func (s *wSlice) SetWriteback(enabled bool) {
	s.writeback = enabled
}

func (s *wSlice) packEligible(indx, blockLen int) bool {
	return s.store.packerSet != nil && !s.store.conf.PackReadOnly && s.writeback &&
		indx == 0 && s.length == blockLen && s.length > 0 &&
		s.length <= s.store.conf.PackThreshold && s.length <= s.store.conf.BlockSize
}

func (s *wSlice) WriteAt(p []byte, off int64) (n int, err error) {
	if int(off)+len(p) > chunkSize {
		return 0, fmt.Errorf("write out of chunk boundary: %d > %d", int(off)+len(p), chunkSize)
	}
	if off < int64(s.uploaded) {
		return 0, fmt.Errorf("Cannot overwrite uploaded block: %d < %d", off, s.uploaded)
	}

	// Fill previous blocks with zeros
	if s.length < int(off) {
		zeros := make([]byte, int(off)-s.length)
		_, _ = s.WriteAt(zeros, int64(s.length))
	}

	for n < len(p) {
		indx := s.index(int(off) + n)
		boff := (int(off) + n) % s.store.conf.BlockSize
		var bs = pageSize
		if indx > 0 || bs > s.store.conf.BlockSize {
			bs = s.store.conf.BlockSize
		}
		bi := boff / bs
		bo := boff % bs
		var page *Page
		if bi < len(s.pages[indx]) {
			page = s.pages[indx][bi]
		} else {
			page = allocPage(bs)
			page.Data = page.Data[:0]
			s.pages[indx] = append(s.pages[indx], page)
		}
		left := len(p) - n
		if bo+left > bs {
			page.Data = page.Data[:bs]
		} else if len(page.Data) < bo+left {
			page.Data = page.Data[:bo+left]
		}
		n += copy(page.Data[bo:], p[n:])
	}
	if int(off)+n > s.length {
		s.length = int(off) + n
	}
	return n, nil
}

func (store *cachedStore) put(ctx context.Context, key string, p *Page) error {
	if store.upLimit != nil {
		store.upLimit.Wait(int64(len(p.Data)))
	}
	p.Acquire()
	var (
		reqID string
		sc    = object.DefaultStorageClass
	)
	return utils.WithTimeout(ctx, func(ctx context.Context) error {
		defer p.Release()
		st := time.Now()
		err := store.storage.Put(ctx, key, bytes.NewReader(p.Data), object.WithRequestID(&reqID), object.WithStorageClass(&sc))
		used := time.Since(st)
		logRequest("PUT", key, "", reqID, err, used)
		store.objectDataBytes.WithLabelValues("PUT", sc).Add(float64(len(p.Data)))
		store.objectReqsHistogram.WithLabelValues("PUT", sc).Observe(used.Seconds())
		if err != nil {
			store.objectReqErrors.Add(1)
		}
		return err
	}, store.conf.PutTimeout)
}

func (store *cachedStore) delete(key string) error {
	st := time.Now()
	var reqID string
	err := utils.WithTimeout(context.TODO(), func(ctx context.Context) error {
		return store.storage.Delete(ctx, key, object.WithRequestID(&reqID))
	}, store.conf.PutTimeout)
	used := time.Since(st)
	if err != nil && (strings.Contains(err.Error(), "NoSuchKey") ||
		strings.Contains(err.Error(), "not found") ||
		strings.Contains(err.Error(), "No such file")) {
		err = nil
	}
	logRequest("DELETE", key, "", reqID, err, used)
	store.objectReqsHistogram.WithLabelValues("DELETE", "").Observe(used.Seconds())
	if err != nil {
		store.objectReqErrors.Add(1)
	}
	return err
}

func (store *cachedStore) upload(ctx context.Context, key string, block *Page, s *wSlice) error {
	sync := s != nil
	blen := len(block.Data)
	bufSize := store.compressor.CompressBound(blen)
	cacheBlock := sync && (blen < store.conf.BlockSize || store.conf.CacheLargeWrite)
	var buf *Page
	if bufSize > blen || cacheBlock {
		if bufSize < blen {
			bufSize = blen
		}
		buf = NewOffPage(bufSize)
	} else {
		buf = block
		buf.Acquire()
	}
	defer buf.Release()
	if cacheBlock {
		// block will be freed after written into disk
		store.bcache.cache(key, block, false, false)
	}
	n, err := store.compressor.Compress(buf.Data, block.Data)
	block.Release()
	if err != nil {
		return fmt.Errorf("Compress block key %s: %s", key, err)
	}
	buf.Data = buf.Data[:n]

	try, max := 0, 3
	if sync {
		max = store.conf.MaxRetries + 1
	}
	for ; try < max; try++ {
		time.Sleep(time.Second * time.Duration(try*try))
		if s != nil && s.uploadError != nil {
			err = fmt.Errorf("(cancelled) upload block %s: %s (after %d tries)", key, err, try)
			break
		}
		if err = store.put(ctx, key, buf); err == nil {
			break
		}
		logger.Debugf("Upload %s: %s (try %d)", key, err, try+1)
	}
	if err != nil && try >= max {
		err = fmt.Errorf("(max tries) upload block %s: %s (after %d tries)", key, err, try)
	}
	return err
}

func (s *wSlice) upload(indx int) {
	blen := s.blockSize(indx)
	key := s.key(indx)
	pages := s.pages[indx]
	s.pages[indx] = nil
	s.pendings++

	go func() {
		var block *Page
		var off int
		if len(pages) == 1 {
			block = pages[0]
			off = len(block.Data)
		} else {
			block = NewOffPage(blen)
			for _, b := range pages {
				off += copy(block.Data[off:], b.Data)
				freePage(b)
			}
		}
		if off != blen {
			panic(fmt.Sprintf("block length does not match: %v != %v", off, blen))
		}
		ctx := context.WithValue(context.Background(), object.TierKey{}, s.tierID)
		// --- Small-file packing (RFC-2 Phase 1b, double-write) ---
		// If packing is enabled and this slice fits, snapshot the payload
		// NOW (before stage runs and possibly releases the block on failure)
		// so we can hand a copy to the packer after the legacy upload path
		// succeeds. We intentionally add to the packer AFTER the legacy path
		// has committed staging so a packer failure never affects durability.
		var packPayload []byte
		if s.packEligible(indx, blen) {
			packPayload = make([]byte, blen)
			copy(packPayload, block.Data)
		}
		if s.writeback && blen < s.store.conf.WritebackThresholdSize {
			stagingPath := "unknown"
			stageFailed := false
			block.Acquire()
			err := utils.WithTimeout(context.TODO(), func(context.Context) (err error) { // In case it hangs for more than 5 minutes(see fileWriter.flush), fallback to uploading directly to avoid `EIO`
				defer block.Release()
				stagingPath, err = s.store.bcache.stage(key, block.Data, s.tierID)
				if err == nil && stageFailed { // upload thread already marked me as failed because of timeout
					_ = s.store.bcache.removeStage(key)
				}
				return err
			}, s.store.conf.PutTimeout)
			if err != nil {
				stageFailed = true
				if !errors.Is(err, errStageConcurrency) {
					s.store.stageBlockErrors.Add(1)
					logger.Warnf("write %s to disk: %s, upload it directly", key, err)
				}
			} else {
				s.errors <- nil
				// Small-file packing (Phase 1b/2): hand a payload copy to
				// the packer *after* staging has succeeded and the caller
				// has been notified. Any error here does not affect
				// durability; the legacy per-slice object path continues
				// normally.
				willPack := false
				if packPayload != nil {
					var perr error
					if s.HasOwner() && s.store.conf.PackDeferMetaWrite {
						// Phase C path: pass owner metadata so the packer
						// can commit m.Write in a batched pipeline at flush
						// time. Also lets the caller (commitThread) skip
						// its own m.Write for this slice — see
						// pkg/vfs/writer.go.
						perr = s.store.packerSet.AddSliceWithOwner(s.id, s.tierID, packPayload,
							SliceOwner{
								Inode:     s.ownerInode,
								Indx:      s.ownerIndx,
								Off:       s.ownerChunkOff,
								MtimeUnix: s.ownerMtimeUnix,
								MtimeNsec: s.ownerMtimeNsec,
							})
						if perr == nil {
							s.ownerDelegated.Store(true)
						}
					} else {
						perr = s.store.packerSet.AddSlice(s.id, s.tierID, packPayload)
					}
					if perr != nil {
						logger.Debugf("packer: AddSlice(%d) skipped: %s", s.id, perr)
					} else {
						willPack = true
					}
				}
				// Phase 2 optimization: if the caller opted in to
				// PackSkipLegacyWrite AND the packer accepted this slice,
				// skip the legacy per-slice PUT entirely. Data is safe
				// because it is still on-disk in the stage area and will
				// remain there until the pack finishes uploading. NOTE:
				if willPack && s.store.conf.PackSkipLegacyWrite {
					block.Release()
					// Keep the stage on disk and in the delayed queue until
					// the packed placement is visible. The staging uploader
					// never falls back to a legacy PUT in skip-legacy mode.
					s.store.addDelayedStaging(key, stagingPath, time.Now(), false, true)
					return
				}
				if s.store.conf.UploadDelay == 0 && s.store.canUpload() {
					select {
					case s.store.currentUpload <- struct{}{}:
						defer func() { <-s.store.currentUpload }()
						if err = s.store.upload(ctx, key, block, nil); err == nil {
							s.store.bcache.uploaded(key, blen)
							if err := s.store.bcache.removeStage(key); err != nil {
								logger.Warnf("failed to remove stage %s in upload", stagingPath)
							}
						} else { // add to delay list and wait for later scanning
							s.store.addDelayedStaging(key, stagingPath, time.Now(), false, false)
						}
						return
					default:
					}
				}
				block.Release()
				s.store.addDelayedStaging(key, stagingPath, time.Now(), false, false)
				return
			}
		}
		s.store.currentUpload <- struct{}{}
		defer func() { <-s.store.currentUpload }()
		s.errors <- s.store.upload(ctx, key, block, s)
	}()
}

func (s *wSlice) ID() uint64 {
	return s.id
}

func (s *wSlice) Len() int {
	return s.length
}

func (s *wSlice) FlushTo(offset int) error {
	if offset < s.uploaded {
		panic(fmt.Sprintf("Invalid offset: %d < %d", offset, s.uploaded))
	}
	for i, block := range s.pages {
		start := i * s.store.conf.BlockSize
		end := start + s.store.conf.BlockSize
		if start >= s.uploaded && end <= offset {
			if block != nil {
				s.upload(i)
			}
			s.uploaded = end
		}
	}

	return nil
}

func (s *wSlice) InlinePayload(length int) ([]byte, error) {
	if s.length != length {
		return nil, fmt.Errorf("Length mismatch: %v != %v", s.length, length)
	}
	if length <= 0 {
		return nil, fmt.Errorf("inline payload length must be positive: %d", length)
	}
	if s.uploaded > 0 || s.pendings > 0 {
		return nil, fmt.Errorf("slice %d already has uploaded/pending blocks", s.id)
	}
	out := make([]byte, length)
	written := 0
	for i, pages := range s.pages {
		start := i * s.store.conf.BlockSize
		if start >= length {
			break
		}
		pos := start
		for _, p := range pages {
			if p == nil || len(p.Data) == 0 {
				continue
			}
			n := copy(out[pos:], p.Data)
			pos += n
			written += n
			if pos >= length {
				break
			}
		}
	}
	if written == 0 {
		return nil, fmt.Errorf("slice %d has no buffered payload", s.id)
	}
	return out, nil
}

func (s *wSlice) Finish(length int) error {
	if s.length != length {
		return fmt.Errorf("Length mismatch: %v != %v", s.length, length)
	}

	n := (length-1)/s.store.conf.BlockSize + 1
	if err := s.FlushTo(n * s.store.conf.BlockSize); err != nil {
		return err
	}
	for i := 0; i < s.pendings; i++ {
		if err := <-s.errors; err != nil {
			s.uploadError = err
			return err
		}
	}
	return nil
}

func (s *wSlice) Abort() {
	for i := range s.pages {
		for _, b := range s.pages[i] {
			freePage(b)
		}
		s.pages[i] = nil
	}
	// delete uploaded blocks
	s.length = s.uploaded
	_ = s.Remove()
}

// Config contains options for cachedStore
type Config struct {
	CacheDir               string
	CacheMode              os.FileMode
	CacheSize              uint64
	CacheItems             int64
	CacheChecksum          string
	CacheEviction          string
	CacheScanInterval      time.Duration
	CacheExpire            time.Duration
	OSCache                bool
	FreeSpace              float32
	AutoCreate             bool
	Compress               string
	MaxUpload              int
	MaxDownload            int
	MaxStageWrite          int
	MaxRetries             int
	UploadLimit            int64 // bytes per second
	DownloadLimit          int64 // bytes per second
	Writeback              bool
	WritebackThresholdSize int
	UploadDelay            time.Duration
	UploadHours            string
	HashPrefix             bool
	BlockSize              int
	GetTimeout             time.Duration
	PutTimeout             time.Duration
	CacheFullBlock         bool
	CacheLargeWrite        bool
	BufferSize             uint64
	Readahead              int
	Prefetch               int

	// --- Small-file packing (RFC-2, Phase 1) ---
	// PackSmallFiles enables packing multiple small slice payloads into a
	// single object-storage PUT. When false, all fields below are ignored.
	PackSmallFiles bool
	// PackThreshold: slices strictly larger than this are NOT packed and go
	// through the normal per-slice upload path. Default: 256 KiB.
	PackThreshold int
	// PackSize: target size in bytes for one packed object. When a packer's
	// buffer plus the next slice would exceed this, the packer flushes.
	// Default: 4 MiB (same as BlockSize).
	PackSize int
	// PackMaxWait: maximum time a packer holds slices before force-flushing.
	// Default: 10 seconds (same as UploadDelay).
	PackMaxWait time.Duration
	// PackMaxEntries: hard cap on how many slices one packed object can hold.
	// Default: 128.
	PackMaxEntries int

	// PackMinPayload: RFC-3 Phase C follow-up. When >0, the packer
	// flushes as soon as the buffered payload total reaches this many
	// bytes, even if PackSize / PackMaxEntries / PackMaxWait would
	// otherwise not trigger yet. Useful for latency-sensitive
	// sequential workloads (npm install, tar extract) where a client's
	// next read follows close by only a few ms.
	//
	// Default: 0 (behaviour identical to pre-Phase-C: wait for size/
	// count/age). Typical values: 64 KiB - 256 KiB.
	PackMinPayload int

	// PackSkipLegacyWrite: when true, small slices that qualify for
	// packing DO NOT get written as legacy per-slice objects. Only the
	// packed object is produced.
	//
	// This is an OPTIONAL Phase 2 optimization; the default (false)
	// keeps the double-write behavior from Phase 1b so a bug in the
	// packer or reader never affects data recovery. Enabling it saves
	// ~1x object-storage put volume for small files but relies on the
	// pack read path being fully correct.
	//
	// Recommended: leave off until Phase 3 (GC + fsck) is available.
	PackSkipLegacyWrite bool

	// PackDeferMetaWrite (Phase C): fold the per-slice `m.Write` metadata
	// commit into the packer's flush. When enabled, wSlice.upload of a
	// pack-eligible small slice calls AddSliceWithOwner (passing inode/
	// indx/off/mtime along with the payload), and the caller-side
	// commitThread skips its own m.Write. At pack-flush time the
	// packerSet issues one pipelined WriteBatch to the registry for the
	// whole pack, which is typically 10-30 slices from 10-30 different
	// inodes coming out of a build/install-style workload.
	//
	// This is what lets `npm install` fall below ~1.5s: it converts N
	// serialized Redis txns into 1 pipelined batch.
	//
	// Off by default because the failure window widens: if the mount
	// process crashes between "slice buffered" and "pack + BatchWrite
	// committed", the inode's chunk list is missing until the next scan
	// (Phase 3 GC/fsck). Callers should enable this together with
	// --pack-skip-legacy-write so the intent is explicit.
	PackDeferMetaWrite bool

	// PackLocalWAL: persist owner-tagged pack-defer writes to the local
	// cache before the packer takes responsibility for metadata. This
	// closes the process-crash window for PackDeferMetaWrite as long as
	// the cache directory survives the restart.
	PackLocalWAL bool
	PackWALDir   string

	// PackReadOnly: set by SelfCheck when packing is enabled but
	// writeback is off. Turns the packer into a read-only lookup
	// service: LookupPackedSlice still works (so reads of previously
	// packed objects succeed) but AddSlice always returns "not packed"
	// so writers fall through to the legacy per-slice path. This makes
	// mounting an already-populated pack volume without writeback
	// actually usable (e.g. workload-optimized startup reading a warm cache).
	PackReadOnly bool

	// TinyInlineThreshold stores single-slice files up to this size directly
	// in the metadata engine when the engine advertises InlineSliceStore.
	// This bypasses object PUT and pack latency for the smallest npm/git
	// files. Default: 0 (disabled).
	TinyInlineThreshold int
}

func (c *Config) SelfCheck(uuid string) {
	if !c.CacheEnabled() {
		if c.Writeback || c.Prefetch > 0 {
			logger.Warnf("cache-size is 0, writeback and prefetch will be disabled")
			c.Writeback = false
			c.Prefetch = 0
		}
		c.CacheDir = "memory"
	}
	if c.MaxUpload <= 0 {
		logger.Warnf("max-uploads should be greater than 0, set it to 1")
		c.MaxUpload = 1
	}
	if c.UploadLimit > 0 && int64(c.MaxUpload*c.BlockSize) > c.UploadLimit*int64(c.GetTimeout/time.Second)/2 {
		logger.Warnf("max-upload %d may exceed bandwidth limit (bw: %d Mbps)", c.MaxUpload, (c.UploadLimit*8)>>20)
	}
	if c.MaxDownload <= 0 {
		logger.Warnf("max-downloads should be greater than 0, set it to 200")
		c.MaxDownload = 200
	}
	if c.DownloadLimit > 0 && int64(c.MaxDownload*c.BlockSize) > c.DownloadLimit*int64(c.GetTimeout/time.Second)/2 {
		logger.Warnf("max-download %d may exceed bandwidth limit (bw: %d Mbps)", c.MaxDownload, (c.DownloadLimit*8)>>20)
	}
	if c.BufferSize <= 32<<20 {
		logger.Warnf("buffer-size is too small, setting it to 32 MiB")
		c.BufferSize = 32 << 20
	}
	if c.CacheDir != "memory" {
		ds := utils.SplitDir(c.CacheDir)
		for i := range ds {
			ds[i] = filepath.Join(ds[i], uuid)
		}
		c.CacheDir = strings.Join(ds, string(os.PathListSeparator))
		if cs := []string{CsNone, CsFull, CsShrink, CsExtend}; !utils.StringContains(cs, c.CacheChecksum) {
			logger.Warnf("verify-cache-checksum should be one of %v", cs)
			c.CacheChecksum = CsExtend
		}
	} else if c.Writeback {
		logger.Warnf("writeback is not supported in memory cache mode")
		c.Writeback = false
	}
	if c.Writeback {
		if !c.CacheFullBlock {
			logger.Warnf("cache-partial-only is ineffective for stage blocks with writeback enabled")
		}
		if c.WritebackThresholdSize == 0 {
			c.WritebackThresholdSize = c.BlockSize + 1
		}
	} else {
		if c.UploadDelay > 0 || c.UploadHours != "" {
			logger.Warnf("delayed upload is disabled in non-writeback mode")
			c.UploadDelay = 0
			c.UploadHours = ""
		}
	}
	if _, _, err := c.parseHours(); err != nil {
		logger.Warnf("invalid value (%s) for upload-hours: %s", c.UploadHours, err)
		c.UploadHours = ""
	}
	if c.CacheEviction == "" {
		c.CacheEviction = Eviction2Random
	} else if c.CacheEviction != Eviction2Random && c.CacheEviction != EvictionNone && c.CacheEviction != EvictionLRU {
		logger.Warnf("cache-eviction should be one of [%s, %s, %s]", EvictionNone, Eviction2Random, EvictionLRU)
		c.CacheEviction = Eviction2Random
	}
	if c.CacheDir == "memory" && c.CacheEviction == EvictionLRU {
		logger.Warnf("LRU eviction is not supported in memory cache mode yet, setting it to 2-random")
		c.CacheEviction = Eviction2Random
	}
	if c.CacheExpire > 0 && c.CacheExpire < time.Second {
		logger.Warnf("cache-expire it too short, setting it to 1 second")
		c.CacheExpire = time.Second
	}

	// Small-file packing sanity (RFC-2, Phase 1).
	if c.PackSmallFiles {
		if c.PackThreshold <= 0 {
			c.PackThreshold = 256 << 10 // 256 KiB
		}
		if c.PackSize <= 0 {
			c.PackSize = c.BlockSize // default to block size (4 MiB typical)
		}
		if c.PackThreshold >= c.PackSize {
			logger.Warnf("pack-threshold (%d) must be smaller than pack-size (%d); disabling packing", c.PackThreshold, c.PackSize)
			c.PackSmallFiles = false
		}
		if c.PackMaxWait <= 0 {
			c.PackMaxWait = 10 * time.Second
		}
		if c.PackMaxEntries <= 0 {
			c.PackMaxEntries = 128
		}
		if c.PackLocalWAL {
			if !c.PackDeferMetaWrite {
				logger.Warnf("pack-local-wal requires pack-defer-meta-write; disabling local WAL")
				c.PackLocalWAL = false
			} else if c.PackWALDir == "" {
				c.PackWALDir = filepath.Join(utils.SplitDir(c.CacheDir)[0], "pack-wal")
			}
		}
		// Packing depends on writeback semantics for the WRITE path (we
		// reuse the staging area for durability across a client restart
		// before flush). For the READ path — i.e. mounting a volume that
		// already has packed objects and just wants to read them back —
		// writeback is NOT required: rSlice.readPacked only needs the
		// LookupPackedSlice registry, not any staging state.
		//
		// So instead of hard-disabling PackSmallFiles when writeback is
		// off, we keep it on (so read-side pack lookup works) and set
		// PackReadOnly to signal the packer to refuse new writes. This
		// makes "read-only sandbox mount" — the common workload-optimized
		// spawn pattern — actually work.
		if !c.Writeback {
			logger.Warnf("pack-small-files without writeback: read-only pack mode " +
				"(reads OK, writes go through legacy per-slice objects)")
			c.PackReadOnly = true
		} else if c.CacheDir == "memory" {
			logger.Warnf("pack-small-files requires an on-disk cache-dir; disabling packing")
			c.PackSmallFiles = false
		}
	}
}

func (c *Config) parseHours() (start, end int, err error) {
	if c.UploadHours == "" {
		return
	}
	split := ","
	if strings.Contains(c.UploadHours, "-") {
		split = "-"
	}
	ps := strings.Split(c.UploadHours, split)
	if len(ps) != 2 {
		err = errors.New("unexpected number of fields")
		return
	}
	if start, err = strconv.Atoi(ps[0]); err != nil {
		return
	}
	if end, err = strconv.Atoi(ps[1]); err != nil {
		return
	}
	if start < 0 || start > 23 || end < 0 || end > 23 {
		err = errors.New("invalid hour number")
	}
	return
}

func (c *Config) CacheEnabled() bool {
	return c.CacheSize > 0
}

type cachedStore struct {
	storage         object.ObjectStorage
	bcache          CacheManager
	fetcher         *prefetcher
	conf            Config
	group           *Controller
	currentUpload   chan struct{}
	currentDownload chan struct{}
	pendingCh       chan *pendingItem
	pendingKeys     map[string]*pendingItem
	pendingMutex    sync.Mutex
	startHour       int
	endHour         int
	compressor      compress.Compressor
	seekable        bool
	upLimit         *ratelimit.Bucket
	downLimit       *ratelimit.Bucket

	cacheHits           prometheus.Counter
	cacheMiss           prometheus.Counter
	cacheHitBytes       prometheus.Counter
	cacheMissBytes      prometheus.Counter
	cacheReadHist       prometheus.Histogram
	objectReqsHistogram *prometheus.HistogramVec
	objectReqErrors     prometheus.Counter
	objectDataBytes     *prometheus.CounterVec
	stageBlockDelay     prometheus.Counter
	stageBlockErrors    prometheus.Counter

	// packerSet is the small-file packing hub (RFC-2, Phase 1b). Set to
	// non-nil only when packing is enabled AND SetPackedSliceRegistry has
	// been called with a real registry. See wSlice.upload for how the
	// packer is consulted.
	packerSet *packerSet

	// Read-ahead state for packed slices (RFC-2 Phase 5, optim #3).
	// packPrefetchLastId tracks the highest pack id we already asked to
	// prefetch so we don't re-enqueue the same key repeatedly. Access
	// via atomic ops only.
	packPrefetchLastId atomic.Uint64
	// packPrefetchCtx / packPrefetchCancel let StopPacker cancel any
	// in-flight prefetch. Never nil once cachedStore is constructed.
	packPrefetchCtx    context.Context
	packPrefetchCancel context.CancelFunc
	// packPrefetchWG tracks live prefetch goroutines so StopPacker can
	// wait for them to unwind before allowing the process to remove the
	// cache dir (matters in tests; production stores are long-lived).
	packPrefetchWG       sync.WaitGroup
	packPrefetchMu       sync.Mutex
	packPrefetchStopping bool
}

func logRequest(typeStr, key, param, reqID string, err error, used time.Duration) {
	if used > SlowRequest {
		logger.Warnf("slow request: %s %s %s(req_id: %q, err: %v, cost: %s)", typeStr, key, param, reqID, err, used)
	} else {
		logger.Debugf("%s %s %s(req_id: %q, err: %v, cost: %s)", typeStr, key, param, reqID, err, used)
	}
}

var errTryFullRead = errors.New("try full read")

func (store *cachedStore) loadRange(ctx context.Context, key string, page *Page, off int) (n int, err error) {
	p := page.Data
	fullPage, err := store.group.TryPiggyback(key)
	if fullPage != nil {
		defer fullPage.Release()
		if err == nil { // piggybacked a full read
			n = copy(p, fullPage.Data[off:])
			return n, nil
		}
	}

	store.currentDownload <- struct{}{}
	defer func() { <-store.currentDownload }()
	if store.downLimit != nil {
		store.downLimit.Wait(int64(len(p)))
	}

	start := time.Now()
	var (
		reqID string
		sc    = object.DefaultStorageClass
	)
	page.Acquire()
	err = utils.WithTimeout(ctx, func(cCtx context.Context) error {
		defer page.Release()
		in, err := store.storage.Get(cCtx, key, int64(off), int64(len(p)), object.WithRequestID(&reqID), object.WithStorageClass(&sc))
		if err == nil {
			n, err = io.ReadFull(in, p)
			_ = in.Close()
		}
		return err
	}, store.conf.GetTimeout)

	used := time.Since(start)
	logRequest("GET", key, fmt.Sprintf("RANGE(%d,%d) ", off, len(p)), reqID, err, used)
	if errors.Is(err, context.Canceled) {
		return 0, err
	}
	store.objectDataBytes.WithLabelValues("GET", sc).Add(float64(n))
	store.objectReqsHistogram.WithLabelValues("GET", sc).Observe(used.Seconds())
	if err == nil {
		store.fetcher.fetch(key)
		return n, nil
	}
	store.objectReqErrors.Add(1)
	// fall back to full read
	return 0, errTryFullRead
}

func (store *cachedStore) load(ctx context.Context, key string, page *Page, cache bool, forceCache bool) (err error) {
	defer func() {
		e := recover()
		if e != nil {
			err = fmt.Errorf("recovered from %s", e)
		}
	}()
	store.currentDownload <- struct{}{}
	defer func() { <-store.currentDownload }()
	needed := store.compressor.CompressBound(len(page.Data))
	compressed := needed > len(page.Data)
	// we don't know the actual size for compressed block
	if store.downLimit != nil && !compressed {
		store.downLimit.Wait(int64(len(page.Data)))
	}
	var (
		in    io.ReadCloser
		n     int
		p     *Page
		reqID string
		sc    = object.DefaultStorageClass
		start = time.Now()
	)
	if compressed {
		c := NewOffPage(needed)
		defer c.Release()
		p = c
	} else {
		p = page
	}
	p.Acquire()
	err = utils.WithTimeout(ctx, func(cCtx context.Context) error {
		defer p.Release()
		// it will be retried in the upper layer.
		in, err = store.storage.Get(cCtx, key, 0, -1, object.WithRequestID(&reqID), object.WithStorageClass(&sc))
		if err == nil {
			n, err = io.ReadFull(in, p.Data)
			_ = in.Close()
		}
		if compressed && err == io.ErrUnexpectedEOF {
			err = nil
		}
		return err
	}, store.conf.GetTimeout)
	if errors.Is(err, context.Canceled) {
		return err
	}
	used := time.Since(start)
	logRequest("GET", key, "", reqID, err, used)
	if store.downLimit != nil && compressed {
		store.downLimit.Wait(int64(n))
	}
	store.objectDataBytes.WithLabelValues("GET", sc).Add(float64(n))
	store.objectReqsHistogram.WithLabelValues("GET", sc).Observe(used.Seconds())
	if err != nil {
		store.objectReqErrors.Add(1)
		return fmt.Errorf("get %s: %s", key, err)
	}
	if compressed {
		n, err = store.compressor.Decompress(page.Data, p.Data[:n])
	}
	if err != nil || n < len(page.Data) {
		return fmt.Errorf("read %s fully: %v (%d < %d) after %s", key, err, n, len(page.Data), used)
	}
	if cache {
		store.bcache.cache(key, page, forceCache, !store.conf.OSCache)
	}
	return nil
}

// NewCachedStore create a cached store.
func NewCachedStore(storage object.ObjectStorage, config Config, reg prometheus.Registerer) ChunkStore {
	compressor := compress.NewCompressor(config.Compress)
	if compressor == nil {
		logger.Fatalf("unknown compress algorithm: %s", config.Compress)
	}
	if config.MaxRetries == 0 {
		config.MaxRetries = 10
	}
	if config.GetTimeout == 0 {
		config.GetTimeout = time.Second * 60
	}
	if config.PutTimeout == 0 {
		config.PutTimeout = time.Second * 60
	}
	store := &cachedStore{
		storage:         storage,
		conf:            config,
		currentUpload:   make(chan struct{}, config.MaxUpload),
		currentDownload: make(chan struct{}, config.MaxDownload),
		compressor:      compressor,
		seekable:        compressor.CompressBound(0) == 0,
		pendingCh:       make(chan *pendingItem, 100*config.MaxUpload),
		pendingKeys:     make(map[string]*pendingItem),
		group:           NewController(),
	}
	store.packPrefetchCtx, store.packPrefetchCancel = context.WithCancel(context.Background())
	if config.UploadLimit > 0 {
		// there are overheads coming from HTTP/TCP/IP
		store.upLimit = ratelimit.NewBucketWithRate(float64(config.UploadLimit)*0.85, config.UploadLimit/10)
	}
	if config.DownloadLimit > 0 {
		store.downLimit = ratelimit.NewBucketWithRate(float64(config.DownloadLimit)*0.85, config.DownloadLimit/10)
	}
	store.initMetrics()
	if store.conf.Writeback {
		store.startHour, store.endHour, _ = config.parseHours()
		if store.startHour != store.endHour {
			logger.Infof("background upload at %d:00 ~ %d:00", store.startHour, store.endHour)
		}
	}
	store.bcache = newCacheManager(&config, reg, func(key, fpath string, force bool) bool {
		if fi, err := os.Stat(fpath); err == nil {
			// A recovered staging file has no in-memory pack intent. Uploading
			// the legacy object is the conservative fallback; a later pack
			// registration may make it redundant but never unsafe.
			return store.addDelayedStaging(key, fpath, fi.ModTime(), force, false)
		} else {
			logger.Warnf("Stat staging block %s: %s", fpath, err)
			return false
		}
	})

	go func() {
		for {
			if store.bcache.isEmpty() {
				logger.Warn("cache store is empty, use memory cache")
				config.CacheSize = 100 << 20
				config.CacheDir = "memory"
				store.bcache = newMemStore(&config, store.bcache.getMetrics())
			}
			time.Sleep(time.Second)
		}
	}()

	if !config.CacheEnabled() {
		config.Prefetch = 0 // disable prefetch if cache is disabled
	}
	store.fetcher = newPrefetcher(config.Prefetch, func(key string) {
		size := parseObjOrigSize(key)
		if size == 0 || size > store.conf.BlockSize {
			return
		}
		p := NewOffPage(size)
		defer p.Release()
		block, err := store.group.Execute(key, func() (*Page, error) { // dedup requests with full read
			p.Acquire()
			err := store.load(context.TODO(), key, p, false, false) // delay writing cache until singleflight ends to prevent blocking waiters
			return p, err
		})
		defer block.Release()
		if err == nil && block == p {
			store.bcache.cache(key, block, true, !store.conf.OSCache)
		}
	})

	if store.conf.Writeback {
		for i := 0; i < store.conf.MaxUpload; i++ {
			go store.uploader()
		}
		interval := time.Minute
		if d := store.conf.UploadDelay; d > 0 {
			if d < time.Minute {
				interval = d
				logger.Warnf("delay uploading by %s (this value is too small, and is not recommended)", d)
			} else {
				logger.Infof("delay uploading by %s", d)
			}
		}
		go func() {
			for {
				time.Sleep(interval)
				store.scanDelayedStaging()
			}
		}()
	}
	store.regMetrics(reg)
	return store
}

func (store *cachedStore) initMetrics() {
	store.cacheHits = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_hits",
		Help: "read from cached block",
	})
	store.cacheMiss = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_miss",
		Help: "missed read from cached block",
	})
	store.cacheHitBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_hit_bytes",
		Help: "read bytes from cached block",
	})
	store.cacheMissBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_miss_bytes",
		Help: "missed bytes from cached block",
	})
	store.cacheReadHist = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "blockcache_read_hist_seconds",
		Help:    "read cached block latency distribution",
		Buckets: prometheus.ExponentialBuckets(0.00001, 2, 20),
	})
	store.objectReqsHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "object_request_durations_histogram_seconds",
		Help:    "Object requests latency distributions.",
		Buckets: prometheus.ExponentialBuckets(0.01, 1.5, 25),
	}, []string{"method", "storage_class"})
	store.objectReqErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "object_request_errors",
		Help: "failed requests to object store",
	})
	store.objectDataBytes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "object_request_data_bytes",
		Help: "Object requests size in bytes.",
	}, []string{"method", "storage_class"})
	store.stageBlockDelay = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "staging_block_delay_seconds",
		Help: "Total seconds of delay for staging blocks",
	})
	store.stageBlockErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "staging_block_errors",
		Help: "Total errors when staging blocks",
	})
}

func (store *cachedStore) regMetrics(reg prometheus.Registerer) {
	if reg == nil {
		return
	}
	reg.MustRegister(store.cacheHits)
	reg.MustRegister(store.cacheHitBytes)
	reg.MustRegister(store.cacheMiss)
	reg.MustRegister(store.cacheMissBytes)
	reg.MustRegister(store.cacheReadHist)
	reg.MustRegister(store.objectReqsHistogram)
	reg.MustRegister(store.objectReqErrors)
	reg.MustRegister(store.objectDataBytes)
	reg.MustRegister(store.stageBlockDelay)
	reg.MustRegister(store.stageBlockErrors)
	reg.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "blockcache_blocks",
			Help: "number of cached blocks",
		},
		func() float64 {
			cnt, _ := store.bcache.stats()
			return float64(cnt)
		}))
	reg.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "blockcache_bytes",
			Help: "number of cached bytes",
		},
		func() float64 {
			_, used := store.bcache.stats()
			return float64(used)
		}))
	reg.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "object_request_uploading",
			Help: "number of uploading requests",
		},
		func() float64 {
			return float64(len(store.currentUpload))
		}))
}

func (store *cachedStore) shouldCache(size int) bool {
	return store.conf.CacheFullBlock || size < store.conf.BlockSize
}

// loadPackObject downloads a whole pack object (packs/... key) into page.
// Pack objects are never compressed (packer writes raw bytes) so this is
// a straight GET+ReadFull. It respects download concurrency and rate
// limiting like other GETs. On success page.Data is fully populated.
func (store *cachedStore) loadPackObject(ctx context.Context, key string, page *Page) (err error) {
	defer func() {
		if e := recover(); e != nil {
			err = fmt.Errorf("recovered from %s", e)
		}
	}()
	store.currentDownload <- struct{}{}
	defer func() { <-store.currentDownload }()
	if store.downLimit != nil {
		store.downLimit.Wait(int64(len(page.Data)))
	}
	var (
		reqID string
		sc    = object.DefaultStorageClass
		n     int
		start = time.Now()
	)
	page.Acquire()
	err = utils.WithTimeout(ctx, func(cCtx context.Context) error {
		defer page.Release()
		in, gerr := store.storage.Get(cCtx, key, 0, -1,
			object.WithRequestID(&reqID), object.WithStorageClass(&sc))
		if gerr != nil {
			return gerr
		}
		n, gerr = io.ReadFull(in, page.Data)
		_ = in.Close()
		return gerr
	}, store.conf.GetTimeout)
	used := time.Since(start)
	logRequest("GET", key, "", reqID, err, used)
	store.objectDataBytes.WithLabelValues("GET", sc).Add(float64(n))
	store.objectReqsHistogram.WithLabelValues("GET", sc).Observe(used.Seconds())
	if err != nil {
		store.objectReqErrors.Add(1)
		return fmt.Errorf("get pack %s: %s", key, err)
	}
	if n != len(page.Data) {
		return fmt.Errorf("read pack %s: short read %d < %d", key, n, len(page.Data))
	}
	return nil
}

func parseObjOrigSize(key string) int {
	p := strings.LastIndexByte(key, '_')
	l, _ := strconv.Atoi(key[p+1:])
	return l
}

func parseObjSliceID(key string) (uint64, bool) {
	base := filepath.Base(key)
	underscore := strings.IndexByte(base, '_')
	if underscore <= 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(base[:underscore], 10, 64)
	return id, err == nil && id != 0
}

// maybePrefetchNextPack asynchronously fetches pack id (curPackId+1) into
// the local block cache, if such a pack exists. This is a best-effort
// optimization for sequential workloads (workload-optimizedes running
// `npm install`, ML dataloaders streaming a training set, etc): when a
// reader touches pack P, there is a strong prior that the very next
// read will land in pack P+1 (because the writer laid them down
// contiguously in id order).
//
// Design constraints:
//   - Never block the caller. Returns immediately.
//   - Never fetch the same pack more than once per store lifetime
//     (bounded via packPrefetchLastId monotonic guard).
//   - Never launch a prefetch chain (each fetched pack does NOT trigger
//     its own prefetch). The current call site is on the read path,
//     which already sees the sequential-access signal directly.
//   - Skip cleanly if:
//   - packing is disabled,
//   - the block cache is off (there's nowhere to stash the result),
//   - the registry does not implement packByIDer (older meta),
//   - the next pack does not exist yet.
//
// Concurrency: multiple concurrent readers of pack P all call this. The
// atomic CAS on packPrefetchLastId ensures only one goroutine wins and
// spawns a fetch; the others no-op.
func (store *cachedStore) maybePrefetchNextPack(curPackId uint64) {
	if curPackId == 0 {
		return
	}
	if store.packerSet == nil {
		return
	}
	if !store.conf.CacheEnabled() {
		return
	}
	next := curPackId + 1

	// Monotonic guard: only advance forward. This dedupes N concurrent
	// callers within the same 'wave' (reading pack P) so at most ONE
	// prefetch of P+1 is enqueued.
	for {
		prev := store.packPrefetchLastId.Load()
		if next <= prev {
			return // already asked for this or a later pack
		}
		if store.packPrefetchLastId.CompareAndSwap(prev, next) {
			break
		}
	}

	store.packPrefetchMu.Lock()
	if store.packPrefetchStopping {
		store.packPrefetchMu.Unlock()
		return
	}
	store.packPrefetchWG.Add(1)
	store.packPrefetchMu.Unlock()
	go store.prefetchPack(next)
}

// prefetchPack fetches a single pack object by id and stashes it in the
// block cache. Errors are swallowed (best-effort); the read path will
// re-fetch on the actual read if the prefetch failed. Runs in its own
// goroutine spawned by maybePrefetchNextPack.
func (store *cachedStore) prefetchPack(packId uint64) {
	defer store.packPrefetchWG.Done()

	// Bounded ctx: derived from the store-lifetime ctx so StopPacker /
	// StopPrefetch cancels every in-flight prefetch, but also carries an
	// independent timeout so a slow Redis can't stall the worker.
	ctx, cancel := context.WithTimeout(store.packPrefetchCtx, store.conf.GetTimeout)
	defer cancel()

	packSize, ok := store.packerSet.LookupPackByID(ctx, packId)
	if !ok || packSize == 0 {
		return
	}
	if !store.shouldCache(int(packSize)) {
		return
	}
	packKey := packObjectKey(packId, packSize, store.conf.HashPrefix)

	// If the cache already has it (e.g. an earlier reader raced us),
	// skip. bcache.load returning err==nil means cached.
	if rc, err := store.bcache.load(packKey); err == nil {
		_ = rc.Close()
		return
	}

	// Singleflight-dedup by packKey so a concurrent live reader of P+1
	// (that pipped us to it) doesn't cause two GETs.
	_, err := store.group.Execute(packKey, func() (*Page, error) {
		pp := NewOffPage(int(packSize))
		if err := store.loadPackObject(ctx, packKey, pp); err != nil {
			pp.Release()
			return nil, err
		}
		// force=true: same rationale as readPacked's miss path — pack
		// objects are big enough that dropping them on a full pending
		// queue defeats the whole point of prefetching.
		store.bcache.cache(packKey, pp, true, !store.conf.OSCache)
		return pp, nil
	})
	if err != nil {
		logger.Debugf("packer: prefetch %s: %s", packKey, err)
	}
}

func (store *cachedStore) uploadStagingFile(key string, stagingPath string) {
	store.currentUpload <- struct{}{}
	defer func() {
		<-store.currentUpload
	}()

	store.pendingMutex.Lock()
	item, ok := store.pendingKeys[key]
	store.pendingMutex.Unlock()
	if !ok {
		logger.Debugf("Key %s is not needed, drop it", key)
		return
	}
	defer func() {
		item.uploading.Store(false)
	}()
	blen := parseObjOrigSize(key)
	if item.packed && store.conf.PackSkipLegacyWrite && store.packerSet != nil &&
		blen > 0 && blen <= store.conf.PackThreshold {
		sliceID, valid := parseObjSliceID(key)
		if !valid {
			observePackStagingCleanup("invalid_key")
			logger.Errorf("Invalid packed staging key %s", key)
			return
		}
		if _, packed := store.packerSet.LookupPackedSlice(context.Background(), sliceID); !packed {
			observePackStagingCleanup("waiting")
			return
		}
		if err := store.bcache.removeStage(key); err != nil && !os.IsNotExist(err) {
			observePackStagingCleanup("remove_error")
			logger.Warnf("failed to remove packed stage %s: %s", stagingPath, err)
			return
		}
		store.removePending(key)
		observePackStagingCleanup("removed")
		return
	}

	if !store.canUpload() {
		return
	}

	f, err := openCacheFile(stagingPath, blen, store.conf.CacheChecksum)
	if err != nil {
		if store.isPendingValid(key) {
			logger.Errorf("Open staging file %s: %s", stagingPath, err)
		} else {
			logger.Debugf("Key %s is not needed, drop it", key)
		}
		return
	}
	block := NewOffPage(blen)
	_, err = f.ReadAt(block.Data, 0)
	tierID := uint8(0)
	if err == nil {
		footer := &stageFooter{}
		if ferr := footer.unmarshal(f); ferr != nil {
			logger.Warnf("Parse stage footer of %s failed, upload with default tier: %s", stagingPath, ferr)
		} else {
			tierID = footer.Tier
		}
	}
	_ = f.Close()
	if err != nil {
		block.Release()
		logger.Errorf("Read staging file %s: %s", stagingPath, err)
		return
	}
	if !store.isPendingValid(key) {
		block.Release()
		logger.Debugf("Key %s is not needed, drop it", key)
		return
	}
	ctx := context.WithValue(context.Background(), object.TierKey{}, tierID)
	store.stageBlockDelay.Add(time.Since(item.ts).Seconds())
	if err = store.upload(ctx, key, block, nil); err == nil {
		if !store.isPendingValid(key) { // Delete leaked objects if it's already deleted by other goroutines
			err := store.delete(key)
			logger.Infof("Key %s is not needed, abandoned, err: %v", key, err)
		} else {
			store.bcache.uploaded(key, blen)
			store.removePending(key)
			if err := store.bcache.removeStage(key); err != nil {
				logger.Warnf("failed to remove stage %s, in upload staging file", stagingPath)
			}
		}
	}
}

func (store *cachedStore) addDelayedStaging(key, stagingPath string, added time.Time, force, packed bool) bool {
	store.pendingMutex.Lock()
	item := store.pendingKeys[key]
	if item == nil {
		item = &pendingItem{key: key, fpath: stagingPath, ts: added, packed: packed}
		store.pendingKeys[key] = item
	} else if packed {
		item.packed = true
	}
	store.pendingMutex.Unlock()
	if force || store.canUpload() && time.Since(added) > store.conf.UploadDelay {
		if item.uploading.CompareAndSwap(false, true) {
			select {
			case store.pendingCh <- item:
				return true
			default:
				item.uploading.Store(false)
			}
		} else {
			return true
		}
	}
	return false
}

func (store *cachedStore) removePending(key string) {
	store.pendingMutex.Lock()
	delete(store.pendingKeys, key)
	store.pendingMutex.Unlock()
}

func (store *cachedStore) isPendingValid(key string) bool {
	store.pendingMutex.Lock()
	defer store.pendingMutex.Unlock()
	_, ok := store.pendingKeys[key]
	return ok
}

func (store *cachedStore) scanDelayedStaging() {
	if !store.canUpload() {
		return
	}
	cutoff := time.Now().Add(-store.conf.UploadDelay)
	store.pendingMutex.Lock()
	defer store.pendingMutex.Unlock()
	for _, item := range store.pendingKeys {
		store.pendingMutex.Unlock()
		if item.ts.Before(cutoff) && item.uploading.CompareAndSwap(false, true) {
			store.pendingCh <- item
		}
		store.pendingMutex.Lock()
	}
}

func (store *cachedStore) uploader() {
	for it := range store.pendingCh {
		store.uploadStagingFile(it.key, it.fpath)
	}
}

func (store *cachedStore) canUpload() bool {
	if store.startHour == store.endHour {
		return true
	}
	h := time.Now().Hour()
	return store.startHour < store.endHour && h >= store.startHour && h < store.endHour ||
		store.startHour > store.endHour && (h >= store.startHour || h < store.endHour)
}

func (store *cachedStore) NewReader(id uint64, length int) Reader {
	return sliceForRead(id, length, store)
}

func (store *cachedStore) NewWriter(id uint64, tierID uint8) Writer {
	return sliceForWrite(id, store, tierID)
}

// LookupPendingSlicesFor implements PendingSliceReader. Returns
// pack-buffered slices whose chunk-list metadata hasn't been persisted
// yet — used by the vfs read path to satisfy read-after-close on
// --pack-defer-meta-write mounts. See PendingSliceReader in chunk.go
// and RFC-3 §8.3 for the rationale.
//
// Returns nil (fast path) when packing is disabled or when there are
// no pending slices for this inode. The vfs caller uses that as the
// hint to skip the memory-serving path entirely.
func (store *cachedStore) LookupPendingSlicesFor(inode uint64, indx uint32) []PendingSliceView {
	if store.packerSet == nil {
		return nil
	}
	entries := store.packerSet.LookupPendingByInode(inode, indx)
	if len(entries) == 0 {
		return nil
	}
	views := make([]PendingSliceView, len(entries))
	for i, e := range entries {
		views[i] = PendingSliceView{
			SliceId: e.SliceId,
			Off:     e.Off,
			Size:    e.Size,
			Payload: e.Payload,
		}
	}
	return views
}

func (store *cachedStore) Remove(id uint64, length int) error {
	r := sliceForRead(id, length, store)
	return r.Remove()
}

func (store *cachedStore) FillCache(id uint64, length uint32) error {
	r := sliceForRead(id, int(length), store)
	keys := r.keys()
	var err error
	for _, k := range keys {
		if _, existed := store.bcache.exist(k); existed { // already cached
			continue
		}
		size := parseObjOrigSize(k)
		if size == 0 || size > store.conf.BlockSize {
			logger.Warnf("Invalid size: %s %d", k, size)
			continue
		}
		p := NewOffPage(size)
		if e := store.load(context.TODO(), k, p, true, true); e != nil {
			logger.Warnf("Failed to load key: %s %s", k, e)
			err = e
		}
		p.Release()
	}
	return err
}

func (store *cachedStore) EvictCache(id uint64, length uint32) error {
	r := sliceForRead(id, int(length), store)
	keys := r.keys()
	for _, k := range keys {
		store.bcache.remove(k, false)
	}
	return nil
}

func (store *cachedStore) CheckCache(id uint64, length uint32, handler func(exists bool, loc string, size int)) error {
	r := sliceForRead(id, int(length), store)
	keys := r.keys()
	var loc string
	var existed bool
	for i, k := range keys {
		loc, existed = store.bcache.exist(k)
		if handler != nil {
			handler(existed, loc, r.blockSize(i))
		}
	}
	return nil
}

func (store *cachedStore) UsedMemory() int64 {
	return store.bcache.usedMemory()
}

func (store *cachedStore) UpdateLimit(upload, download int64) {
	if upload = upload * 1e6 / 8; upload != store.conf.UploadLimit {
		logger.Infof("Upload limit changed from %d to %d", store.conf.UploadLimit, upload)
		store.conf.UploadLimit = upload
		if upload > 0 {
			store.upLimit = ratelimit.NewBucketWithRate(float64(upload)*0.85, upload/10)
		} else {
			store.upLimit = nil
		}
	}
	if download = download * 1e6 / 8; download != store.conf.DownloadLimit {
		logger.Infof("Download limit changed from %d to %d", store.conf.DownloadLimit, download)
		store.conf.DownloadLimit = download
		if download > 0 {
			store.downLimit = ratelimit.NewBucketWithRate(float64(download)*0.85, download/10)
		} else {
			store.downLimit = nil
		}
	}
}

func (store *cachedStore) BlobStorage() object.ObjectStorage {
	return store.storage
}

// packerUploaderAdapter satisfies packerUploader by delegating to
// cachedStore.upload after wrapping []byte in a Page (upload needs a Page
// so it can honor the compression + retry stack).
type packerUploaderAdapter struct {
	store *cachedStore
}

func (a packerUploaderAdapter) upload(ctx context.Context, key string, payload []byte, tierID uint8) error {
	a.store.currentUpload <- struct{}{}
	defer func() { <-a.store.currentUpload }()
	p := NewOffPage(len(payload))
	copy(p.Data, payload)
	// Attach tier to ctx just like wSlice.upload does; the object layer
	// looks it up via object.TierKey{}.
	ctx = context.WithValue(ctx, object.TierKey{}, tierID)
	return a.store.upload(ctx, key, p, nil)
}

func (a packerUploaderAdapter) cleanupPacked(entries []PackedSlice) {
	for _, entry := range entries {
		key := sliceForRead(entry.SliceId, int(entry.Size), a.store).key(0)
		a.store.removePending(key)
		if err := a.store.bcache.removeStage(key); err != nil && !os.IsNotExist(err) {
			logger.Warnf("failed to remove packed stage %s: %s", key, err)
		}
	}
}

// SetPackedSliceRegistry wires a metadata-layer registry into the store so
// that the packer (RFC-2 Phase 1b) can allocate pack ids and register
// packed slices. It is safe to call this exactly once, before any writes
// are performed. If PackSmallFiles is false in Config, this is a no-op.
//
// The vfs mount code calls this right after NewCachedStore and after the
// meta engine has completed Init().
func (store *cachedStore) SetPackedSliceRegistry(registry PackedSliceRegistry) {
	if err := store.SetPackedSliceRegistryChecked(registry); err != nil {
		logger.Errorf("small-file packing disabled: %s", err)
	}
}

// SetPackedSliceRegistryChecked is the mount-time variant. It reports
// capability and WAL initialization failures so a configured packed volume
// never starts in a silently degraded mode.
func (store *cachedStore) SetPackedSliceRegistryChecked(registry PackedSliceRegistry) error {
	if !store.conf.PackSmallFiles {
		return nil
	}
	if registry == nil {
		return errors.New("packed-slice registry is nil")
	}
	if store.packerSet != nil {
		return errors.New("packed-slice registry is already configured")
	}
	packer, err := newPackerSet(
		packerConfigFromStoreConfig(&store.conf),
		registry,
		packerUploaderAdapter{store: store},
		store.storage,
	)
	if err != nil {
		return err
	}
	store.packerSet = packer
	if store.conf.PackReadOnly {
		logger.Infof("small-file packed-slice lookup enabled in read-only mode")
	} else {
		logger.Infof("small-file packing enabled: threshold=%d pack-size=%d max-wait=%s max-entries=%d",
			store.conf.PackThreshold, store.conf.PackSize, store.conf.PackMaxWait, store.conf.PackMaxEntries)
	}
	if store.conf.PackLocalWAL {
		logger.Infof("small-file packing local WAL enabled: dir=%s", store.conf.PackWALDir)
	}
	return nil
}

// StopPacker flushes and shuts down the packer. Called from the mount
// shutdown path. Also cancels any in-flight pack read-ahead goroutines
// and waits for them to finish, so callers can safely release the
// underlying cache directory after this returns.
func (store *cachedStore) StopPacker() {
	store.packPrefetchMu.Lock()
	store.packPrefetchStopping = true
	if store.packPrefetchCancel != nil {
		store.packPrefetchCancel()
	}
	store.packPrefetchMu.Unlock()
	store.packPrefetchWG.Wait()
	if store.packerSet != nil {
		store.packerSet.Stop()
		store.packerSet = nil
	}
}

func (store *cachedStore) DrainPacker(ctx context.Context) error {
	if store.packerSet == nil {
		return nil
	}
	return store.packerSet.Drain(ctx)
}

var _ ChunkStore = (*cachedStore)(nil)
