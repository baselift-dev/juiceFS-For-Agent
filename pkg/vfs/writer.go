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

package vfs

import (
	"math/rand"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	flushDuration = time.Second * 5
)

type FileWriter interface {
	Write(ctx meta.Context, offset uint64, data []byte) syscall.Errno
	Flush(ctx meta.Context) syscall.Errno
	Close(ctx meta.Context) syscall.Errno
	GetLength() uint64
	OverlayAttr() (uint64, time.Time, bool)
	Truncate(length uint64)
}

type DataWriter interface {
	Open(inode Ino, fleng uint64, tierID uint8) FileWriter
	Flush(ctx meta.Context, inode Ino) syscall.Errno
	GetLength(inode Ino) uint64
	Truncate(inode Ino, length uint64)
	UpdateMtime(inode Ino, mtime time.Time)
	HasPendingWrites(inode Ino) bool
	FlushAll() error
}

type sliceWriter struct {
	id      uint64
	idBusy  bool
	chunk   *chunkWriter
	off     uint32
	length  uint32
	soff    uint32
	slen    uint32
	writer  chunk.Writer
	freezed bool
	done    bool
	err     syscall.Errno
	notify  *utils.Cond
	started time.Time
	lastMod time.Time

	growing   bool
	committed bool
	dep       *sliceWriter

	inlinePayload []byte
	writeCalls    uint16
	inlineStored  bool
}

func (s *sliceWriter) prepareID(ctx meta.Context, retry bool) {
	f := s.chunk.file
	f.Lock()
	for s.id == 0 && s.err == 0 {
		if s.idBusy {
			s.notify.WaitWithTimeout(100 * time.Millisecond)
			continue
		}
		s.idBusy = true
		var id uint64
		f.Unlock()
		st := f.w.m.NewSlice(ctx, &id)
		f.Lock()
		s.idBusy = false
		s.notify.Broadcast()
		if st == 0 {
			if s.id == 0 {
				s.id = id
			}
			break
		}
		if st != syscall.EIO {
			s.err = st
			break
		}
		if !retry {
			break
		}
		f.Unlock()
		logger.Debugf("meta is not available: %s", st)
		time.Sleep(time.Millisecond * 100)
		f.Lock()
	}
	if s.id != 0 && s.writer != nil && s.writer.ID() == 0 {
		s.writer.SetID(s.id)
	}
	f.Unlock()
}

func (s *sliceWriter) markDone() {
	f := s.chunk.file
	f.Lock()
	s.done = true
	s.notify.Broadcast()
	f.Unlock()
}

// freezed, no more data
func (s *sliceWriter) flushData() {
	defer s.markDone()
	if s.slen == 0 {
		return
	}
	s.prepareID(meta.Background(), true)
	if s.err != 0 {
		logger.Infof("flush inode: %v chunk: %d err: %s", s.chunk.file.inode, s.id, s.err)
		s.writer.Abort()
		return
	}

	if s.tryInlinePayload() {
		return
	}

	// Phase C: hand the (inode, indx, chunk-off, mtime) to the writer
	// BEFORE Finish. The writer's upload() path uses this to call
	// AddSliceWithOwner instead of AddSlice, which is the trigger that
	// makes the packer commit m.Write in a batched pipeline at flush
	// time. See pkg/chunk/packer.go's AddSliceWithOwner and
	// pkg/chunk/cached_store.go's wSlice.upload for the receiving end.
	//
	// The interface check is duck-typed so alternative Writer
	// implementations (test stubs, non-cached_store backends) don't
	// have to implement it — falling back to the legacy m.Write path
	// is fine.
	if setter, ok := s.writer.(chunk.OwnerSetter); ok {
		f := s.chunk.file
		if f.w.conf.Chunk.PackDeferMetaWrite {
			mt := s.lastMod
			if mt.IsZero() {
				mt = time.Now()
			}
			setter.SetOwner(uint64(f.inode), s.chunk.indx, s.off,
				mt.Unix(), uint32(mt.Nanosecond()))
		}
	}

	s.length = s.slen
	if err := s.writer.Finish(int(s.length)); err != nil {
		logger.Errorf("upload inode: %v chunk: %v (length: %v) fail: %s", s.chunk.file.inode, s.id, s.length, err)

		s.writer.Abort()
		s.err = syscall.EIO
	}
}

func (s *sliceWriter) tryInlinePayload() bool {
	f := s.chunk.file
	threshold := f.w.conf.Chunk.TinyInlineThreshold
	if threshold <= 0 || int(s.slen) > threshold || s.off != 0 || s.chunk.indx != 0 {
		return false
	}
	f.Lock()
	fileLen := f.length
	f.Unlock()
	if fileLen != uint64(s.slen) {
		return false
	}
	if _, ok := f.w.m.(meta.InlineSliceStore); !ok {
		return false
	}
	payloader, ok := s.writer.(chunk.InlinePayloader)
	if !ok {
		return false
	}
	payload, err := payloader.InlinePayload(int(s.slen))
	if err != nil {
		logger.Debugf("tiny inline: snapshot inode=%d slice=%d skipped: %s", f.inode, s.id, err)
		return false
	}
	f.Lock()
	inlineID := s.id | meta.InlineSliceIDBit
	s.id = inlineID
	s.length = s.slen
	s.inlinePayload = append(s.inlinePayload[:0], payload...)
	s.inlineStored = false
	f.Unlock()
	s.writer.Abort()
	return true
}

func (s *sliceWriter) storeInlinePayload() syscall.Errno {
	if !meta.IsInlineSliceID(s.id) || s.inlineStored {
		return 0
	}
	if len(s.inlinePayload) < int(s.slen) {
		logger.Warnf("tiny inline: missing payload inode=%d slice=%d len=%d payload=%d", s.chunk.file.inode, s.id, s.slen, len(s.inlinePayload))
		return syscall.EIO
	}
	inlineStore, ok := s.chunk.file.w.m.(meta.InlineSliceStore)
	if !ok {
		return syscall.ENOTSUP
	}
	if st := inlineStore.StoreInlineSlice(meta.Background(), s.id, s.inlinePayload[:s.slen]); st != 0 {
		logger.Warnf("tiny inline: StoreInlineSlice(%d, %d bytes) failed: %s", s.id, s.slen, st)
		return st
	}
	s.inlineStored = true
	return 0
}

// protected by s.chunk.file
func (s *sliceWriter) write(ctx meta.Context, off uint32, data []uint8) syscall.Errno {
	f := s.chunk.file
	if len(data) > 0 && s.writeCalls < ^uint16(0) {
		s.writeCalls++
	}
	_, err := s.writer.WriteAt(data, int64(off))
	if err != nil {
		logger.Warnf("write inode: %v chunk: %d off: %d %s", s.chunk.file.inode, s.id, off, err)
		return syscall.EIO
	}
	if off+uint32(len(data)) > s.slen {
		s.slen = off + uint32(len(data))
	}
	s.lastMod = time.Now()
	if s.slen == meta.ChunkSize {
		s.freezed = true
		go s.flushData()
	} else if int(s.slen) >= f.w.blockSize {
		if s.id > 0 {
			err := s.writer.FlushTo(int(s.slen))
			if err != nil {
				logger.Warnf("write inode: %v chunk: %d off: %d %s", s.chunk.file.inode, s.id, off, err)
				return syscall.EIO
			}
		}
	}
	return 0
}

func (s *sliceWriter) safeForTinyInlineWAL() bool {
	return s.slen >= metaWALInlineMinAsyncLen
}

func (s *sliceWriter) safeForTinyFileTxnWAL() bool {
	return s.slen > 0 &&
		s.slen < metaWALInlineMinAsyncLen &&
		s.writeCalls == 1 &&
		s.off == 0 &&
		s.soff == 0 &&
		s.chunk != nil &&
		s.chunk.indx == 0 &&
		s.length == s.slen
}

type chunkWriter struct {
	indx   uint32
	file   *fileWriter
	slices []*sliceWriter
}

// protected by file
func (c *chunkWriter) findWritableSlice(pos uint32, size uint32) *sliceWriter {
	blockSize := uint32(c.file.w.blockSize)
	for i := range c.slices {
		s := c.slices[len(c.slices)-1-i]
		if !s.freezed {
			flushoff := s.slen / blockSize * blockSize
			if pos >= s.off+flushoff && pos <= s.off+s.slen {
				return s
			} else if i > 3 {
				s.freezed = true
				go s.flushData()
			}
		}
		if pos < s.off+s.slen && s.off < pos+size {
			// overlaped
			// TODO: write into multiple slices
			return nil
		}
	}
	return nil
}

func (c *chunkWriter) commitThread() {
	f := c.file
	defer f.w.free(f)
	f.Lock()

	// the slices should be committed in the order that are created
	for len(c.slices) > 0 {
		s := c.slices[0]
		for !s.done {
			if s.notify.WaitWithTimeout(time.Millisecond*100) && !s.freezed && time.Since(s.started) > flushDuration*2 {
				s.freezed = true
				go s.flushData()
			}
		}
		for s.dep != nil && !s.dep.committed {
			f.commitcond.WaitWithTimeout(time.Millisecond * 100)
		}
		err := s.err
		f.Unlock()

		if err == 0 {
			var ss = meta.Slice{Id: s.id, Size: s.length, Off: s.soff, Len: s.slen}
			tinySafe := s.safeForTinyInlineWAL()
			if !tinySafe && meta.IsInlineSliceID(ss.Id) && f.w.metaWAL != nil && s.safeForTinyFileTxnWAL() && f.w.metaWAL.CanTinyFileTxn(f.inode) {
				tinySafe = true
			}
			if meta.IsInlineSliceID(ss.Id) && f.w.metaWAL != nil && tinySafe &&
				f.w.metaWAL.TryWriteInline(f.inode, c.indx, s.off, ss, s.lastMod, s.inlinePayload, f.w.reader, tinySafe) {
				f.w.reader.Invalidate(f.inode, uint64(c.indx)*meta.ChunkSize+uint64(s.off), uint64(ss.Len))
				f.Lock()
				s.committed = true
				if s.growing {
					f.commitcond.Broadcast()
				}
				c.slices = c.slices[1:]
				continue
			}
			if f.w.metaWAL != nil {
				f.w.metaWAL.ReleaseTinyFileHold(f.inode)
			}
			inlineCommitted := false
			if meta.IsInlineSliceID(ss.Id) {
				if inlineWriter, ok := f.w.m.(meta.InlineSliceWriter); ok && len(s.inlinePayload) >= int(s.slen) {
					if f.w.metaWAL != nil {
						if flushErr := f.w.metaWAL.FlushInode(f.inode); flushErr != nil {
							logger.Warnf("meta-local-wal: flush inode %d before inline write metadata: %s", f.inode, flushErr)
							err = syscall.EIO
						}
					}
					if err == 0 {
						if dropper, ok := f.w.reader.(interface {
							dropLocalPendingRange(meta.Ino, uint32, uint32, uint32)
						}); ok {
							dropper.dropLocalPendingRange(f.inode, c.indx, s.off, ss.Len)
						}
						err = inlineWriter.WriteInlineSlice(meta.Background(), f.inode, c.indx, s.off, ss, s.lastMod, s.inlinePayload[:s.slen])
						if err == 0 {
							s.inlineStored = true
							inlineCommitted = true
							f.w.cacheInlinePayload(ss.Id, s.inlinePayload[:s.slen])
						}
					}
				} else {
					err = s.storeInlinePayload()
					if err == 0 {
						f.w.cacheInlinePayload(ss.Id, s.inlinePayload[:s.slen])
					}
				}
			}
			if err == 0 && !inlineCommitted && f.w.metaWAL != nil {
				if flushErr := f.w.metaWAL.FlushInode(f.inode); flushErr != nil {
					logger.Warnf("meta-local-wal: flush inode %d before write metadata: %s", f.inode, flushErr)
					err = syscall.EIO
				}
			}
			// Phase C skip: if
			//   1. --pack-defer-meta-write is on,
			//   2. the packer accepted this slice with an owner tag
			//      (see chunk.OwnerSetter.MetaWriteDelegated),
			// then the packer will commit this slice's chunk-list
			// entry in a batched WriteBatch at pack flush time, and
			// the packerSet's pendingByInode index makes it visible
			// to concurrent reads until that batch lands. So we
			// safely skip the per-slice m.Write here (~4 RTTs
			// saved per close on Redis backends).
			//
			// The read-after-close race described in RFC-3 §8.3 is
			// now handled by chunk.PendingSliceReader (see
			// sliceReader.run in pkg/vfs/reader.go).
			skipMetaWrite := false
			if err == 0 {
				if os, ok := s.writer.(chunk.OwnerSetter); ok &&
					f.w.conf.Chunk.PackDeferMetaWrite && os.MetaWriteDelegated() {
					skipMetaWrite = true
				}
			}
			if err == 0 && skipMetaWrite {
				// Still need to make length + mtime visible to future
				// GetAttr callers (e.g. `ls -l` right after close). The
				// chunk list itself will land later via WriteBatch.
				//
				// NOTE: this stays SYNCHRONOUS deliberately. An async
				// fire-and-forget version was tried (Phase 3 tuning)
				// and reverted: it races with the time-only setattr
				// fast path (both are unlocked GET+SET on the inode
				// key), and a `cp -p`-style setattr interleaving
				// between our GET and SET writes the PRE-write Length
				// back, so stat shows length=0 until the pack's
				// WriteBatch lands (≤ pack-max-wait). 2 RTTs (~120 μs)
				// per flush is the price of read-your-writes here.
				newLen := uint64(c.indx)*meta.ChunkSize + uint64(s.off) + uint64(s.slen)
				if st := f.w.m.SetInodeLen(meta.Background(), f.inode, newLen, s.lastMod); st != 0 && st != syscall.ENOENT {
					// SetInodeLen is a best-effort fast path. If it
					// fails, fall back to the full m.Write to keep the
					// old durability guarantees for this slice — better
					// slow than wrong.
					logger.Warnf("SetInodeLen(%d) failed (%s); falling back to m.Write", f.inode, st)
					if dropper, ok := f.w.reader.(interface {
						dropLocalPendingRange(meta.Ino, uint32, uint32, uint32)
					}); ok {
						dropper.dropLocalPendingRange(f.inode, c.indx, s.off, ss.Len)
					}
					err = f.w.m.Write(meta.Background(), f.inode, c.indx, s.off, ss, s.lastMod)
				}
			} else if err == 0 && !inlineCommitted {
				if dropper, ok := f.w.reader.(interface {
					dropLocalPendingRange(meta.Ino, uint32, uint32, uint32)
				}); ok {
					dropper.dropLocalPendingRange(f.inode, c.indx, s.off, ss.Len)
				}
				err = f.w.m.Write(meta.Background(), f.inode, c.indx, s.off, ss, s.lastMod)
			}
			f.w.reader.Invalidate(f.inode, uint64(c.indx)*meta.ChunkSize+uint64(s.off), uint64(ss.Len))
		}

		f.Lock()
		if err != 0 {
			if err == syscall.ENOENT || err == syscall.ENOSPC || err == syscall.EDQUOT {
				if meta.IsInlineSliceID(s.id) {
					if inlineStore, ok := f.w.m.(meta.InlineSliceStore); ok {
						_ = inlineStore.DeleteInlineSlice(meta.Background(), s.id)
					}
				} else {
					go func(id uint64, length int) {
						_ = f.w.store.Remove(id, length)
					}(s.id, int(s.length))
				}
			} else {
				logger.Warnf("write inode:%d error: %s", f.inode, err)
				err = syscall.EIO
			}
			f.err = err
			logger.Errorf("write inode:%d indx:%d %s", f.inode, c.indx, err)
		}
		s.committed = true
		if s.growing {
			f.commitcond.Broadcast()
		}
		c.slices = c.slices[1:]
	}
	f.freeChunk(c)
	f.Unlock()
}

type fileWriter struct {
	sync.Mutex
	w *dataWriter

	inode         Ino
	length        uint64
	tierID        uint8
	err           syscall.Errno
	flushwaiting  uint16
	writewaiting  uint16
	refs          uint16
	chunks        map[uint32]*chunkWriter
	mtime         time.Time
	attrDirty     bool
	initialLength uint64

	flushcond  *utils.Cond // wait for chunks==nil (flush)
	writecond  *utils.Cond // wait for flushwaiting==0 (write)
	commitcond *utils.Cond // wait for committed==true of dependency slice (commit)
}

// protected by file
func (f *fileWriter) findChunk(i uint32) *chunkWriter {
	c := f.chunks[i]
	if c == nil {
		c = &chunkWriter{indx: i, file: f}
		f.chunks[i] = c
	}
	return c
}

// protected by file
func (f *fileWriter) freeChunk(c *chunkWriter) {
	delete(f.chunks, c.indx)
	if len(f.chunks) == 0 && f.flushwaiting > 0 {
		f.flushcond.Broadcast()
	}
}

// protected by file
func (f *fileWriter) writeChunk(ctx meta.Context, indx uint32, off uint32, data []byte) syscall.Errno {
	c := f.findChunk(indx)
	s := c.findWritableSlice(off, uint32(len(data)))
	if s == nil {
		s = &sliceWriter{
			chunk:   c,
			off:     off,
			writer:  f.w.store.NewWriter(0, f.tierID),
			notify:  utils.NewCond(&f.Mutex),
			started: time.Now(),
		}
		go s.prepareID(meta.Background(), false)
		c.slices = append(c.slices, s)
		if len(c.slices) == 1 {
			f.w.Lock()
			f.refs++
			f.w.Unlock()
			go c.commitThread()
			if uint64(indx)*meta.ChunkSize >= f.length {
				// first slice of a new chunk, try to find the last slice of the last chunk as dependency
				var lastChunk *chunkWriter
				for i, c := range f.chunks {
					if i < indx && (lastChunk == nil || i > lastChunk.indx) {
						lastChunk = c
					}
				}
				if lastChunk != nil {
					var lastSlice *sliceWriter
					for _, s := range lastChunk.slices {
						if s.growing {
							lastSlice = s
						}
					}
					s.dep = lastSlice
				}
			}
		}
	}
	if !s.growing && uint64(indx)*meta.ChunkSize+uint64(off)+uint64(len(data)) > f.length {
		s.growing = true
	}
	return s.write(ctx, off-s.off, data)
}

func (f *fileWriter) totalSlices() int {
	var cnt int
	f.Lock()
	for _, c := range f.chunks {
		cnt += len(c.slices)
	}
	f.Unlock()
	return cnt
}

func (w *dataWriter) usedBufferSize() int64 {
	return utils.AllocMemory() - w.store.UsedMemory()
}

func (f *fileWriter) Write(ctx meta.Context, off uint64, data []byte) syscall.Errno {
	for f.totalSlices() >= 1000 {
		time.Sleep(time.Millisecond)
	}
	if f.w.usedBufferSize() > f.w.bufferSize {
		// slow down
		time.Sleep(time.Millisecond * 10)
		for f.w.usedBufferSize() > f.w.bufferSize*2 {
			time.Sleep(time.Millisecond * 100)
		}
	}

	s := time.Now()
	f.Lock()
	defer f.Unlock()
	size := uint64(len(data))
	f.writewaiting++
	for f.flushwaiting > 0 {
		if f.writecond.WaitWithTimeout(time.Second) && ctx.Canceled() {
			f.writewaiting--
			logger.Warnf("write %d interrupted after %d", f.inode, time.Since(s))
			return syscall.EINTR
		}
	}
	f.writewaiting--

	indx := uint32(off / meta.ChunkSize)
	pos := uint32(off % meta.ChunkSize)
	for len(data) > 0 {
		n := uint32(len(data))
		if pos+n > meta.ChunkSize {
			n = meta.ChunkSize - pos
		}
		if st := f.writeChunk(ctx, indx, pos, data[:n]); st != 0 {
			return st
		}
		data = data[n:]
		indx++
		pos = (pos + n) % meta.ChunkSize
	}
	if off+size > f.length {
		f.length = off + size
	}
	f.mtime = time.Now()
	f.attrDirty = true
	return f.err
}

func (f *fileWriter) updateMtime(t time.Time) {
	f.Lock()
	defer f.Unlock()
	f.mtime = t
	f.attrDirty = true
	for _, c := range f.chunks {
		for _, s := range c.slices {
			s.lastMod = t
		}
	}
}

func (f *fileWriter) flush(ctx meta.Context, writeback bool) syscall.Errno {
	s := time.Now()
	f.Lock()
	defer f.Unlock()
	f.flushwaiting++

	var err syscall.Errno
	var wait = time.Second * time.Duration((f.w.maxRetries+2)*(f.w.maxRetries+2)/2)
	if wait < time.Minute*5 {
		wait = time.Minute * 5
	}
	var deadline = time.Now().Add(wait)
	for len(f.chunks) > 0 && err == 0 {
		for _, c := range f.chunks {
			for _, s := range c.slices {
				if !s.freezed {
					s.freezed = true
					go s.flushData()
				}
			}
		}
		if f.flushcond.WaitWithTimeout(time.Second*3) && ctx.Canceled() && time.Since(s) > f.w.conf.Chunk.PutTimeout*2 {
			logger.Warnf("flush %d interrupted after %d", f.inode, time.Since(s))
			err = syscall.EINTR
			break
		}
		if time.Now().After(deadline) {
			logger.Errorf("flush %d timeout after waited %s", f.inode, wait)
			for _, c := range f.chunks {
				for _, s := range c.slices {
					logger.Errorf("pending slice %d-%d: %+v", f.inode, c.indx, *s)
				}
			}
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			logger.Warnf("All goroutines (%d):\n%s", runtime.NumGoroutine(), buf[:n])
			err = syscall.EIO
			break
		}
	}
	f.flushwaiting--
	if f.flushwaiting == 0 && f.writewaiting > 0 {
		f.writecond.Broadcast()
	}
	if err == 0 {
		err = f.err
	}
	return err
}

func (f *fileWriter) Flush(ctx meta.Context) syscall.Errno {
	return f.flush(ctx, false)
}

func (f *fileWriter) Close(ctx meta.Context) syscall.Errno {
	defer f.w.free(f)
	return f.Flush(ctx)
}

func (f *fileWriter) GetLength() uint64 {
	f.Lock()
	defer f.Unlock()
	return f.length
}

func (f *fileWriter) HasPendingWrites() bool {
	f.Lock()
	defer f.Unlock()
	return len(f.chunks) > 0
}

func (f *fileWriter) OverlayAttr() (uint64, time.Time, bool) {
	f.Lock()
	defer f.Unlock()
	if !f.attrDirty {
		return 0, time.Time{}, false
	}
	f.attrDirty = false
	return f.length, f.mtime, true
}

func (f *fileWriter) Truncate(length uint64) {
	f.Lock()
	defer f.Unlock()
	// TODO: truncate write buffer if length < f.length
	f.length = length
	f.mtime = time.Now()
	f.attrDirty = true
}

type dataWriter struct {
	sync.Mutex
	m          meta.Meta
	store      chunk.ChunkStore
	conf       *Config
	reader     DataReader
	metaWAL    *metaLocalWAL
	blockSize  int
	bufferSize int64
	files      map[Ino]*fileWriter
	maxRetries uint32
}

func NewDataWriter(conf *Config, m meta.Meta, store chunk.ChunkStore, reader DataReader, metaWAL ...*metaLocalWAL) DataWriter {
	var wal *metaLocalWAL
	if len(metaWAL) > 0 && metaWAL[0] != nil {
		wal = metaWAL[0]
		wal.SetLocalPendingSliceReader(reader)
	}
	w := &dataWriter{
		m:          m,
		store:      store,
		reader:     reader,
		metaWAL:    wal,
		conf:       conf,
		blockSize:  conf.Chunk.BlockSize,
		bufferSize: int64(conf.Chunk.BufferSize),
		files:      make(map[Ino]*fileWriter),
		maxRetries: uint32(conf.Meta.Retries),
	}
	go w.flushAll()
	return w
}

func (w *dataWriter) flushAll() {
	for {
		w.Lock()
		now := time.Now()
		for _, f := range w.files {
			f.refs++
			w.Unlock()
			tooMany := f.totalSlices() > 800
			f.Lock()

			lastBit := uint32(rand.Int() % 2) // choose half of chunks randomly
			for i, c := range f.chunks {
				hs := len(c.slices) / 2
				for j, s := range c.slices {
					if !s.freezed && (now.Sub(s.started) > flushDuration || now.Sub(s.lastMod) > time.Second && now.Sub(s.started) > time.Second ||
						tooMany && i%2 == lastBit && j <= hs) {
						s.freezed = true
						go s.flushData()
					}
				}
			}
			f.Unlock()
			w.free(f)
			w.Lock()
		}
		w.Unlock()
		time.Sleep(time.Millisecond * 100)
	}
}

func (w *dataWriter) Open(inode Ino, len uint64, tierID uint8) FileWriter {
	w.Lock()
	defer w.Unlock()
	f, ok := w.files[inode]
	if !ok {
		f = &fileWriter{
			w:             w,
			inode:         inode,
			length:        len,
			tierID:        tierID,
			chunks:        make(map[uint32]*chunkWriter),
			initialLength: len,
		}
		f.flushcond = utils.NewCond(f)
		f.writecond = utils.NewCond(f)
		f.commitcond = utils.NewCond(f)
		w.files[inode] = f
	}
	f.refs++
	return f
}

func (w *dataWriter) cacheInlinePayload(sliceID uint64, payload []byte) {
	cacher, ok := w.reader.(interface {
		cacheInlinePayload(uint64, []byte)
	})
	if !ok {
		return
	}
	cacher.cacheInlinePayload(sliceID, payload)
}

func (w *dataWriter) find(inode Ino) *fileWriter {
	w.Lock()
	defer w.Unlock()
	return w.files[inode]
}

func (w *dataWriter) free(f *fileWriter) {
	w.Lock()
	defer w.Unlock()
	f.refs--
	if f.refs == 0 {
		delete(w.files, f.inode)
	}
}

func (w *dataWriter) Flush(ctx meta.Context, inode Ino) syscall.Errno {
	f := w.find(inode)
	if f != nil {
		return f.Flush(ctx)
	}
	return 0
}

func (w *dataWriter) GetLength(inode Ino) uint64 {
	f := w.find(inode)
	if f != nil {
		return f.GetLength()
	}
	return 0
}

func (w *dataWriter) Truncate(inode Ino, len uint64) {
	f := w.find(inode)
	if f != nil {
		f.Truncate(len)
	}
}

func (w *dataWriter) UpdateMtime(inode Ino, mtime time.Time) {
	f := w.find(inode)
	if f != nil {
		f.updateMtime(mtime)
	}
}

func (w *dataWriter) HasPendingWrites(inode Ino) bool {
	f := w.find(inode)
	return f != nil && f.HasPendingWrites()
}

func (w *dataWriter) FlushAll() error {
	var err error
	w.Lock()
	for inode, ind := range w.files {
		ind.refs++
		w.Unlock()
		eno := ind.Flush(meta.Background())
		w.free(ind)
		if eno != 0 {
			logger.Errorf("flush %s: %s", inode, eno)
			return eno
		}
		logger.Debugf("Flush %d", inode)
		w.Lock()
	}
	w.Unlock()
	return err
}
