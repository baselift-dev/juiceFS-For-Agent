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
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"golang.org/x/sys/unix"
)

type blockingMeta struct {
	meta.Meta

	renameOnce sync.Once
	renameHit  chan struct{}
	renameWait chan struct{}

	unlinkOnce sync.Once
	unlinkHit  chan struct{}
	unlinkWait chan struct{}

	linkOnce sync.Once
	linkHit  chan struct{}
	linkWait chan struct{}

	mknodOnce sync.Once
	mknodHit  chan struct{}
	mknodWait chan struct{}

	createOnce sync.Once
	createHit  chan struct{}
	createWait chan struct{}

	setAttrOnce sync.Once
	setAttrHit  chan struct{}
	setAttrWait chan struct{}

	writeOnce sync.Once
	writeHit  chan struct{}
	writeWait chan struct{}

	writeInlineOnce sync.Once
	writeInlineHit  chan struct{}
	writeInlineWait chan struct{}

	storeInlineOnce sync.Once
	storeInlineHit  chan struct{}
	storeInlineWait chan struct{}
}

func (m *blockingMeta) Rename(ctx meta.Context, parentSrc meta.Ino, nameSrc string, parentDst meta.Ino, nameDst string, flags uint32, inode *meta.Ino, attr *meta.Attr) syscall.Errno {
	if m.renameHit != nil {
		m.renameOnce.Do(func() { close(m.renameHit) })
		<-m.renameWait
	}
	return m.Meta.Rename(ctx, parentSrc, nameSrc, parentDst, nameDst, flags, inode, attr)
}

func (m *blockingMeta) Unlink(ctx meta.Context, parent meta.Ino, name string, skipCheckTrash ...bool) syscall.Errno {
	if m.unlinkHit != nil {
		m.unlinkOnce.Do(func() { close(m.unlinkHit) })
		<-m.unlinkWait
	}
	return m.Meta.Unlink(ctx, parent, name, skipCheckTrash...)
}

func (m *blockingMeta) Link(ctx meta.Context, inode, parent meta.Ino, name string, attr *meta.Attr) syscall.Errno {
	if m.linkHit != nil {
		m.linkOnce.Do(func() { close(m.linkHit) })
		<-m.linkWait
	}
	return m.Meta.Link(ctx, inode, parent, name, attr)
}

func (m *blockingMeta) ReserveInode(ctx meta.Context, inode *meta.Ino) syscall.Errno {
	reserver, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return reserver.ReserveInode(ctx, inode)
}

func (m *blockingMeta) MknodReserved(ctx meta.Context, parent meta.Ino, name string, typ uint8, mode, cumask uint16, rdev uint32, path string, inode meta.Ino, attr *meta.Attr) syscall.Errno {
	if m.mknodHit != nil {
		m.mknodOnce.Do(func() { close(m.mknodHit) })
		<-m.mknodWait
	}
	committer, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return committer.MknodReserved(ctx, parent, name, typ, mode, cumask, rdev, path, inode, attr)
}

func (m *blockingMeta) Create(ctx meta.Context, parent meta.Ino, name string, mode, cumask uint16, flags uint32, inode *meta.Ino, attr *meta.Attr) syscall.Errno {
	if m.createHit != nil {
		m.createOnce.Do(func() { close(m.createHit) })
		<-m.createWait
	}
	return m.Meta.Create(ctx, parent, name, mode, cumask, flags, inode, attr)
}

func (m *blockingMeta) SetAttr(ctx meta.Context, inode meta.Ino, set uint16, sggidclearmode uint8, attr *meta.Attr) syscall.Errno {
	if m.setAttrHit != nil {
		m.setAttrOnce.Do(func() { close(m.setAttrHit) })
		<-m.setAttrWait
	}
	return m.Meta.SetAttr(ctx, inode, set, sggidclearmode, attr)
}

func (m *blockingMeta) Write(ctx meta.Context, inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtime time.Time) syscall.Errno {
	if m.writeHit != nil {
		m.writeOnce.Do(func() { close(m.writeHit) })
		<-m.writeWait
	}
	return m.Meta.Write(ctx, inode, indx, off, slice, mtime)
}

func (m *blockingMeta) WriteInlineSlice(ctx meta.Context, inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtime time.Time, payload []byte) syscall.Errno {
	if m.writeInlineHit != nil {
		m.writeInlineOnce.Do(func() { close(m.writeInlineHit) })
		<-m.writeInlineWait
	}
	inlineStore, ok := m.Meta.(meta.InlineSliceStore)
	if !ok {
		return syscall.ENOTSUP
	}
	if st := inlineStore.StoreInlineSlice(ctx, slice.Id, payload); st != 0 {
		return st
	}
	return m.Meta.Write(ctx, inode, indx, off, slice, mtime)
}

func (m *blockingMeta) StoreInlineSlice(ctx meta.Context, sliceId uint64, payload []byte) syscall.Errno {
	if m.storeInlineHit != nil {
		m.storeInlineOnce.Do(func() { close(m.storeInlineHit) })
		<-m.storeInlineWait
	}
	inlineStore, ok := m.Meta.(meta.InlineSliceStore)
	if !ok {
		return syscall.ENOTSUP
	}
	return inlineStore.StoreInlineSlice(ctx, sliceId, payload)
}

func (m *blockingMeta) ReadInlineSlice(ctx meta.Context, sliceId uint64, out *[]byte) syscall.Errno {
	inlineStore, ok := m.Meta.(meta.InlineSliceStore)
	if !ok {
		return syscall.ENOTSUP
	}
	return inlineStore.ReadInlineSlice(ctx, sliceId, out)
}

func (m *blockingMeta) DeleteInlineSlice(ctx meta.Context, sliceId uint64) syscall.Errno {
	inlineStore, ok := m.Meta.(meta.InlineSliceStore)
	if !ok {
		return syscall.ENOTSUP
	}
	return inlineStore.DeleteInlineSlice(ctx, sliceId)
}

type countingGetAttrMeta struct {
	meta.Meta

	getAttrCalls atomic.Int64
}

func (m *countingGetAttrMeta) GetAttr(ctx meta.Context, inode meta.Ino, attr *meta.Attr) syscall.Errno {
	m.getAttrCalls.Add(1)
	return m.Meta.GetAttr(ctx, inode, attr)
}

type countingReadFlushWriter struct {
	DataWriter

	pending    atomic.Bool
	flushCalls atomic.Int64
}

func (w *countingReadFlushWriter) Flush(ctx meta.Context, inode Ino) syscall.Errno {
	w.flushCalls.Add(1)
	return w.DataWriter.Flush(ctx, inode)
}

func (w *countingReadFlushWriter) HasPendingWrites(inode Ino) bool {
	return w.pending.Load()
}

type countingSetAttrMeta struct {
	meta.Meta

	setAttrCalls atomic.Int64
}

func (m *countingSetAttrMeta) SetAttr(ctx meta.Context, inode meta.Ino, set uint16, sggidclearmode uint8, attr *meta.Attr) syscall.Errno {
	m.setAttrCalls.Add(1)
	return m.Meta.SetAttr(ctx, inode, set, sggidclearmode, attr)
}

type countingSetAttrBatchMeta struct {
	meta.Meta

	mu           sync.Mutex
	batchLens    []int
	setAttrCalls atomic.Int64
}

func (m *countingSetAttrBatchMeta) SetAttr(ctx meta.Context, inode meta.Ino, set uint16, sggidclearmode uint8, attr *meta.Attr) syscall.Errno {
	m.setAttrCalls.Add(1)
	return m.Meta.SetAttr(ctx, inode, set, sggidclearmode, attr)
}

func (m *countingSetAttrBatchMeta) SetAttrBatch(ctx meta.Context, entries []meta.SetAttrBatchEntry) (int, syscall.Errno) {
	m.mu.Lock()
	m.batchLens = append(m.batchLens, len(entries))
	m.mu.Unlock()
	for i := range entries {
		attr := entries[i].Attr
		st := m.Meta.SetAttr(ctx, entries[i].Inode, entries[i].Set, 0, &attr)
		if st != 0 && st != syscall.ENOENT {
			return i, st
		}
	}
	return len(entries), 0
}

func (m *countingSetAttrBatchMeta) maxBatchLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	maxLen := 0
	for _, n := range m.batchLens {
		if n > maxLen {
			maxLen = n
		}
	}
	return maxLen
}

type unsupportedSetAttrBatchMeta struct {
	meta.Meta

	batchCalls   atomic.Int64
	setAttrCalls atomic.Int64
}

func (m *unsupportedSetAttrBatchMeta) SetAttr(ctx meta.Context, inode meta.Ino, set uint16, sggidclearmode uint8, attr *meta.Attr) syscall.Errno {
	m.setAttrCalls.Add(1)
	return m.Meta.SetAttr(ctx, inode, set, sggidclearmode, attr)
}

func (m *unsupportedSetAttrBatchMeta) SetAttrBatch(ctx meta.Context, entries []meta.SetAttrBatchEntry) (int, syscall.Errno) {
	m.batchCalls.Add(1)
	return 0, syscall.ENOTSUP
}

type countingMknodBatchMeta struct {
	meta.Meta

	mu                 sync.Mutex
	batchLens          []int
	mknodReservedCalls atomic.Int64
}

func (m *countingMknodBatchMeta) ReserveInode(ctx meta.Context, inode *meta.Ino) syscall.Errno {
	reserver, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return reserver.ReserveInode(ctx, inode)
}

func (m *countingMknodBatchMeta) MknodReserved(ctx meta.Context, parent meta.Ino, name string, typ uint8, mode, cumask uint16, rdev uint32, path string, inode meta.Ino, attr *meta.Attr) syscall.Errno {
	m.mknodReservedCalls.Add(1)
	committer, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return committer.MknodReserved(ctx, parent, name, typ, mode, cumask, rdev, path, inode, attr)
}

func (m *countingMknodBatchMeta) MknodReservedBatch(ctx meta.Context, entries []meta.MknodReservedBatchEntry) (int, syscall.Errno) {
	m.mu.Lock()
	m.batchLens = append(m.batchLens, len(entries))
	m.mu.Unlock()
	committer, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return 0, syscall.ENOTSUP
	}
	for i := range entries {
		attr := entries[i].Attr
		gids := entries[i].Gids
		if len(gids) == 0 {
			gids = []uint32{entries[i].Uid}
		}
		opCtx := meta.NewContext(0, entries[i].Uid, gids)
		st := committer.MknodReserved(opCtx, entries[i].Parent, entries[i].Name, entries[i].Typ, entries[i].Mode, entries[i].Cumask, entries[i].Rdev, entries[i].Path, entries[i].Inode, &attr)
		if st != 0 {
			return i, st
		}
	}
	return len(entries), 0
}

func (m *countingMknodBatchMeta) maxBatchLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	maxLen := 0
	for _, n := range m.batchLens {
		if n > maxLen {
			maxLen = n
		}
	}
	return maxLen
}

type unsupportedMknodBatchMeta struct {
	meta.Meta

	batchCalls         atomic.Int64
	mknodReservedCalls atomic.Int64
}

func (m *unsupportedMknodBatchMeta) ReserveInode(ctx meta.Context, inode *meta.Ino) syscall.Errno {
	reserver, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return reserver.ReserveInode(ctx, inode)
}

func (m *unsupportedMknodBatchMeta) MknodReserved(ctx meta.Context, parent meta.Ino, name string, typ uint8, mode, cumask uint16, rdev uint32, path string, inode meta.Ino, attr *meta.Attr) syscall.Errno {
	m.mknodReservedCalls.Add(1)
	committer, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return committer.MknodReserved(ctx, parent, name, typ, mode, cumask, rdev, path, inode, attr)
}

func (m *unsupportedMknodBatchMeta) MknodReservedBatch(ctx meta.Context, entries []meta.MknodReservedBatchEntry) (int, syscall.Errno) {
	m.batchCalls.Add(1)
	return 0, syscall.ENOTSUP
}

type countingTinyFileBatchMeta struct {
	meta.Meta

	mu                 sync.Mutex
	batchLens          []int
	tinyBatchCalls     atomic.Int64
	mknodReservedCalls atomic.Int64
	writeInlineCalls   atomic.Int64
	setAttrCalls       atomic.Int64
}

func (m *countingTinyFileBatchMeta) ReserveInode(ctx meta.Context, inode *meta.Ino) syscall.Errno {
	reserver, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return reserver.ReserveInode(ctx, inode)
}

func (m *countingTinyFileBatchMeta) MknodReserved(ctx meta.Context, parent meta.Ino, name string, typ uint8, mode, cumask uint16, rdev uint32, path string, inode meta.Ino, attr *meta.Attr) syscall.Errno {
	m.mknodReservedCalls.Add(1)
	committer, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return syscall.ENOTSUP
	}
	return committer.MknodReserved(ctx, parent, name, typ, mode, cumask, rdev, path, inode, attr)
}

func (m *countingTinyFileBatchMeta) WriteInlineSlice(ctx meta.Context, inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtime time.Time, payload []byte) syscall.Errno {
	m.writeInlineCalls.Add(1)
	inlineWriter, ok := m.Meta.(meta.InlineSliceWriter)
	if !ok {
		return syscall.ENOTSUP
	}
	return inlineWriter.WriteInlineSlice(ctx, inode, indx, off, slice, mtime, payload)
}

func (m *countingTinyFileBatchMeta) SetAttr(ctx meta.Context, inode meta.Ino, set uint16, sggidclearmode uint8, attr *meta.Attr) syscall.Errno {
	m.setAttrCalls.Add(1)
	return m.Meta.SetAttr(ctx, inode, set, sggidclearmode, attr)
}

func (m *countingTinyFileBatchMeta) TinyFileBatch(ctx meta.Context, entries []meta.TinyFileBatchEntry) (int, syscall.Errno) {
	m.tinyBatchCalls.Add(1)
	m.mu.Lock()
	m.batchLens = append(m.batchLens, len(entries))
	m.mu.Unlock()
	committer, ok := m.Meta.(reservedMknodMeta)
	if !ok {
		return 0, syscall.ENOTSUP
	}
	inlineStore, ok := m.Meta.(meta.InlineSliceStore)
	if !ok {
		return 0, syscall.ENOTSUP
	}
	for i := range entries {
		entry := entries[i]
		mknod := entry.Mknod
		attr := mknod.Attr
		gids := mknod.Gids
		if len(gids) == 0 {
			gids = []uint32{mknod.Uid}
		}
		opCtx := meta.NewContext(0, mknod.Uid, gids)
		if st := committer.MknodReserved(opCtx, mknod.Parent, mknod.Name, mknod.Typ, mknod.Mode, mknod.Cumask, mknod.Rdev, mknod.Path, mknod.Inode, &attr); st != 0 {
			return i, st
		}
		if st := inlineStore.StoreInlineSlice(ctx, entry.Slice.Id, entry.Payload[:entry.Slice.Len]); st != 0 {
			return i, st
		}
		mtime := time.Unix(entry.MtimeUnix, int64(entry.MtimeNsec))
		if entry.MtimeUnix == 0 && entry.MtimeNsec == 0 {
			mtime = time.Now()
		}
		if st := m.Meta.Write(ctx, mknod.Inode, entry.Indx, entry.Off, entry.Slice, mtime); st != 0 {
			return i, st
		}
		if entry.HasSetAttr {
			finalAttr := entry.FinalAttr
			if st := m.Meta.SetAttr(ctx, mknod.Inode, entry.Set, 0, &finalAttr); st != 0 {
				return i, st
			}
		}
	}
	return len(entries), 0
}

func (m *countingTinyFileBatchMeta) maxBatchLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	maxLen := 0
	for _, n := range m.batchLens {
		if n > maxLen {
			maxLen = n
		}
	}
	return maxLen
}

type countingRenameBatchMeta struct {
	meta.Meta

	mu          sync.Mutex
	batchLens   []int
	renameCalls atomic.Int64
}

func (m *countingRenameBatchMeta) Rename(ctx meta.Context, parentSrc meta.Ino, nameSrc string, parentDst meta.Ino, nameDst string, flags uint32, inode *meta.Ino, attr *meta.Attr) syscall.Errno {
	m.renameCalls.Add(1)
	return m.Meta.Rename(ctx, parentSrc, nameSrc, parentDst, nameDst, flags, inode, attr)
}

func (m *countingRenameBatchMeta) RenameBatch(ctx meta.Context, entries []meta.RenameBatchEntry) (int, syscall.Errno) {
	m.mu.Lock()
	m.batchLens = append(m.batchLens, len(entries))
	m.mu.Unlock()
	for i := range entries {
		st := m.Meta.Rename(ctx, entries[i].Parent, entries[i].Name, entries[i].NewParent, entries[i].NewName, entries[i].Flags, nil, nil)
		if st != 0 {
			return i, st
		}
	}
	return len(entries), 0
}

func (m *countingRenameBatchMeta) maxBatchLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	maxLen := 0
	for _, n := range m.batchLens {
		if n > maxLen {
			maxLen = n
		}
	}
	return maxLen
}

type unsupportedRenameBatchMeta struct {
	meta.Meta

	batchCalls  atomic.Int64
	renameCalls atomic.Int64
}

type countingUnlinkBatchMeta struct {
	meta.Meta

	mu          sync.Mutex
	batchLens   []int
	batchStatus syscall.Errno
	unlinks     atomic.Int64
}

func (m *countingUnlinkBatchMeta) Unlink(ctx meta.Context, parent meta.Ino, name string, skipCheckTrash ...bool) syscall.Errno {
	m.unlinks.Add(1)
	return m.Meta.Unlink(ctx, parent, name, skipCheckTrash...)
}

func (m *countingUnlinkBatchMeta) BatchUnlink(ctx meta.Context, parent meta.Ino, entries []*meta.Entry, count *uint64, skipCheckTrash bool) syscall.Errno {
	m.mu.Lock()
	m.batchLens = append(m.batchLens, len(entries))
	m.mu.Unlock()
	if m.batchStatus != 0 {
		return m.batchStatus
	}
	return m.Meta.BatchUnlink(ctx, parent, entries, count, skipCheckTrash)
}

func (m *countingUnlinkBatchMeta) maxBatchLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	maxLen := 0
	for _, n := range m.batchLens {
		if n > maxLen {
			maxLen = n
		}
	}
	return maxLen
}

func (m *unsupportedRenameBatchMeta) Rename(ctx meta.Context, parentSrc meta.Ino, nameSrc string, parentDst meta.Ino, nameDst string, flags uint32, inode *meta.Ino, attr *meta.Attr) syscall.Errno {
	m.renameCalls.Add(1)
	return m.Meta.Rename(ctx, parentSrc, nameSrc, parentDst, nameDst, flags, inode, attr)
}

func (m *unsupportedRenameBatchMeta) RenameBatch(ctx meta.Context, entries []meta.RenameBatchEntry) (int, syscall.Errno) {
	m.batchCalls.Add(1)
	return 0, syscall.ENOTSUP
}

type countingWriteMeta struct {
	meta.Meta

	writeCalls atomic.Int64
}

func (m *countingWriteMeta) Write(ctx meta.Context, inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtime time.Time) syscall.Errno {
	m.writeCalls.Add(1)
	return m.Meta.Write(ctx, inode, indx, off, slice, mtime)
}

type countingInlineWriteBatchMeta struct {
	meta.Meta

	mu        sync.Mutex
	batchLens []int
}

func (m *countingInlineWriteBatchMeta) WriteInlineSliceOnceBatch(ctx meta.Context, entries []meta.InlineSliceWriteEntry) (int, syscall.Errno) {
	m.mu.Lock()
	m.batchLens = append(m.batchLens, len(entries))
	m.mu.Unlock()
	inlineStore, ok := m.Meta.(meta.InlineSliceStore)
	if !ok {
		return 0, syscall.ENOTSUP
	}
	for i := range entries {
		entry := entries[i]
		if st := inlineStore.StoreInlineSlice(ctx, entry.Slice.Id, entry.Payload[:entry.Slice.Len]); st != 0 {
			return i, st
		}
		mtime := time.Unix(entry.MtimeUnix, int64(entry.MtimeNsec))
		if entry.MtimeUnix == 0 && entry.MtimeNsec == 0 {
			mtime = time.Now()
		}
		if st := m.Meta.Write(ctx, entry.Inode, entry.Indx, entry.Off, entry.Slice, mtime); st != 0 {
			return i, st
		}
	}
	return len(entries), 0
}

func (m *countingInlineWriteBatchMeta) maxBatchLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	maxLen := 0
	for _, n := range m.batchLens {
		if n > maxLen {
			maxLen = n
		}
	}
	return maxLen
}

type enoentReadMeta struct {
	meta.Meta
}

func (m *enoentReadMeta) Read(ctx meta.Context, inode meta.Ino, indx uint32, slices *[]meta.Slice) syscall.Errno {
	return syscall.ENOENT
}

type enoentWriteMeta struct {
	meta.Meta
}

func (m *enoentWriteMeta) Read(ctx meta.Context, inode meta.Ino, indx uint32, slices *[]meta.Slice) syscall.Errno {
	*slices = nil
	return 0
}

func (m *enoentWriteMeta) Write(ctx meta.Context, inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtim time.Time) syscall.Errno {
	return syscall.ENOENT
}

type enoentAccessMeta struct {
	meta.Meta
}

func (m *enoentAccessMeta) Access(ctx meta.Context, inode meta.Ino, mmask uint8, attr *meta.Attr) syscall.Errno {
	return syscall.ENOENT
}

type enoentGetAttrMeta struct {
	meta.Meta
}

func (m *enoentGetAttrMeta) GetAttr(ctx meta.Context, inode meta.Ino, attr *meta.Attr) syscall.Errno {
	return syscall.ENOENT
}

type countingCheckSetAttrMeta struct {
	meta.Meta

	checkSetAttrCalls atomic.Int64
}

func (m *countingCheckSetAttrMeta) CheckSetAttr(ctx meta.Context, inode meta.Ino, set uint16, attr meta.Attr) syscall.Errno {
	m.checkSetAttrCalls.Add(1)
	return m.Meta.CheckSetAttr(ctx, inode, set, attr)
}

func installMetaWALForTest(t *testing.T, v *VFS, m meta.Meta) string {
	t.Helper()
	return installMetaWALForTestWithSync(t, v, m, "")
}

func installMetaWALForTestWithSync(t *testing.T, v *VFS, m meta.Meta, syncMode string) string {
	t.Helper()
	dir := t.TempDir()
	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dir
	conf.MetaWALSync = syncMode
	overlay, err := newMetaLocalWAL(&conf, m)
	if err != nil {
		t.Fatalf("create meta WAL overlay: %s", err)
	}
	v.metaOverlay = overlay
	if v.metaOverlay == nil {
		t.Fatal("meta WAL overlay was not created")
	}
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.metaWAL = v.metaOverlay
		dw.metaWAL.SetLocalPendingSliceReader(v.reader)
	}
	t.Cleanup(func() {
		if err := v.metaOverlay.Close(); err != nil {
			t.Fatalf("close meta WAL: %s", err)
		}
	})
	return dir
}

func newManualMetaWALForTest(t *testing.T, m meta.Meta, reader DataReader) (*metaLocalWAL, string) {
	t.Helper()
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, metaWALFileName)
	f, err := os.OpenFile(jsonPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatalf("open json wal: %s", err)
	}
	bf, err := os.OpenFile(filepath.Join(dir, metaWALBinaryFileName), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		_ = f.Close()
		t.Fatalf("open binary wal: %s", err)
	}
	w := &metaLocalWAL{
		m:                m,
		path:             jsonPath,
		file:             f,
		binFile:          bf,
		nextSeq:          1,
		entries:          make(map[meta.Ino]map[string]*meta.Entry),
		inflight:         make(map[uint64]*metaWALRecord),
		tinyFileHolds:    make(map[meta.Ino]uint64),
		tinyFileWaited:   make(map[uint64]bool),
		tinyFileReadyAt:  make(map[uint64]time.Time),
		parents:          make(map[meta.Ino]metaWALParentName),
		knownDirs:        map[meta.Ino]bool{meta.RootInode: false},
		createdDirs:      make(map[meta.Ino]bool),
		dirtyAttrs:       make(map[meta.Ino]bool),
		attrVisibleUntil: make(map[meta.Ino]time.Time),
		openAttrUntil:    make(map[meta.Ino]time.Time),
		syncMode:         metaWALSyncModeDurable,
	}
	w.cond = sync.NewCond(&w.mu)
	w.SetLocalPendingSliceReader(reader)
	t.Cleanup(func() {
		_ = f.Close()
		_ = bf.Close()
	})
	return w, jsonPath
}

func createMetaWALTestFile(t *testing.T, v *VFS, ctx Context) (*meta.Entry, *meta.Entry) {
	t.Helper()
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	file, st := v.Mknod(ctx, dir.Inode, "tmp", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	return dir, file
}

func waitMetaWALStarted(t *testing.T, ch <-chan struct{}, op string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("%s did not reach backend", op)
	}
}

func releaseMetaWALHandleAndWait(t *testing.T, v *VFS, ctx Context, inode meta.Ino, fh uint64) {
	t.Helper()
	v.Release(ctx, inode, fh)
	deadline := time.Now().Add(3 * time.Second)
	for len(v.findAllHandles(inode)) > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if handles := len(v.findAllHandles(inode)); handles != 0 {
		t.Fatalf("inode %d still has %d handles after release", inode, handles)
	}
}

func TestMetaLocalWALRenameVisibleBeforeRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		renameHit:  make(chan struct{}),
		renameWait: make(chan struct{}),
	}
	installMetaWALForTest(t, v, blocking)
	renameReleased := false
	t.Cleanup(func() {
		if !renameReleased {
			close(blocking.renameWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)

	if st := v.Rename(ctx, dir.Inode, "tmp", dir.Inode, "final", 0); st != 0 {
		t.Fatalf("rename: %s", st)
	}
	waitMetaWALStarted(t, blocking.renameHit, "rename")
	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "final", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend final before release: %s", st)
	}
	entry, st := v.Lookup(ctx, dir.Inode, "final")
	if st != 0 {
		t.Fatalf("overlay lookup final: %s", st)
	}
	if entry.Inode != file.Inode {
		t.Fatalf("overlay final inode = %d, want %d", entry.Inode, file.Inode)
	}
	if _, st = v.Lookup(ctx, dir.Inode, "tmp"); st != syscall.ENOENT {
		t.Fatalf("overlay lookup tmp: %s", st)
	}

	close(blocking.renameWait)
	renameReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "final", &ino, &attr, false); st != 0 {
		t.Fatalf("backend final after flush: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend final inode = %d, want %d", ino, file.Inode)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend tmp after flush: %s", st)
	}
}

func TestMetaLocalWALRenameFallbackFlushesPendingSourceWrite(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:            v.Meta,
		renameHit:       make(chan struct{}),
		renameWait:      make(chan struct{}),
		storeInlineHit:  make(chan struct{}),
		storeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	v.StoreInodeCache = func(ino meta.Ino, off uint64, data []byte) syscall.Errno {
		return 0
	}
	renameReleased := false
	storeReleased := false
	t.Cleanup(func() {
		if !storeReleased {
			close(blocking.storeInlineWait)
		}
		if !renameReleased {
			close(blocking.renameWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	var headIno meta.Ino
	var headAttr meta.Attr
	if st := blocking.Meta.Mknod(ctx, meta.RootInode, "HEAD", meta.TypeFile, 0644, 0, 0, "", &headIno, &headAttr); st != 0 {
		t.Fatalf("backend HEAD mknod: %s", st)
	}
	if _, st := v.Lookup(ctx, meta.RootInode, "HEAD"); st != 0 {
		t.Fatalf("record HEAD lookup: %s", st)
	}
	if _, st := v.Lookup(ctx, meta.RootInode, "HEAD.lock"); st != syscall.ENOENT {
		t.Fatalf("preflight HEAD.lock lookup: %s", st)
	}

	entry, fh, st := v.Create(ctx, meta.RootInode, "HEAD.lock", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create HEAD.lock: %s", st)
	}
	payload := make([]byte, 256)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write HEAD.lock: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush HEAD.lock: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	waitMetaWALStarted(t, blocking.storeInlineHit, "HEAD.lock store_inline")

	renameDone := make(chan syscall.Errno, 1)
	go func() {
		renameDone <- v.Rename(ctx, meta.RootInode, "HEAD.lock", meta.RootInode, "HEAD", 0)
	}()
	select {
	case <-blocking.renameHit:
		t.Fatal("remote rename reached before pending source write_inline was released")
	case <-time.After(200 * time.Millisecond):
	}

	close(blocking.storeInlineWait)
	storeReleased = true
	waitMetaWALStarted(t, blocking.renameHit, "rename after source flush")
	close(blocking.renameWait)
	renameReleased = true
	select {
	case st := <-renameDone:
		if st != 0 {
			t.Fatalf("rename after source flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("rename did not finish after source write and backend rename were released")
	}
}

func TestMetaLocalWALMkdirRecordsCreatedDirForAsyncChildCreate(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:      v.Meta,
		mknodHit:  make(chan struct{}),
		mknodWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTest(t, v, blocking)
	mknodReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	if _, st := v.Lookup(ctx, meta.RootInode, "sync-dir"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup: %s", st)
	}
	dir, st := v.Mkdir(ctx, meta.RootInode, "sync-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	waitMetaWALStarted(t, blocking.mknodHit, "mkdir")
	var dirIno meta.Ino
	var dirAttr meta.Attr
	if st := blocking.Meta.Lookup(ctx, meta.RootInode, "sync-dir", &dirIno, &dirAttr, false); st != syscall.ENOENT {
		t.Fatalf("backend dir lookup before release: %s", st)
	}
	gotDir, st := v.Lookup(ctx, meta.RootInode, "sync-dir")
	if st != 0 {
		t.Fatalf("overlay dir lookup: %s", st)
	}
	if gotDir.Inode != dir.Inode {
		t.Fatalf("overlay dir inode = %d, want %d", gotDir.Inode, dir.Inode)
	}

	entry, fh, st := v.Create(ctx, dir.Inode, "async-child", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create child: %s", st)
	}

	var ino meta.Ino
	var attr meta.Attr
	if st := blocking.Meta.Lookup(ctx, dir.Inode, "async-child", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend child lookup before release: %s", st)
	}
	got, st := v.Lookup(ctx, dir.Inode, "async-child")
	if st != 0 {
		t.Fatalf("overlay child lookup: %s", st)
	}
	if got.Inode != entry.Inode {
		t.Fatalf("overlay child inode = %d, want %d", got.Inode, entry.Inode)
	}
	v.Release(ctx, entry.Inode, fh)

	close(blocking.mknodWait)
	mknodReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if st := blocking.Meta.Lookup(ctx, meta.RootInode, "sync-dir", &dirIno, &dirAttr, false); st != 0 {
		t.Fatalf("backend dir lookup after flush: %s", st)
	}
	if dirIno != dir.Inode {
		t.Fatalf("backend dir inode = %d, want %d", dirIno, dir.Inode)
	}
	if st := blocking.Meta.Lookup(ctx, dir.Inode, "async-child", &ino, &attr, false); st != 0 {
		t.Fatalf("backend child lookup after flush: %s", st)
	}
	if ino != entry.Inode {
		t.Fatalf("backend child inode = %d, want %d", ino, entry.Inode)
	}
}

func TestMetaLocalWALCreateVisibleBeforeRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:      v.Meta,
		mknodHit:  make(chan struct{}),
		mknodWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTest(t, v, blocking)
	mknodReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	if _, st := v.Lookup(ctx, meta.RootInode, "async-file"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup: %s", st)
	}
	entry, fh, st := v.Create(ctx, meta.RootInode, "async-file", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	v.metaOverlay.ReleaseTinyFileHold(entry.Inode)
	waitMetaWALStarted(t, blocking.mknodHit, "mknod")

	var ino meta.Ino
	var attr meta.Attr
	if st := blocking.Meta.Lookup(ctx, meta.RootInode, "async-file", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend lookup before release: %s", st)
	}
	got, st := v.Lookup(ctx, meta.RootInode, "async-file")
	if st != 0 {
		t.Fatalf("overlay lookup: %s", st)
	}
	if got.Inode != entry.Inode {
		t.Fatalf("overlay inode = %d, want %d", got.Inode, entry.Inode)
	}
	v.Release(ctx, entry.Inode, fh)

	close(blocking.mknodWait)
	mknodReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if st := blocking.Meta.Lookup(ctx, meta.RootInode, "async-file", &ino, &attr, false); st != 0 {
		t.Fatalf("backend lookup after flush: %s", st)
	}
	if ino != entry.Inode {
		t.Fatalf("backend inode = %d, want %d", ino, entry.Inode)
	}
}

func TestMetaLocalWALGitCreateUsesLocalWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:      v.Meta,
		mknodHit:  make(chan struct{}),
		mknodWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	mknodReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}

	done := make(chan struct {
		entry *meta.Entry
		st    syscall.Errno
	}, 1)
	go func() {
		entry, fh, st := v.Create(ctx, gitDir.Inode, "config", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if st == 0 {
			v.Release(ctx, entry.Inode, fh)
		}
		done <- struct {
			entry *meta.Entry
			st    syscall.Errno
		}{entry: entry, st: st}
	}()
	select {
	case res := <-done:
		if res.st != 0 {
			t.Fatalf(".git create: %s", res.st)
		}
		if res.entry == nil {
			t.Fatal(".git create returned nil entry")
		}
	case <-time.After(3 * time.Second):
		t.Fatal(".git create did not return before backend mknod was released")
	}
	waitMetaWALStarted(t, blocking.mknodHit, ".git mknod")

	close(blocking.mknodWait)
	mknodReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}

	var ino meta.Ino
	var attr meta.Attr
	if st := blocking.Meta.Lookup(ctx, gitDir.Inode, "config", &ino, &attr, false); st != 0 {
		t.Fatalf("backend .git/config after create: %s", st)
	}
}

func TestMetaLocalWALCreateThenInlineWriteVisibleBeforeRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:      v.Meta,
		mknodHit:  make(chan struct{}),
		mknodWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	mknodReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	if _, st := v.Lookup(ctx, meta.RootInode, "async-inline"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup: %s", st)
	}
	entry, fh, st := v.Create(ctx, meta.RootInode, "async-inline", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	payload := make([]byte, 256)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	waitMetaWALStarted(t, blocking.mknodHit, "tiny transaction mknod")
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush waited for backend mknod")
	}
	buf := make([]byte, len(payload))
	n, st := v.Read(ctx, entry.Inode, buf, 0, fh)
	if st != 0 {
		t.Fatalf("read before backend mknod: %s", st)
	}
	if n != len(payload) || string(buf) != string(payload) {
		t.Fatalf("read before backend mknod mismatch: n=%d got=%q want=%q", n, buf, payload)
	}

	close(blocking.mknodWait)
	mknodReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
	v.Release(ctx, entry.Inode, fh)
	var slices []meta.Slice
	if st := blocking.Meta.Read(meta.Background(), entry.Inode, 0, &slices); st != 0 {
		t.Fatalf("backend read after flush: %s", st)
	}
	if len(slices) != 1 || !meta.IsInlineSliceID(slices[0].Id) {
		t.Fatalf("backend inline slices after flush: %+v", slices)
	}
}

func TestMetaLocalWALUnlinkVisibleBeforeRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	installMetaWALForTest(t, v, blocking)
	unlinkReleased := false
	t.Cleanup(func() {
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)

	if st := v.Unlink(ctx, dir.Inode, "tmp"); st != 0 {
		t.Fatalf("unlink: %s", st)
	}
	waitMetaWALStarted(t, blocking.unlinkHit, "unlink")
	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != 0 {
		t.Fatalf("backend tmp before release: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend tmp inode = %d, want %d", ino, file.Inode)
	}
	if _, st := v.Lookup(ctx, dir.Inode, "tmp"); st != syscall.ENOENT {
		t.Fatalf("overlay lookup tmp: %s", st)
	}

	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend tmp after flush: %s", st)
	}
}

func TestMetaLocalWALLinkUsesLocalWALByDefault(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:     v.Meta,
		linkHit:  make(chan struct{}),
		linkWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTest(t, v, blocking)
	linkReleased := false
	t.Cleanup(func() {
		if !linkReleased {
			close(blocking.linkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)

	done := make(chan syscall.Errno, 1)
	go func() {
		_, st := v.Link(ctx, file.Inode, dir.Inode, "final")
		done <- st
	}()
	waitMetaWALStarted(t, blocking.linkHit, "link")
	select {
	case st := <-done:
		if st != 0 {
			t.Fatalf("local link: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("link waited for backend commit")
	}
	entry, st := v.Lookup(ctx, dir.Inode, "final")
	if st != 0 || entry == nil || entry.Inode != file.Inode {
		t.Fatalf("overlay final before backend commit: entry=%+v errno=%s", entry, st)
	}

	close(blocking.linkWait)
	linkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush link: %s", err)
	}

	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "final", &ino, &attr, false); st != 0 {
		t.Fatalf("backend final after link: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend final inode = %d, want %d", ino, file.Inode)
	}
}

func TestMetaLocalWALTryLinkRequiresKnownAbsentDestination(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	file, st := v.Mknod(ctx, dir.Inode, "tmp", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod tmp: %s", st)
	}
	if st := v.metaOverlay.Flush(); st != nil {
		t.Fatalf("flush setup wal: %s", st)
	}

	w := &metaLocalWAL{
		entries:     make(map[meta.Ino]map[string]*meta.Entry),
		parents:     make(map[meta.Ino]metaWALParentName),
		knownDirs:   map[meta.Ino]bool{dir.Inode: true},
		createdDirs: make(map[meta.Ino]bool),
	}
	w.recordEntryLocked(meta.RootInode, "d", dir)
	w.recordEntryLocked(dir.Inode, "tmp", file)
	if _, ok := w.TryLink(file.Inode, dir.Inode, "final", &meta.Attr{}); ok {
		t.Fatal("TryLink accepted an unknown destination in a merely known directory")
	}
}

func TestMetaLocalWALLookupKnowsMissingNamesOnlyInCreatedDirs(t *testing.T) {
	w := &metaLocalWAL{
		entries:     make(map[meta.Ino]map[string]*meta.Entry),
		parents:     make(map[meta.Ino]metaWALParentName),
		knownDirs:   make(map[meta.Ino]bool),
		createdDirs: make(map[meta.Ino]bool),
	}
	w.RecordCreatedDir(10)
	w.knownDirs[11] = true
	w.entries[11] = make(map[string]*meta.Entry)

	if entry, st, ok := w.Lookup(10, "missing"); !ok || st != syscall.ENOENT || entry != nil {
		t.Fatalf("created dir missing lookup = (%+v, %s, %t), want (nil, ENOENT, true)", entry, st, ok)
	}
	if entry, st, ok := w.Lookup(11, "missing"); ok || st != 0 || entry != nil {
		t.Fatalf("known dir missing lookup = (%+v, %s, %t), want remote fallback", entry, st, ok)
	}

	file := &meta.Entry{Inode: 12, Attr: &meta.Attr{Typ: meta.TypeFile, Mode: 0644, Full: true}}
	w.RecordEntry(10, "present", file)
	entry, st, ok := w.Lookup(10, "present")
	if !ok || st != 0 || entry == nil || entry.Inode != file.Inode {
		t.Fatalf("created dir present lookup = (%+v, %s, %t)", entry, st, ok)
	}
}

func TestMetaLocalWALHardlinkAliasIndexTracksUpdatesAndDeletes(t *testing.T) {
	w := &metaLocalWAL{
		entries: make(map[meta.Ino]map[string]*meta.Entry),
		parents: make(map[meta.Ino]metaWALParentName),
		aliases: make(map[meta.Ino]map[metaWALParentName]struct{}),
	}
	file := &meta.Entry{Inode: 7, Attr: &meta.Attr{Typ: meta.TypeFile, Mode: 0644, Nlink: 2, Length: 3, Full: true}}
	w.recordEntryLocked(1, "first", file)
	w.recordEntryLocked(2, "second", file)
	if got := len(w.aliases[file.Inode]); got != 2 {
		t.Fatalf("alias count = %d, want 2", got)
	}

	updated := *file.Attr
	updated.Mode = 0600
	updated.Length = 9
	w.RecordDirtyAttr(file.Inode, &updated)
	for parent, name := range map[meta.Ino]string{1: "first", 2: "second"} {
		entry, st, ok := w.Lookup(parent, name)
		if !ok || st != 0 || entry == nil || entry.Attr == nil {
			t.Fatalf("lookup %d/%s: entry=%+v errno=%s known=%v", parent, name, entry, st, ok)
		}
		if entry.Attr.Mode != updated.Mode || entry.Attr.Length != updated.Length {
			t.Fatalf("attr %d/%s = mode %04o length %d, want %04o/%d", parent, name, entry.Attr.Mode, entry.Attr.Length, updated.Mode, updated.Length)
		}
	}

	w.RecordDelete(2, "second")
	if got := len(w.aliases[file.Inode]); got != 1 {
		t.Fatalf("alias count after delete = %d, want 1", got)
	}
	parent, name, ok := w.ParentName(file.Inode)
	if !ok || parent != 1 || name != "first" {
		t.Fatalf("primary alias after delete = %d/%s known=%v, want 1/first", parent, name, ok)
	}
	if !w.PatchAttr(file.Inode, 12, time.Unix(123, 456)) {
		t.Fatal("PatchAttr did not find remaining alias")
	}
	entry, st, ok := w.Lookup(1, "first")
	if !ok || st != 0 || entry.Attr.Length != 12 || entry.Attr.Mtime != 123 || entry.Attr.Mtimensec != 456 {
		t.Fatalf("remaining alias after patch: entry=%+v errno=%s known=%v", entry, st, ok)
	}
}

func TestMetaLocalWALLinkWithOpenSourceHandleUsesLocalWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:     v.Meta,
		linkHit:  make(chan struct{}),
		linkWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTest(t, v, blocking)
	linkReleased := false
	t.Cleanup(func() {
		if !linkReleased {
			close(blocking.linkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	entry, fh, st := v.Create(ctx, dir.Inode, "tmp", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create tmp: %s", st)
	}
	if st := v.Write(ctx, entry.Inode, []byte("payload"), 0, fh); st != 0 {
		t.Fatalf("write tmp: %s", st)
	}
	setattrDone := make(chan syscall.Errno, 1)
	go func() {
		_, st := v.SetAttr(ctx, entry.Inode, meta.SetAttrMode, fh, 0444, 0, 0, 0, 0, 0, 0, 0)
		setattrDone <- st
	}()
	select {
	case st := <-setattrDone:
		if st != 0 {
			t.Fatalf("setattr with open source handle: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("setattr with open source handle did not return from local WAL")
	}

	if _, st := v.Link(ctx, entry.Inode, dir.Inode, "final"); st != 0 {
		t.Fatalf("link with open source handle: %s", st)
	}
	select {
	case <-blocking.linkHit:
		t.Fatal("backend link started before the open source was flushed")
	case <-time.After(50 * time.Millisecond):
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush source: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	waitMetaWALStarted(t, blocking.linkHit, "link")
	close(blocking.linkWait)
	linkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush link WAL: %s", err)
	}
}

func TestMetaLocalWALHardlinkReadBeforeRemoteCreate(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "git-objects", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	blocking := &blockingMeta{
		Meta:      v.Meta,
		mknodHit:  make(chan struct{}),
		mknodWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	mknodReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})
	if _, st := v.Lookup(ctx, meta.RootInode, "git-objects"); st != 0 {
		t.Fatalf("lookup parent: %s", st)
	}
	v.metaOverlay.RecordLookup(dir.Inode, "tmp_obj", nil, syscall.ENOENT)
	v.metaOverlay.RecordLookup(dir.Inode, "final", nil, syscall.ENOENT)

	entry, fh, st := v.Create(ctx, dir.Inode, "tmp_obj", 0444, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create tmp: %s", st)
	}
	payload := []byte("git loose object payload")
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write tmp: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush tmp: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	waitMetaWALStarted(t, blocking.mknodHit, "pending create")

	if _, st := v.Link(ctx, entry.Inode, dir.Inode, "final"); st != 0 {
		t.Fatalf("link final: %s", st)
	}
	if st := v.Unlink(ctx, dir.Inode, "tmp_obj"); st != 0 {
		t.Fatalf("unlink tmp: %s", st)
	}
	opened, readFH, st := v.Open(ctx, entry.Inode, syscall.O_RDONLY)
	if st != 0 {
		t.Fatalf("open final before remote create: %s", st)
	}
	if opened == nil || opened.Attr == nil || opened.Attr.Length != uint64(len(payload)) {
		t.Fatalf("open final attr = %+v, want length %d", opened, len(payload))
	}
	buf := make([]byte, len(payload))
	n, st := v.Read(ctx, entry.Inode, buf, 0, readFH)
	if st != 0 || n != len(payload) || string(buf) != string(payload) {
		t.Fatalf("read final before remote create: n=%d errno=%s data=%q", n, st, buf)
	}
	v.Release(ctx, entry.Inode, readFH)

	close(blocking.mknodWait)
	mknodReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush remote metadata: %s", err)
	}
}

func TestMetaLocalWALUnlinkWithOpenHandleKeepsDetachedAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:       v.Meta,
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	unlinkReleased := false
	t.Cleanup(func() {
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	entry, fh, st := v.Create(ctx, dir.Inode, "open", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create open: %s", st)
	}
	if st := v.Write(ctx, entry.Inode, []byte("payload"), 0, fh); st != 0 {
		t.Fatalf("write open: %s", st)
	}
	if st := v.Unlink(ctx, dir.Inode, "open"); st != 0 {
		t.Fatalf("unlink open handle: %s", st)
	}
	if _, st, ok := v.metaOverlay.Lookup(dir.Inode, "open"); !ok || st != syscall.ENOENT {
		t.Fatalf("overlay lookup after unlink = (%s,%t), want ENOENT,true", st, ok)
	}
	if attr, ok := v.metaOverlay.GetPendingAttr(entry.Inode); !ok || attr.Nlink != 0 {
		t.Fatalf("detached attr after unlink = (%+v,%t), want nlink=0", attr, ok)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush detached file: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	waitMetaWALStarted(t, blocking.unlinkHit, "unlink")
	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush unlink WAL: %s", err)
	}
	var inode meta.Ino
	if st := blocking.Meta.Lookup(ctx, dir.Inode, "open", &inode, &meta.Attr{}, false); st != syscall.ENOENT {
		t.Fatalf("backend lookup after unlink = %s, want ENOENT", st)
	}
}

func TestMetaLocalWALSetAttrAfterUnlinkUsesDetachedAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	unlinkReleased := false
	t.Cleanup(func() {
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	entry, st := v.Mknod(ctx, dir.Inode, "old", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod old: %s", st)
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush setup: %s", err)
	}
	if st := v.Unlink(ctx, dir.Inode, "old"); st != 0 {
		t.Fatalf("unlink old: %s", st)
	}
	waitMetaWALStarted(t, blocking.unlinkHit, "unlink")

	mtime := time.Now().Add(time.Second)
	setattrDone := make(chan syscall.Errno, 1)
	go func() {
		_, st := v.SetAttr(ctx, entry.Inode, meta.SetAttrMtime|metaWALFattrCtime, 0, 0, 0, 0, 0, mtime.Unix(), 0, uint32(mtime.Nanosecond()), 0)
		setattrDone <- st
	}()
	select {
	case st := <-setattrDone:
		if st != 0 {
			t.Fatalf("setattr after unlink: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("setattr after unlink waited for remote unlink")
	}
	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush unlink WAL: %s", err)
	}
}

func TestMetaLocalWALGitObjectsLinkUnlinkUsesLocalWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		linkHit:    make(chan struct{}),
		linkWait:   make(chan struct{}),
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	linkReleased := false
	unlinkReleased := false
	t.Cleanup(func() {
		if !linkReleased {
			close(blocking.linkWait)
		}
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}
	objectsDir, st := v.Mkdir(ctx, gitDir.Inode, "objects", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir objects: %s", st)
	}
	fanoutDir, st := v.Mkdir(ctx, objectsDir.Inode, "ab", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir fanout: %s", st)
	}
	entry, fh, st := v.Create(ctx, fanoutDir.Inode, "tmp_obj", 0444, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create tmp object: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush setup: %s", err)
	}

	linkDone := make(chan syscall.Errno, 1)
	go func() {
		_, st := v.Link(ctx, entry.Inode, fanoutDir.Inode, "final_obj")
		linkDone <- st
	}()
	select {
	case st := <-linkDone:
		if st != 0 {
			t.Fatalf("git object link: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("git object link did not return from local WAL")
	}
	waitMetaWALStarted(t, blocking.linkHit, "git object link")
	var ino meta.Ino
	var attr meta.Attr
	if st := blocking.Meta.Lookup(ctx, fanoutDir.Inode, "final_obj", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend final object before link release: %s", st)
	}
	close(blocking.linkWait)
	linkReleased = true

	unlinkDone := make(chan syscall.Errno, 1)
	go func() {
		unlinkDone <- v.Unlink(ctx, fanoutDir.Inode, "tmp_obj")
	}()
	select {
	case st := <-unlinkDone:
		if st != 0 {
			t.Fatalf("git object unlink: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("git object unlink did not return from local WAL")
	}
	waitMetaWALStarted(t, blocking.unlinkHit, "git object unlink")
	if _, st := v.Lookup(ctx, fanoutDir.Inode, "tmp_obj"); st != syscall.ENOENT {
		t.Fatalf("overlay tmp object after unlink: %s", st)
	}
	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush link/unlink: %s", err)
	}
	if st := blocking.Meta.Lookup(ctx, fanoutDir.Inode, "final_obj", &ino, &attr, false); st != 0 {
		t.Fatalf("backend final object after flush: %s", st)
	}
	if ino != entry.Inode {
		t.Fatalf("backend final inode = %d, want %d", ino, entry.Inode)
	}
	if st := blocking.Meta.Lookup(ctx, fanoutDir.Inode, "tmp_obj", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend tmp object after flush: %s", st)
	}
}

func TestHardlinkInlineWriteStoresKernelCacheForFirstReadOpen(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	installMetaWALForTestWithSync(t, v, v.Meta, metaWALSyncModeAsync)
	var cacheCalls atomic.Int64
	var cachedIno atomic.Uint64
	var cachedPayload []byte
	v.StoreInodeCache = func(ino meta.Ino, off uint64, data []byte) syscall.Errno {
		cacheCalls.Add(1)
		cachedIno.Store(uint64(ino))
		if off != 0 {
			t.Errorf("StoreInodeCache off = %d, want 0", off)
		}
		cachedPayload = append([]byte(nil), data...)
		return 0
	}
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	if _, st := v.Lookup(ctx, meta.RootInode, "final_obj"); st != syscall.ENOENT {
		t.Fatalf("preflight final lookup: %s", st)
	}
	if _, st := v.Lookup(ctx, meta.RootInode, "tmp_obj"); st != syscall.ENOENT {
		t.Fatalf("preflight tmp lookup: %s", st)
	}
	entry, fh, st := v.Create(ctx, meta.RootInode, "tmp_obj", 0444, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create tmp object: %s", st)
	}
	payload := make([]byte, 89)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write tmp object: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush tmp object: %s", st)
	}
	v.dropLocalReadCache(entry.Inode)
	if got := cacheCalls.Load(); got != 0 {
		t.Fatalf("StoreInodeCache calls before hardlink = %d, want 0", got)
	}
	localPayload, ok := v.reader.(*dataReader).localPendingInlineFile(entry.Inode, uint64(len(payload)))
	if !ok {
		t.Fatal("complete local pending inline payload was not available before hardlink")
	}
	if !bytes.Equal(localPayload, payload) {
		t.Fatalf("local pending payload = %q, want %q", localPayload, payload)
	}
	linked, st := v.Link(ctx, entry.Inode, meta.RootInode, "final_obj")
	if st != 0 {
		t.Fatalf("link final object: %s", st)
	}
	if linked.Attr.Length != uint64(len(payload)) {
		t.Fatalf("linked length = %d, want %d", linked.Attr.Length, len(payload))
	}
	if got := cacheCalls.Load(); got != 1 {
		t.Fatalf("StoreInodeCache calls after hardlink = %d, want 1 (linked length %d)", got, linked.Attr.Length)
	}
	if got := meta.Ino(cachedIno.Load()); got != entry.Inode {
		t.Fatalf("StoreInodeCache inode = %d, want %d", got, entry.Inode)
	}
	if !bytes.Equal(cachedPayload, payload) {
		t.Fatalf("StoreInodeCache payload = %q, want %q", cachedPayload, payload)
	}
	v.reader.(*dataReader).dropLocalPendingRange(entry.Inode, 0, 0, uint32(len(payload)))
	opened, readFH, st := v.Open(ctx, entry.Inode, syscall.O_RDONLY)
	if st != 0 {
		t.Fatalf("open linked object: %s", st)
	}
	if !opened.Attr.KeepCache {
		t.Fatal("first hardlink read open did not preserve the primed kernel cache")
	}
	v.Release(ctx, entry.Inode, readFH)
	v.Release(ctx, entry.Inode, fh)
}

func TestHardlinkInlineWriteDoesNotKeepCacheAfterStoreFailure(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	installMetaWALForTestWithSync(t, v, v.Meta, metaWALSyncModeAsync)
	v.StoreInodeCache = func(meta.Ino, uint64, []byte) syscall.Errno {
		return syscall.EIO
	}
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	if _, st := v.Lookup(ctx, meta.RootInode, "failed_final"); st != syscall.ENOENT {
		t.Fatalf("preflight final lookup: %s", st)
	}
	if _, st := v.Lookup(ctx, meta.RootInode, "failed_tmp"); st != syscall.ENOENT {
		t.Fatalf("preflight tmp lookup: %s", st)
	}
	entry, fh, st := v.Create(ctx, meta.RootInode, "failed_tmp", 0444, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create tmp object: %s", st)
	}
	payload := bytes.Repeat([]byte{'x'}, 89)
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write tmp object: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush tmp object: %s", st)
	}
	v.dropLocalReadCache(entry.Inode)
	if _, st := v.Link(ctx, entry.Inode, meta.RootInode, "failed_final"); st != 0 {
		t.Fatalf("link final object: %s", st)
	}
	v.reader.(*dataReader).dropLocalPendingRange(entry.Inode, 0, 0, uint32(len(payload)))
	opened, readFH, st := v.Open(ctx, entry.Inode, syscall.O_RDONLY)
	if st != 0 {
		t.Fatalf("open linked object: %s", st)
	}
	if opened.Attr.KeepCache {
		t.Fatal("hardlink read open kept cache after StoreInodeCache failed")
	}
	v.Release(ctx, entry.Inode, readFH)
	v.Release(ctx, entry.Inode, fh)
}

func TestLocalPendingInlineReadOpenKeepsKernelCache(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	installMetaWALForTestWithSync(t, v, v.Meta, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	if _, st := v.Lookup(ctx, meta.RootInode, "source.txt"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup: %s", st)
	}
	entry, fh, st := v.Create(ctx, meta.RootInode, "source.txt", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create source: %s", st)
	}
	payload := bytes.Repeat([]byte{'s'}, 96)
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write source: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush source: %s", st)
	}
	v.dropLocalReadCache(entry.Inode)
	opened, readFH, st := v.Open(ctx, entry.Inode, syscall.O_RDONLY)
	if st != 0 {
		t.Fatalf("open source: %s", st)
	}
	if !opened.Attr.KeepCache {
		t.Fatal("read open did not preserve cache for complete local inline payload")
	}
	v.Release(ctx, entry.Inode, readFH)
	v.Release(ctx, entry.Inode, fh)
}

func TestLocalReadCacheRejectsChangedSignature(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ino := meta.Ino(1234)
	attr := &meta.Attr{Typ: meta.TypeFile, Length: 96, Mtime: 10, Mtimensec: 20}
	v.markLocalReadCache(ino, attr)
	changed := *attr
	changed.Mtimensec++
	if v.consumeLocalReadCache(ino, &changed) {
		t.Fatal("local read cache accepted a changed mtime signature")
	}
	v.markLocalReadCache(ino, attr)
	changed = *attr
	changed.Length++
	if v.consumeLocalReadCache(ino, &changed) {
		t.Fatal("local read cache accepted a changed length signature")
	}
}

func TestReadSkipsWriterFlushWithoutPendingWrites(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	entry, st := v.Mknod(ctx, meta.RootInode, "empty", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	counting := &countingReadFlushWriter{DataWriter: v.writer}
	v.writer = counting
	_, fh, st := v.Open(ctx, entry.Inode, syscall.O_RDONLY)
	if st != 0 {
		t.Fatalf("open: %s", st)
	}
	if _, st := v.Read(ctx, entry.Inode, make([]byte, 1), 0, fh); st != 0 {
		t.Fatalf("read without pending writes: %s", st)
	}
	if got := counting.flushCalls.Load(); got != 0 {
		t.Fatalf("Flush calls without pending writes = %d, want 0", got)
	}
	counting.pending.Store(true)
	if _, st := v.Read(ctx, entry.Inode, make([]byte, 1), 0, fh); st != 0 {
		t.Fatalf("read with pending writes: %s", st)
	}
	if got := counting.flushCalls.Load(); got != 1 {
		t.Fatalf("Flush calls with pending writes = %d, want 1", got)
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALGitRenameFallsBackToSync(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		renameHit:  make(chan struct{}),
		renameWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	renameReleased := false
	t.Cleanup(func() {
		if !renameReleased {
			close(blocking.renameWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}
	entry, fh, st := v.Create(ctx, gitDir.Inode, "config", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create .git/config: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)

	done := make(chan syscall.Errno, 1)
	go func() {
		done <- v.Rename(ctx, gitDir.Inode, "config", gitDir.Inode, "config.lock", 0)
	}()
	waitMetaWALStarted(t, blocking.renameHit, ".git rename")
	select {
	case st := <-done:
		t.Fatalf(".git rename returned before backend rename was released: %s", st)
	case <-time.After(50 * time.Millisecond):
	}
	close(blocking.renameWait)
	renameReleased = true
	select {
	case st := <-done:
		if st != 0 {
			t.Fatalf(".git rename after backend release: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal(".git rename did not finish after backend release")
	}
}

func TestMetaLocalWALGitUnlinkUsesLocalWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	unlinkReleased := false
	t.Cleanup(func() {
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}
	entry, fh, st := v.Create(ctx, gitDir.Inode, "config", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create .git/config: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)

	done := make(chan syscall.Errno, 1)
	go func() {
		done <- v.Unlink(ctx, gitDir.Inode, "config")
	}()
	waitMetaWALStarted(t, blocking.unlinkHit, ".git unlink")
	select {
	case st := <-done:
		if st != 0 {
			t.Fatalf("local .git unlink: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal(".git unlink waited for backend commit")
	}
	if _, st := v.Lookup(ctx, gitDir.Inode, "config"); st != syscall.ENOENT {
		t.Fatalf("overlay .git/config before backend commit: %s", st)
	}
	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush .git unlink: %s", err)
	}
}

func TestMetaLocalWALGitUnlinkPreservesPendingCreateOrder(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		mknodHit:   make(chan struct{}),
		mknodWait:  make(chan struct{}),
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	mknodReleased := false
	unlinkReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}
	entry, fh, st := v.Create(ctx, gitDir.Inode, "HEAD.lock", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create .git/HEAD.lock: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	waitMetaWALStarted(t, blocking.mknodHit, ".git HEAD.lock mknod")

	done := make(chan syscall.Errno, 1)
	go func() {
		done <- v.Unlink(ctx, gitDir.Inode, "HEAD.lock")
	}()
	select {
	case <-blocking.unlinkHit:
		t.Fatal(".git unlink reached backend before pending create")
	case st := <-done:
		if st != 0 {
			t.Fatalf("local .git unlink: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal(".git unlink waited for pending create to reach backend")
	}
	if _, st := v.Lookup(ctx, gitDir.Inode, "HEAD.lock"); st != syscall.ENOENT {
		t.Fatalf("overlay .git HEAD.lock after unlink: %s", st)
	}

	close(blocking.mknodWait)
	mknodReleased = true
	waitMetaWALStarted(t, blocking.unlinkHit, ".git unlink after create")
	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush create then unlink: %s", err)
	}
	if _, st := v.Lookup(ctx, gitDir.Inode, "HEAD.lock"); st != syscall.ENOENT {
		t.Fatalf(".git HEAD.lock after unlink: %s", st)
	}
}

func TestMetaLocalWALWorkerBypassesUnrelatedSetAttrForMknod(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	file, st := v.Mknod(ctx, dir.Inode, "old", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod old: %s", st)
	}

	blocking := &blockingMeta{
		Meta:        v.Meta,
		setAttrHit:  make(chan struct{}),
		setAttrWait: make(chan struct{}),
		mknodHit:    make(chan struct{}),
		mknodWait:   make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	setAttrReleased := false
	mknodReleased := false
	t.Cleanup(func() {
		if !setAttrReleased {
			close(blocking.setAttrWait)
		}
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})

	if _, st := v.Lookup(ctx, dir.Inode, "old"); st != 0 {
		t.Fatalf("lookup old: %s", st)
	}
	if _, st := v.Lookup(ctx, meta.RootInode, "new"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup new: %s", st)
	}
	if _, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0600, 0, 0, 0, 0, 0, 0, 0); st != 0 {
		t.Fatalf("setattr: %s", st)
	}
	waitMetaWALStarted(t, blocking.setAttrHit, "setattr")

	if _, st := v.Mknod(ctx, meta.RootInode, "new", 0644|syscall.S_IFREG, 0, 0); st != 0 {
		t.Fatalf("mknod new: %s", st)
	}
	waitMetaWALStarted(t, blocking.mknodHit, "mknod bypass")

	close(blocking.mknodWait)
	mknodReleased = true
	close(blocking.setAttrWait)
	setAttrReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
}

func TestMetaLocalWALWorkerKeepsParentSetAttrBeforeMknod(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	blocking := &blockingMeta{
		Meta:        v.Meta,
		setAttrHit:  make(chan struct{}),
		setAttrWait: make(chan struct{}),
		mknodHit:    make(chan struct{}),
		mknodWait:   make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	setAttrReleased := false
	mknodReleased := false
	t.Cleanup(func() {
		if !setAttrReleased {
			close(blocking.setAttrWait)
		}
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})

	if _, st := v.Lookup(ctx, meta.RootInode, "d"); st != 0 {
		t.Fatalf("lookup dir: %s", st)
	}
	if _, st := v.Lookup(ctx, dir.Inode, "new"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup child: %s", st)
	}
	if _, st := v.SetAttr(ctx, dir.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0700, 0, 0, 0, 0, 0, 0, 0); st != 0 {
		t.Fatalf("setattr dir: %s", st)
	}
	waitMetaWALStarted(t, blocking.setAttrHit, "parent setattr")

	if _, st := v.Mknod(ctx, dir.Inode, "new", 0644|syscall.S_IFREG, 0, 0); st != 0 {
		t.Fatalf("mknod child: %s", st)
	}
	select {
	case <-blocking.mknodHit:
		t.Fatal("mknod bypassed an in-flight parent setattr")
	case <-time.After(100 * time.Millisecond):
	}

	close(blocking.setAttrWait)
	setAttrReleased = true
	waitMetaWALStarted(t, blocking.mknodHit, "mknod after parent setattr")
	close(blocking.mknodWait)
	mknodReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
}

func TestMetaLocalWALWorkerKeepsSameInodeOrder(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	file, st := v.Mknod(ctx, dir.Inode, "old", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod old: %s", st)
	}

	blocking := &blockingMeta{
		Meta:            v.Meta,
		setAttrHit:      make(chan struct{}),
		setAttrWait:     make(chan struct{}),
		storeInlineHit:  make(chan struct{}),
		storeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	setAttrReleased := false
	storeReleased := false
	t.Cleanup(func() {
		if !setAttrReleased {
			close(blocking.setAttrWait)
		}
		if !storeReleased {
			close(blocking.storeInlineWait)
		}
	})

	if _, st := v.Lookup(ctx, dir.Inode, "old"); st != 0 {
		t.Fatalf("lookup old: %s", st)
	}
	if _, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0600, 0, 0, 0, 0, 0, 0, 0); st != 0 {
		t.Fatalf("setattr: %s", st)
	}
	waitMetaWALStarted(t, blocking.setAttrHit, "setattr")

	payload := []byte("same-inode-inline")
	slice := meta.Slice{Id: meta.InlineSliceIDBit | 123456, Size: uint32(len(payload)), Off: 0, Len: uint32(len(payload))}
	if !v.metaOverlay.TryWriteInline(file.Inode, 0, 0, slice, time.Now(), payload, v.reader, true) {
		t.Fatal("TryWriteInline did not accept same-inode payload")
	}
	select {
	case <-blocking.storeInlineHit:
		t.Fatal("write_inline bypassed an in-flight same-inode setattr")
	case <-time.After(100 * time.Millisecond):
	}

	close(blocking.setAttrWait)
	setAttrReleased = true
	waitMetaWALStarted(t, blocking.storeInlineHit, "write_inline after setattr")
	close(blocking.storeInlineWait)
	storeReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
}

func TestMetaLocalWALAsyncUnlinkAcksAfterLocalRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	dirPath := installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	unlinkReleased := false
	t.Cleanup(func() {
		if !unlinkReleased {
			close(blocking.unlinkWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush create metadata: %s", err)
	}

	if st := v.Unlink(ctx, dir.Inode, "tmp"); st != 0 {
		t.Fatalf("unlink: %s", st)
	}
	waitMetaWALStarted(t, blocking.unlinkHit, "unlink")
	live, _, err := readMetaWALLive(filepath.Join(dirPath, metaWALFileName))
	if err != nil {
		t.Fatalf("read WAL: %s", err)
	}
	var unlinks []*metaWALRecord
	for _, rec := range live {
		if rec.Op == "unlink" {
			unlinks = append(unlinks, rec)
		}
	}
	if len(unlinks) != 1 {
		t.Fatalf("unlink WAL records before remote commit = %d, want 1; live=%+v", len(unlinks), live)
	}
	if unlinks[0].Parent != uint64(dir.Inode) || unlinks[0].Name != "tmp" {
		t.Fatalf("unexpected unlink WAL record before remote commit: %+v", unlinks[0])
	}
	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != 0 {
		t.Fatalf("backend tmp before release: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend tmp inode = %d, want %d", ino, file.Inode)
	}
	if _, st := v.Lookup(ctx, dir.Inode, "tmp"); st != syscall.ENOENT {
		t.Fatalf("overlay lookup tmp: %s", st)
	}

	close(blocking.unlinkWait)
	unlinkReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend tmp after flush: %s", st)
	}
}

func TestMetaLocalWALCreateFlushesDeletedNameBeforeRetry(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		renameHit:  make(chan struct{}),
		renameWait: make(chan struct{}),
	}
	installMetaWALForTest(t, v, blocking)
	var releaseRename sync.Once
	release := func() {
		releaseRename.Do(func() { close(blocking.renameWait) })
	}
	t.Cleanup(release)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)

	if st := v.Rename(ctx, dir.Inode, "tmp", dir.Inode, "final", 0); st != 0 {
		t.Fatalf("rename: %s", st)
	}
	waitMetaWALStarted(t, blocking.renameHit, "rename")
	time.AfterFunc(20*time.Millisecond, release)
	entry, fh, st := v.Create(ctx, dir.Inode, "tmp", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create reused lock name: %s", st)
	}
	if entry.Inode == file.Inode {
		t.Fatalf("create reused inode %d after rename", entry.Inode)
	}
	v.Release(ctx, entry.Inode, fh)

	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "final", &ino, &attr, false); st != 0 {
		t.Fatalf("backend final after flush: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend final inode = %d, want %d", ino, file.Inode)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != 0 {
		t.Fatalf("backend tmp after recreate: %s", st)
	}
	if ino == file.Inode {
		t.Fatalf("backend tmp reused old inode %d", ino)
	}
}

func TestMetaLocalWALRmdirFlushesPendingUnlinks(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:       v.Meta,
		unlinkHit:  make(chan struct{}),
		unlinkWait: make(chan struct{}),
	}
	installMetaWALForTest(t, v, blocking)
	var releaseUnlink sync.Once
	release := func() {
		releaseUnlink.Do(func() { close(blocking.unlinkWait) })
	}
	t.Cleanup(release)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, _ := createMetaWALTestFile(t, v, ctx)

	if st := v.Unlink(ctx, dir.Inode, "tmp"); st != 0 {
		t.Fatalf("unlink: %s", st)
	}
	waitMetaWALStarted(t, blocking.unlinkHit, "unlink")

	done := make(chan syscall.Errno, 1)
	go func() {
		done <- v.Rmdir(ctx, meta.RootInode, "d")
	}()

	select {
	case st := <-done:
		t.Fatalf("rmdir completed before pending unlink flushed: %s", st)
	case <-time.After(20 * time.Millisecond):
	}

	release()
	select {
	case st := <-done:
		if st != 0 {
			t.Fatalf("rmdir after unlink flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("rmdir did not finish after pending unlink was released")
	}

	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, meta.RootInode, "d", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend dir after rmdir: %s", st)
	}
}

func TestMetaLocalWALBinaryLiveRecordsAndDoneMarkers(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, metaWALFileName)
	jsonFile, err := os.OpenFile(jsonPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatalf("open json wal: %s", err)
	}
	binFile, err := os.OpenFile(filepath.Join(dir, metaWALBinaryFileName), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatalf("open binary wal: %s", err)
	}
	w := &metaLocalWAL{file: jsonFile, binFile: binFile, syncMode: metaWALSyncModeDurable}
	now := time.Now()
	attr := &meta.Attr{
		Typ:       meta.TypeFile,
		Mode:      0644,
		Parent:    meta.RootInode,
		Nlink:     1,
		Atime:     now.Unix(),
		Atimensec: uint32(now.Nanosecond()),
		Mtime:     now.Unix(),
		Mtimensec: uint32(now.Nanosecond()),
		Ctime:     now.Unix(),
		Ctimensec: uint32(now.Nanosecond()),
		Full:      true,
	}
	mknod := &metaWALRecord{
		Op:         "mknod",
		Seq:        1,
		Inode:      100,
		Parent:     uint64(meta.RootInode),
		Name:       "done",
		Typ:        meta.TypeFile,
		Mode:       0644,
		Attr:       attr,
		RecordedAt: now.UnixNano(),
	}
	write := &metaWALRecord{
		Op:         "write_inline",
		Seq:        2,
		Inode:      101,
		Slice:      &meta.Slice{Id: meta.InlineSliceIDBit | 900, Size: 5, Len: 5},
		Payload:    []byte("hello"),
		MtimeUnix:  now.Unix(),
		MtimeNsec:  uint32(now.Nanosecond()),
		RecordedAt: now.UnixNano(),
	}
	if err := w.appendOperation(mknod); err != nil {
		t.Fatalf("append mknod: %s", err)
	}
	if err := w.appendOperation(write); err != nil {
		t.Fatalf("append write: %s", err)
	}
	if err := w.appendDone(mknod.Seq); err != nil {
		t.Fatalf("append done: %s", err)
	}
	if err := w.syncRecords(); err != nil {
		t.Fatalf("sync wal: %s", err)
	}
	if err := jsonFile.Close(); err != nil {
		t.Fatalf("close json: %s", err)
	}
	if err := binFile.Close(); err != nil {
		t.Fatalf("close binary: %s", err)
	}
	tail, err := os.OpenFile(filepath.Join(dir, metaWALBinaryFileName), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatalf("reopen binary tail: %s", err)
	}
	if _, err := tail.Write([]byte{1, 2, 3}); err != nil {
		t.Fatalf("append partial tail: %s", err)
	}
	if err := tail.Close(); err != nil {
		t.Fatalf("close tail: %s", err)
	}

	live, maxSeq, err := readMetaWALLive(jsonPath)
	if err != nil {
		t.Fatalf("read live: %s", err)
	}
	if maxSeq != 2 {
		t.Fatalf("maxSeq = %d, want 2", maxSeq)
	}
	if len(live) != 1 || live[0].Seq != write.Seq || string(live[0].Payload) != "hello" {
		t.Fatalf("live = %+v, want only write seq=%d", live, write.Seq)
	}
}

func TestMetaLocalWALRejectsCorruptBinaryFrame(t *testing.T) {
	dir := t.TempDir()
	frame, ok, err := encodeMetaWALBinaryFrame(&metaWALRecord{Op: "done", Seq: 1})
	if err != nil || !ok {
		t.Fatalf("encode done frame: ok=%v err=%v", ok, err)
	}
	frame[len(frame)-1] ^= 0xff
	if err := os.WriteFile(filepath.Join(dir, metaWALBinaryFileName), frame, 0600); err != nil {
		t.Fatal(err)
	}
	conf := Config{MetaLocalWAL: true, MetaWALDir: dir}
	if _, err := newMetaLocalWAL(&conf, nil); err == nil {
		t.Fatal("newMetaLocalWAL accepted a corrupt binary frame")
	}
}

func TestMetaLocalWALTruncatesIncompleteBinaryTail(t *testing.T) {
	dir := t.TempDir()
	frame, ok, err := encodeMetaWALBinaryFrame(&metaWALRecord{Op: "done", Seq: 1})
	if err != nil || !ok {
		t.Fatalf("encode done frame: ok=%v err=%v", ok, err)
	}
	path := filepath.Join(dir, metaWALBinaryFileName)
	data := append(append([]byte(nil), frame...), 1, 2, 3)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	conf := Config{MetaLocalWAL: true, MetaWALDir: dir}
	w, err := newMetaLocalWAL(&conf, nil)
	if err != nil {
		t.Fatalf("newMetaLocalWAL: %s", err)
	}
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if stat.Size() != int64(len(frame)) {
		t.Fatalf("binary WAL size = %d, want %d", stat.Size(), len(frame))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMetaLocalWALCheckpointKeepsLiveRecordsAndContinuesAppending(t *testing.T) {
	w, jsonPath := newManualMetaWALForTest(t, nil, nil)
	newWrite := func(seq, sliceID uint64, payload string) *metaWALRecord {
		return &metaWALRecord{
			Op:        "write_inline",
			Seq:       seq,
			Inode:     10 + seq,
			Slice:     &meta.Slice{Id: meta.InlineSliceIDBit | sliceID, Size: uint32(len(payload)), Len: uint32(len(payload))},
			Payload:   []byte(payload),
			MtimeUnix: 1000,
		}
	}
	if err := w.appendOperation(newWrite(1, 101, "done")); err != nil {
		t.Fatal(err)
	}
	if err := w.appendOperation(newWrite(2, 102, "live-before")); err != nil {
		t.Fatal(err)
	}
	if err := w.appendDone(1); err != nil {
		t.Fatal(err)
	}
	if err := w.checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := w.appendOperation(newWrite(3, 103, "live-after")); err != nil {
		t.Fatal(err)
	}
	if err := w.syncRecords(); err != nil {
		t.Fatal(err)
	}
	if err := w.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.binFile.Close(); err != nil {
		t.Fatal(err)
	}

	live, maxSeq, err := readMetaWALLive(jsonPath)
	if err != nil {
		t.Fatal(err)
	}
	if maxSeq != 3 || len(live) != 2 {
		t.Fatalf("checkpoint replay = maxSeq %d records %d, want 3/2", maxSeq, len(live))
	}
	if live[0].Seq != 2 || string(live[0].Payload) != "live-before" ||
		live[1].Seq != 3 || string(live[1].Payload) != "live-after" {
		t.Fatalf("checkpoint live records = %+v", live)
	}
}

func TestMetaLocalWALRejectsMalformedCompleteJSONRecord(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, metaWALFileName), []byte("{\"op\":\n"), 0600); err != nil {
		t.Fatal(err)
	}
	conf := Config{MetaLocalWAL: true, MetaWALDir: dir}
	if _, err := newMetaLocalWAL(&conf, nil); err == nil {
		t.Fatal("newMetaLocalWAL accepted a malformed complete JSON record")
	}
}

func TestMetaLocalWALAsyncSyncDoesNotBlockNextAppend(t *testing.T) {
	w, jsonPath := newManualMetaWALForTest(t, nil, nil)
	w.syncMode = metaWALSyncModeAsync

	now := time.Now()
	newRecord := func(seq uint64, name string) *metaWALRecord {
		return &metaWALRecord{
			Op:         "mknod",
			Seq:        seq,
			Inode:      100 + seq,
			Parent:     uint64(meta.RootInode),
			Name:       name,
			Typ:        meta.TypeFile,
			Mode:       0644,
			Attr:       &meta.Attr{Typ: meta.TypeFile, Mode: 0644, Parent: meta.RootInode, Nlink: 1, Full: true},
			RecordedAt: now.UnixNano(),
		}
	}
	if err := w.appendOperation(newRecord(1, "first")); err != nil {
		t.Fatalf("append first record: %s", err)
	}

	syncStarted := make(chan struct{})
	releaseSync := make(chan struct{})
	var syncCalls atomic.Int32
	w.syncFile = func(f *os.File) error {
		if f == w.binFile && syncCalls.Add(1) == 1 {
			close(syncStarted)
			<-releaseSync
		}
		return syncMetaWALFile(f)
	}
	syncDone := make(chan error, 1)
	go func() { syncDone <- w.syncDirtyRecords("test") }()
	waitMetaWALStarted(t, syncStarted, "binary WAL sync")

	appendDone := make(chan error, 1)
	go func() { appendDone <- w.appendOperation(newRecord(2, "second")) }()
	select {
	case err := <-appendDone:
		if err != nil {
			t.Fatalf("append during sync: %s", err)
		}
	case <-time.After(time.Second):
		t.Fatal("append was blocked by background WAL sync")
	}

	w.fileMu.Lock()
	if w.binGen != 2 || w.binSyncedGen != 0 {
		t.Fatalf("generation during sync = %d/%d, want 2/0", w.binGen, w.binSyncedGen)
	}
	w.fileMu.Unlock()
	close(releaseSync)
	if err := <-syncDone; err != nil {
		t.Fatalf("background sync: %s", err)
	}

	w.fileMu.Lock()
	if w.binGen != 2 || w.binSyncedGen != 1 {
		t.Fatalf("generation after first sync = %d/%d, want 2/1", w.binGen, w.binSyncedGen)
	}
	w.fileMu.Unlock()
	if err := w.syncRecords(); err != nil {
		t.Fatalf("final sync: %s", err)
	}
	live, maxSeq, err := readMetaWALLive(jsonPath)
	if err != nil {
		t.Fatalf("read live WAL: %s", err)
	}
	if maxSeq != 2 || len(live) != 2 {
		t.Fatalf("live WAL = maxSeq %d records %d, want 2/2", maxSeq, len(live))
	}
}

func TestMetaLocalWALReplayCommitsPendingRecords(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)
	dirPath := t.TempDir()
	rec := metaWALRecord{
		Op:         "rename",
		Seq:        1,
		Parent:     uint64(dir.Inode),
		Name:       "tmp",
		NewParent:  uint64(dir.Inode),
		NewName:    "final",
		RecordedAt: time.Now().UnixNano(),
	}
	line, err := json.Marshal(&rec)
	if err != nil {
		t.Fatalf("marshal WAL: %s", err)
	}
	line = append(line, '\n')
	if err := os.WriteFile(filepath.Join(dirPath, metaWALFileName), line, 0600); err != nil {
		t.Fatalf("write WAL: %s", err)
	}

	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dirPath
	w, err := newMetaLocalWAL(&conf, v.Meta)
	if err != nil {
		t.Fatalf("create meta WAL: %s", err)
	}
	if w == nil {
		t.Fatal("meta WAL overlay was not created")
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatalf("close meta WAL: %s", err)
		}
	}()
	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "final", &ino, &attr, false); st != 0 {
		t.Fatalf("backend final after replay: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend final inode = %d, want %d", ino, file.Inode)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != syscall.ENOENT {
		t.Fatalf("backend tmp after replay: %s", st)
	}
	live, _, err := readMetaWALLive(filepath.Join(dirPath, metaWALFileName))
	if err != nil {
		t.Fatalf("read WAL: %s", err)
	}
	if len(live) != 0 {
		t.Fatalf("live WAL records after replay = %d, want 0", len(live))
	}
}

func TestMetaLocalWALRenameReplayRejectsUnrelatedDestination(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, original := createMetaWALTestFile(t, v, ctx)
	if st := v.Unlink(ctx, dir.Inode, "tmp"); st != 0 {
		t.Fatalf("unlink source: %s", st)
	}
	replacement, st := v.Mknod(ctx, dir.Inode, "final", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("create replacement: %s", st)
	}
	if replacement.Inode == original.Inode {
		t.Fatalf("replacement reused original inode %d", original.Inode)
	}
	w := &metaLocalWAL{m: v.Meta}
	err := w.applyRemote(&metaWALRecord{
		Op:        "rename",
		Seq:       1,
		Inode:     uint64(original.Inode),
		Parent:    uint64(dir.Inode),
		Name:      "tmp",
		NewParent: uint64(dir.Inode),
		NewName:   "final",
	})
	if err == nil {
		t.Fatal("rename replay accepted an unrelated destination inode")
	}
}

func TestMetaLocalWALReplayCommitsPendingLinkRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, file := createMetaWALTestFile(t, v, ctx)
	dirPath := t.TempDir()
	rec := metaWALRecord{
		Op:         "link",
		Seq:        1,
		Inode:      uint64(file.Inode),
		Parent:     uint64(dir.Inode),
		Name:       "final",
		RecordedAt: time.Now().UnixNano(),
	}
	line, err := json.Marshal(&rec)
	if err != nil {
		t.Fatalf("marshal WAL: %s", err)
	}
	line = append(line, '\n')
	if err := os.WriteFile(filepath.Join(dirPath, metaWALFileName), line, 0600); err != nil {
		t.Fatalf("write WAL: %s", err)
	}

	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dirPath
	w, err := newMetaLocalWAL(&conf, v.Meta)
	if err != nil {
		t.Fatalf("create meta WAL: %s", err)
	}
	if w == nil {
		t.Fatal("meta WAL overlay was not created")
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatalf("close meta WAL: %s", err)
		}
	}()
	var ino meta.Ino
	var attr meta.Attr
	if st := v.Meta.Lookup(ctx, dir.Inode, "tmp", &ino, &attr, false); st != 0 {
		t.Fatalf("backend tmp after link replay: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend tmp inode = %d, want %d", ino, file.Inode)
	}
	if attr.Nlink != 2 {
		t.Fatalf("backend tmp nlink after link replay = %d, want 2", attr.Nlink)
	}
	if st := v.Meta.Lookup(ctx, dir.Inode, "final", &ino, &attr, false); st != 0 {
		t.Fatalf("backend final after link replay: %s", st)
	}
	if ino != file.Inode {
		t.Fatalf("backend final inode = %d, want %d", ino, file.Inode)
	}
	if attr.Nlink != 2 {
		t.Fatalf("backend final nlink after link replay = %d, want 2", attr.Nlink)
	}
	live, _, err := readMetaWALLive(filepath.Join(dirPath, metaWALFileName))
	if err != nil {
		t.Fatalf("read WAL: %s", err)
	}
	if len(live) != 0 {
		t.Fatalf("live WAL records after link replay = %d, want 0", len(live))
	}
}

func TestMetaLocalWALReplayCommitsPendingSetAttrRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	_, file := createMetaWALTestFile(t, v, ctx)
	dirPath := t.TempDir()
	rec := metaWALRecord{
		Op:         "setattr",
		Seq:        1,
		Inode:      uint64(file.Inode),
		Set:        meta.SetAttrMode,
		Attr:       &meta.Attr{Mode: 0600},
		RecordedAt: time.Now().UnixNano(),
	}
	line, err := json.Marshal(&rec)
	if err != nil {
		t.Fatalf("marshal WAL: %s", err)
	}
	line = append(line, '\n')
	if err := os.WriteFile(filepath.Join(dirPath, metaWALFileName), line, 0600); err != nil {
		t.Fatalf("write WAL: %s", err)
	}

	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dirPath
	w, err := newMetaLocalWAL(&conf, v.Meta)
	if err != nil {
		t.Fatalf("create meta WAL: %s", err)
	}
	if w == nil {
		t.Fatal("meta WAL overlay was not created")
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatalf("close meta WAL: %s", err)
		}
	}()
	var attr meta.Attr
	if st := v.Meta.GetAttr(ctx, file.Inode, &attr); st != 0 {
		t.Fatalf("backend getattr after setattr replay: %s", st)
	}
	if attr.Mode != 0600 {
		t.Fatalf("backend mode after setattr replay = %04o, want 0600", attr.Mode)
	}
	live, _, err := readMetaWALLive(filepath.Join(dirPath, metaWALFileName))
	if err != nil {
		t.Fatalf("read WAL: %s", err)
	}
	if len(live) != 0 {
		t.Fatalf("live WAL records after setattr replay = %d, want 0", len(live))
	}
}

func TestMetaLocalWALSetAttrNoopBypassesBackend(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingSetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	_, file := createMetaWALTestFile(t, v, ctx)

	counting.setAttrCalls.Store(0)
	entry, st := v.SetAttr(ctx, file.Inode, meta.SetAttrUID|meta.SetAttrGID, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	if st != 0 {
		t.Fatalf("setattr uid/gid no-op: %s", st)
	}
	if entry.Attr.Uid != 0 || entry.Attr.Gid != 0 {
		t.Fatalf("uid/gid after no-op = %d/%d, want 0/0", entry.Attr.Uid, entry.Attr.Gid)
	}
	if got := counting.setAttrCalls.Load(); got != 0 {
		t.Fatalf("backend SetAttr calls for uid/gid no-op = %d, want 0", got)
	}
}

func TestVFSSetAttrCoalescesTarStyleUpdates(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingSetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	dirPath := installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	_, file := createMetaWALTestFile(t, v, ctx)
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush create metadata: %s", err)
	}

	counting.setAttrCalls.Store(0)
	mt := time.Now().Add(-time.Hour)
	if _, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrMtime|metaWALFattrCtime), 0, 0, 0, 0, 0, mt.Unix(), 0, uint32(mt.Nanosecond()), 0); st != 0 {
		t.Fatalf("setattr mtime: %s", st)
	}
	if _, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrUID|meta.SetAttrGID|metaWALFattrCtime), 0, 0, 0, 0, 0, 0, 0, 0, 0); st != 0 {
		t.Fatalf("setattr uid/gid noop: %s", st)
	}
	entry, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0600, 0, 0, 0, 0, 0, 0, 0)
	if st != 0 {
		t.Fatalf("setattr mode: %s", st)
	}
	if entry.Attr == nil || entry.Attr.Mode != 0600 {
		t.Fatalf("local mode after coalesced setattr = %v, want 0600", entry.Attr)
	}
	if entry.Attr.Mtime != mt.Unix() || entry.Attr.Mtimensec != uint32(mt.Nanosecond()) {
		t.Fatalf("local mtime after coalesced setattr = %d.%d, want %d.%d", entry.Attr.Mtime, entry.Attr.Mtimensec, mt.Unix(), uint32(mt.Nanosecond()))
	}
	if err := v.metaOverlay.FlushInode(file.Inode); err != nil {
		t.Fatalf("flush inode: %s", err)
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush done markers: %s", err)
	}
	if got := counting.setAttrCalls.Load(); got != 1 {
		t.Fatalf("backend SetAttr calls for tar-style updates = %d, want 1", got)
	}
	var attr meta.Attr
	if st := v.Meta.GetAttr(ctx, file.Inode, &attr); st != 0 {
		t.Fatalf("backend getattr: %s", st)
	}
	if attr.Mode != 0600 {
		t.Fatalf("backend mode = %04o, want 0600", attr.Mode)
	}
	if attr.Mtime != mt.Unix() || attr.Mtimensec != uint32(mt.Nanosecond()) {
		t.Fatalf("backend mtime = %d.%d, want %d.%d", attr.Mtime, attr.Mtimensec, mt.Unix(), uint32(mt.Nanosecond()))
	}
	live, _, err := readMetaWALLive(filepath.Join(dirPath, metaWALFileName))
	if err != nil {
		t.Fatalf("read WAL: %s", err)
	}
	if len(live) != 0 {
		t.Fatalf("live WAL records after coalesced setattr = %d, want 0", len(live))
	}
}

func TestMetaLocalWALSetAttrBatchCommitsConsecutiveRecords(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingSetAttrBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	fileA, st := v.Mknod(ctx, dir.Inode, "a", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod a: %s", st)
	}
	fileB, st := v.Mknod(ctx, dir.Inode, "b", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod b: %s", st)
	}

	mt := time.Now().Add(-2 * time.Hour)
	if _, st := v.SetAttr(ctx, fileA.Inode, int(meta.SetAttrMtime|metaWALFattrCtime), 0, 0, 0, 0, 0, mt.Unix(), 0, uint32(mt.Nanosecond()), 0); st != 0 {
		t.Fatalf("setattr a: %s", st)
	}
	if _, st := v.SetAttr(ctx, fileB.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0600, 0, 0, 0, 0, 0, 0, 0); st != 0 {
		t.Fatalf("setattr b: %s", st)
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if maxLen := counting.maxBatchLen(); maxLen < 2 {
		t.Fatalf("max SetAttrBatch len = %d, want at least 2", maxLen)
	}
	if got := counting.setAttrCalls.Load(); got != 0 {
		t.Fatalf("direct SetAttr calls after batch = %d, want 0", got)
	}

	var attr meta.Attr
	if st := v.Meta.GetAttr(ctx, fileA.Inode, &attr); st != 0 {
		t.Fatalf("getattr a: %s", st)
	}
	if attr.Mtime != mt.Unix() || attr.Mtimensec != uint32(mt.Nanosecond()) {
		t.Fatalf("file a mtime = %d.%d, want %d.%d", attr.Mtime, attr.Mtimensec, mt.Unix(), uint32(mt.Nanosecond()))
	}
	if st := v.Meta.GetAttr(ctx, fileB.Inode, &attr); st != 0 {
		t.Fatalf("getattr b: %s", st)
	}
	if attr.Mode != 0600 {
		t.Fatalf("file b mode = %04o, want 0600", attr.Mode)
	}
}

func TestMetaLocalWALSetAttrBatchFallsBackToSingleRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	unsupported := &unsupportedSetAttrBatchMeta{Meta: v.Meta}
	v.Meta = unsupported
	installMetaWALForTestWithSync(t, v, unsupported, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	fileA, st := v.Mknod(ctx, dir.Inode, "a", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod a: %s", st)
	}
	fileB, st := v.Mknod(ctx, dir.Inode, "b", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod b: %s", st)
	}

	mt := time.Now().Add(-time.Hour)
	if _, st := v.SetAttr(ctx, fileA.Inode, int(meta.SetAttrMtime|metaWALFattrCtime), 0, 0, 0, 0, 0, mt.Unix(), 0, uint32(mt.Nanosecond()), 0); st != 0 {
		t.Fatalf("setattr a: %s", st)
	}
	if _, st := v.SetAttr(ctx, fileB.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0600, 0, 0, 0, 0, 0, 0, 0); st != 0 {
		t.Fatalf("setattr b: %s", st)
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush: %s", err)
	}
	if got := unsupported.batchCalls.Load(); got == 0 {
		t.Fatal("SetAttrBatch was not attempted")
	}
	if got := unsupported.setAttrCalls.Load(); got != 2 {
		t.Fatalf("fallback SetAttr calls = %d, want 2", got)
	}
}

func makeMknodBatchRecords(t *testing.T, committer reservedMknodMeta, ctx Context, parent meta.Ino, n int) []*metaWALRecord {
	t.Helper()
	now := time.Now()
	records := make([]*metaWALRecord, 0, n)
	for i := 0; i < n; i++ {
		var ino meta.Ino
		if st := committer.ReserveInode(ctx, &ino); st != 0 {
			t.Fatalf("reserve inode %d: %s", i, st)
		}
		attr := &meta.Attr{
			Typ:       meta.TypeFile,
			Mode:      0644,
			Uid:       ctx.Uid(),
			Gid:       ctx.Gid(),
			Parent:    parent,
			Nlink:     1,
			Atime:     now.Unix(),
			Atimensec: uint32(now.Nanosecond()),
			Mtime:     now.Unix(),
			Mtimensec: uint32(now.Nanosecond()),
			Ctime:     now.Unix(),
			Ctimensec: uint32(now.Nanosecond()),
			Full:      true,
		}
		records = append(records, &metaWALRecord{
			Op:         "mknod",
			Seq:        uint64(i + 1),
			Inode:      uint64(ino),
			Parent:     uint64(parent),
			Name:       string([]byte{'a' + byte(i)}),
			Typ:        meta.TypeFile,
			Mode:       0644,
			Uid:        ctx.Uid(),
			Gids:       ctx.Gids(),
			Attr:       attr,
			RecordedAt: now.UnixNano(),
		})
	}
	return records
}

func TestMetaLocalWALMknodBatchCommitsConsecutiveRecords(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingMknodBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "batch-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	records := makeMknodBatchRecords(t, counting, ctx, dir.Inode, 4)
	committed, err := v.metaOverlay.applyMknodBatch(records)
	if err != nil {
		t.Fatalf("applyMknodBatch: committed=%d err=%s", committed, err)
	}
	if committed != len(records) {
		t.Fatalf("committed = %d, want %d", committed, len(records))
	}
	if maxLen := counting.maxBatchLen(); maxLen < 2 {
		t.Fatalf("max MknodReservedBatch len = %d, want at least 2", maxLen)
	}
	if got := counting.mknodReservedCalls.Load(); got != 0 {
		t.Fatalf("direct MknodReserved calls after batch = %d, want 0", got)
	}
	for _, rec := range records {
		var got meta.Ino
		var attr meta.Attr
		if st := v.Meta.Lookup(ctx, dir.Inode, rec.Name, &got, &attr, false); st != 0 {
			t.Fatalf("lookup %s: %s", rec.Name, st)
		}
		if got != meta.Ino(rec.Inode) || attr.Typ != meta.TypeFile {
			t.Fatalf("lookup %s = inode %d typ %d, want inode %d type file", rec.Name, got, attr.Typ, rec.Inode)
		}
	}
}

func TestMetaLocalWALDirMknodBatchDoesNotWaitTinyFileTxn(t *testing.T) {
	now := time.Now()
	w := &metaLocalWAL{
		queue: []*metaWALRecord{
			{
				Op:     "mknod",
				Seq:    1,
				Inode:  100,
				Parent: uint64(meta.RootInode),
				Name:   "dir-a",
				Typ:    meta.TypeDirectory,
				Mode:   0755,
				Attr: &meta.Attr{
					Typ:    meta.TypeDirectory,
					Mode:   0755,
					Nlink:  2,
					Length: 4 << 10,
					Parent: meta.RootInode,
					Full:   true,
				},
				RecordedAt: now.UnixNano(),
			},
			{
				Op:     "mknod",
				Seq:    2,
				Inode:  101,
				Parent: uint64(meta.RootInode),
				Name:   "dir-b",
				Typ:    meta.TypeDirectory,
				Mode:   0755,
				Attr: &meta.Attr{
					Typ:    meta.TypeDirectory,
					Mode:   0755,
					Nlink:  2,
					Length: 4 << 10,
					Parent: meta.RootInode,
					Full:   true,
				},
				RecordedAt: now.UnixNano(),
			},
		},
		inflight:        make(map[uint64]*metaWALRecord),
		tinyFileWaited:  make(map[uint64]bool),
		tinyFileReadyAt: make(map[uint64]time.Time),
	}
	if w.shouldWaitTinyFileTxnLocked(0) {
		t.Fatal("directory mknod should not wait for tiny-file transaction coalesce")
	}
	if batch := w.nextMknodBatchLocked(0); len(batch) != 2 {
		t.Fatalf("directory mknod batch len = %d, want 2", len(batch))
	}
}

func TestMetaLocalWALMknodBatchFallsBackToSingleRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	unsupported := &unsupportedMknodBatchMeta{Meta: v.Meta}
	v.Meta = unsupported
	installMetaWALForTestWithSync(t, v, unsupported, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "fallback-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	records := makeMknodBatchRecords(t, unsupported, ctx, dir.Inode, 4)
	committed, err := v.metaOverlay.applyMknodBatch(records)
	if err != nil {
		t.Fatalf("applyMknodBatch fallback: committed=%d err=%s", committed, err)
	}
	if committed != 1 {
		t.Fatalf("fallback committed = %d, want 1", committed)
	}
	if got := unsupported.batchCalls.Load(); got == 0 {
		t.Fatal("MknodReservedBatch was not attempted")
	}
	if got := unsupported.mknodReservedCalls.Load(); got != 1 {
		t.Fatalf("fallback MknodReserved calls = %d, want 1", got)
	}
}

func makeTinyFileTxnRecords(t *testing.T, m meta.Meta, ctx Context, parent meta.Ino, name string, payload []byte) []*metaWALRecord {
	t.Helper()
	committer, ok := m.(reservedMknodMeta)
	if !ok {
		t.Fatal("metadata engine does not support reserved mknod")
	}
	var ino meta.Ino
	if st := committer.ReserveInode(ctx, &ino); st != 0 {
		t.Fatalf("reserve inode: %s", st)
	}
	now := time.Now()
	attr := &meta.Attr{
		Typ:       meta.TypeFile,
		Mode:      0644,
		Uid:       ctx.Uid(),
		Gid:       ctx.Gid(),
		Parent:    parent,
		Nlink:     1,
		Atime:     now.Unix(),
		Atimensec: uint32(now.Nanosecond()),
		Mtime:     now.Unix(),
		Mtimensec: uint32(now.Nanosecond()),
		Ctime:     now.Unix(),
		Ctimensec: uint32(now.Nanosecond()),
		Full:      true,
	}
	inlineID := (uint64(ino) + 1000) | meta.InlineSliceIDBit
	slice := meta.Slice{Id: inlineID, Size: uint32(len(payload)), Len: uint32(len(payload))}
	finalAttr := *attr
	finalAttr.Length = uint64(len(payload))
	finalAttr.Mode = 0600
	finalAttr.Mtime = now.Add(time.Second).Unix()
	finalAttr.Mtimensec = uint32(now.Nanosecond())
	finalAttr.Ctime = now.Add(2 * time.Second).Unix()
	finalAttr.Ctimensec = uint32(now.Nanosecond())
	return []*metaWALRecord{
		{
			Op:         "mknod",
			Seq:        1,
			Inode:      uint64(ino),
			Parent:     uint64(parent),
			Name:       name,
			Typ:        meta.TypeFile,
			Mode:       0644,
			Uid:        ctx.Uid(),
			Gids:       ctx.Gids(),
			Attr:       attr,
			RecordedAt: now.UnixNano(),
		},
		{
			Op:         "write_inline",
			Seq:        2,
			Inode:      uint64(ino),
			Indx:       0,
			Off:        0,
			Slice:      &slice,
			Payload:    append([]byte(nil), payload...),
			MtimeUnix:  now.Unix(),
			MtimeNsec:  uint32(now.Nanosecond()),
			RecordedAt: now.UnixNano(),
		},
		{
			Op:         "setattr",
			Seq:        3,
			Inode:      uint64(ino),
			Set:        meta.SetAttrMode | meta.SetAttrMtime | meta.SetAttrCtime,
			Attr:       &finalAttr,
			RecordedAt: now.UnixNano(),
		},
	}
}

func TestMetaLocalWALTinyFileTxnCommitsCreateInlineSetAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingTinyFileBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "tiny-txn-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	payload := []byte("tiny fused payload")
	records := makeTinyFileTxnRecords(t, counting, ctx, dir.Inode, "file", payload)
	committed, err := v.metaOverlay.applyTinyFileTxn(records)
	if err != nil {
		t.Fatalf("applyTinyFileTxn: committed=%d err=%s", committed, err)
	}
	if committed != len(records) {
		t.Fatalf("committed records = %d, want %d", committed, len(records))
	}
	if got := counting.tinyBatchCalls.Load(); got != 1 {
		t.Fatalf("TinyFileBatch calls = %d, want 1", got)
	}
	if got := counting.mknodReservedCalls.Load(); got != 0 {
		t.Fatalf("direct MknodReserved calls = %d, want 0", got)
	}
	if got := counting.writeInlineCalls.Load(); got != 0 {
		t.Fatalf("direct WriteInlineSlice calls = %d, want 0", got)
	}
	var ino meta.Ino
	var attr meta.Attr
	if st := counting.Meta.Lookup(ctx, dir.Inode, "file", &ino, &attr, false); st != 0 {
		t.Fatalf("lookup: %s", st)
	}
	if ino != meta.Ino(records[0].Inode) || attr.Length != uint64(len(payload)) || attr.Mode != 0600 {
		t.Fatalf("lookup attr = inode %d len %d mode %#o, want inode %d len %d mode 0600", ino, attr.Length, attr.Mode, records[0].Inode, len(payload))
	}
	var slices []meta.Slice
	if st := counting.Meta.Read(ctx, ino, 0, &slices); st != 0 {
		t.Fatalf("read slices: %s", st)
	}
	if len(slices) != 1 || slices[0].Id != records[1].Slice.Id {
		t.Fatalf("slices = %+v, want inline slice %d", slices, records[1].Slice.Id)
	}
	var gotPayload []byte
	inlineStore := counting.Meta.(meta.InlineSliceStore)
	if st := inlineStore.ReadInlineSlice(ctx, records[1].Slice.Id, &gotPayload); st != 0 {
		t.Fatalf("read inline payload: %s", st)
	}
	if string(gotPayload) != string(payload) {
		t.Fatalf("inline payload = %q, want %q", gotPayload, payload)
	}
}

func TestMetaLocalWALHoldsCreateUntilTinyWriteUpgradesTransaction(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	counting := &countingTinyFileBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	v.metaOverlay.RecordLookup(meta.RootInode, "held-tiny", nil, syscall.ENOENT)

	entry, fh, st := v.Create(ctx, meta.RootInode, "held-tiny", 0644, 0, syscall.O_WRONLY)
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	released := false
	defer func() {
		if !released {
			v.Release(ctx, entry.Inode, fh)
		}
	}()

	time.Sleep(20 * time.Millisecond)
	if got := counting.mknodReservedCalls.Load(); got != 0 {
		t.Fatalf("remote mknod calls before first write = %d, want 0", got)
	}
	if got := counting.tinyBatchCalls.Load(); got != 0 {
		t.Fatalf("tiny transaction calls before first write = %d, want 0", got)
	}

	payload := []byte("held tiny payload")
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("meta WAL flush: %s", err)
	}
	if got := counting.tinyBatchCalls.Load(); got != 1 {
		t.Fatalf("tiny transaction calls = %d, want 1", got)
	}
	if got := counting.mknodReservedCalls.Load(); got != 0 {
		t.Fatalf("standalone remote mknod calls = %d, want 0", got)
	}
	if got := counting.writeInlineCalls.Load(); got != 0 {
		t.Fatalf("standalone remote inline write calls = %d, want 0", got)
	}

	v.Release(ctx, entry.Inode, fh)
	released = true
}

func TestMetaLocalWALTinyFileTxnBatchesMultipleFiles(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingTinyFileBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "tiny-txn-batch-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	var records []*metaWALRecord
	for i := 0; i < 4; i++ {
		records = append(records, makeTinyFileTxnRecords(t, counting, ctx, dir.Inode, "file-"+itoa(i), []byte("tiny fused payload"))...)
	}
	v.metaOverlay.mu.Lock()
	v.metaOverlay.queue = append(v.metaOverlay.queue, records...)
	batch := v.metaOverlay.nextTinyFileTxnBatchLocked(0)
	v.metaOverlay.queue = nil
	v.metaOverlay.mu.Unlock()
	if len(batch) != len(records) {
		t.Fatalf("tiny txn record batch len = %d, want %d", len(batch), len(records))
	}

	committed, err := v.metaOverlay.applyTinyFileTxn(batch)
	if err != nil {
		t.Fatalf("applyTinyFileTxn batch: committed=%d err=%s", committed, err)
	}
	if committed != len(records) {
		t.Fatalf("committed records = %d, want %d", committed, len(records))
	}
	if got := counting.tinyBatchCalls.Load(); got != 1 {
		t.Fatalf("TinyFileBatch calls = %d, want 1", got)
	}
	if got := counting.maxBatchLen(); got != 4 {
		t.Fatalf("TinyFileBatch max len = %d, want 4", got)
	}
}

func TestMetaLocalWALRetryAllowsUnrelatedCreate(t *testing.T) {
	retry := &metaWALRecord{Op: "mknod", Seq: 1, Inode: 101, Parent: 10, Name: "retry"}
	unrelated := &metaWALRecord{Op: "mknod", Seq: 2, Inode: 202, Parent: 20, Name: "unrelated"}
	w := &metaLocalWAL{
		queue:    []*metaWALRecord{retry, unrelated},
		inflight: make(map[uint64]*metaWALRecord),
		retrySeq: retry.Seq,
		retryAt:  time.Now().Add(time.Minute),
		cond:     sync.NewCond(&sync.Mutex{}),
	}
	if got := w.nextDispatchIndexLocked(); got != 1 {
		t.Fatalf("dispatch index = %d, want unrelated create at 1", got)
	}
}

func TestMetaLocalWALRetryDispatchesEarlierDependency(t *testing.T) {
	predecessor := &metaWALRecord{Op: "unlink", Seq: 1, Inode: 101, Parent: 10, Name: "tmp"}
	retry := &metaWALRecord{Op: "mknod", Seq: 2, Inode: 102, Parent: 10, Name: "tmp"}
	w := &metaLocalWAL{
		queue:    []*metaWALRecord{predecessor, retry},
		inflight: make(map[uint64]*metaWALRecord),
		retrySeq: retry.Seq,
		retryAt:  time.Now().Add(time.Minute),
		cond:     sync.NewCond(&sync.Mutex{}),
	}
	if got := w.nextDispatchIndexLocked(); got != 0 {
		t.Fatalf("dispatch index = %d, want predecessor at 0", got)
	}
}

func TestMetaLocalWALTinyFileTxnDetectedInQueue(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	installMetaWALForTestWithSync(t, v, v.Meta, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	records := makeTinyFileTxnRecords(t, v.Meta, ctx, meta.RootInode, "queued", []byte("queued tiny payload"))
	v.metaOverlay.mu.Lock()
	v.metaOverlay.queue = append(v.metaOverlay.queue, records...)
	batch := v.metaOverlay.nextTinyFileTxnLocked(0)
	v.metaOverlay.queue = nil
	v.metaOverlay.mu.Unlock()
	if len(batch) != 3 {
		t.Fatalf("tiny txn batch len = %d, want 3", len(batch))
	}
}

func TestMetaLocalWALTinyFileTxnBinaryUpgradeSupersedesCreate(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := meta.NewContext(0, 0, []uint32{0})
	w, walPath := newManualMetaWALForTest(t, v.Meta, v.reader)
	w.RecordLookup(meta.RootInode, "tiny-upgrade", nil, syscall.ENOENT)

	var ino meta.Ino
	var attr meta.Attr
	if st, ok := w.TryMknod(ctx, meta.RootInode, "tiny-upgrade", meta.TypeFile, 0644, 0, 0, "", true, &ino, &attr); !ok || st != 0 {
		t.Fatalf("TryMknod: st=%s ok=%v", st, ok)
	}
	w.mu.Lock()
	seq, held := w.tinyFileHolds[ino]
	dispatch := w.nextDispatchIndexLocked()
	if !held || seq == 0 || dispatch != -1 {
		w.mu.Unlock()
		t.Fatalf("create hold = (%d,%v), dispatch=%d; want held and undispatchable", seq, held, dispatch)
	}
	w.mu.Unlock()
	payload := []byte("tiny upgrade payload")
	slice := meta.Slice{Id: (uint64(ino) + 20000) | meta.InlineSliceIDBit, Size: uint32(len(payload)), Len: uint32(len(payload))}
	mt := time.Now().Add(-time.Minute)
	if !w.TryWriteInline(ino, 0, 0, slice, mt, payload, v.reader, true) {
		t.Fatal("TryWriteInline did not upgrade pending create to tiny_file_txn")
	}
	w.mu.Lock()
	_, held = w.tinyFileHolds[ino]
	dispatch = w.nextDispatchIndexLocked()
	w.mu.Unlock()
	if held || dispatch != 0 {
		t.Fatalf("after tiny upgrade held=%v dispatch=%d, want false and 0", held, dispatch)
	}
	finalAttr := attr
	finalAttr.Mode = 0600
	finalAttr.Mtime = mt.Unix()
	finalAttr.Mtimensec = uint32(mt.Nanosecond())
	if _, ok := w.TrySetAttr(ino, meta.SetAttrMode|meta.SetAttrMtime, &finalAttr); !ok {
		t.Fatal("TrySetAttr did not upgrade pending tiny_file_txn")
	}

	w.mu.Lock()
	if len(w.queue) != 1 || w.queue[0].Op != "tiny_file_txn" {
		op := ""
		if len(w.queue) > 0 && w.queue[0] != nil {
			op = w.queue[0].Op
		}
		w.mu.Unlock()
		t.Fatalf("queue = %d records op=%q, want single tiny_file_txn", len(w.queue), op)
	}
	if w.queue[0].FinalAttr == nil || w.queue[0].FinalAttr.Mode != 0600 {
		final := w.queue[0].FinalAttr
		w.mu.Unlock()
		t.Fatalf("queued final attr = %+v, want mode 0600", final)
	}
	w.mu.Unlock()

	records, _, err := readMetaWALLive(walPath)
	if err != nil {
		t.Fatalf("read live wal: %s", err)
	}
	if len(records) != 1 || records[0].Op != "tiny_file_txn" {
		t.Fatalf("live records = %+v, want one tiny_file_txn", records)
	}
	if records[0].FinalAttr == nil || records[0].FinalAttr.Mode != 0600 {
		t.Fatalf("live final attr = %+v, want mode 0600", records[0].FinalAttr)
	}
	entry, _, ok := tinyFileTxnEntryAt(records, 0)
	if !ok {
		t.Fatal("live tiny_file_txn did not decode into TinyFileBatchEntry")
	}
	if string(entry.Payload) != string(payload) || entry.FinalAttr.Mode != 0600 {
		t.Fatalf("entry payload=%q final mode=%#o, want payload=%q mode=0600", entry.Payload, entry.FinalAttr.Mode, payload)
	}
}

func TestMetaLocalWALInlineWriteBatchDetectedAndCommitted(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	files := make([]*meta.Entry, 0, 4)
	for i := 0; i < 4; i++ {
		entry, st := v.Mknod(ctx, meta.RootInode, "inline-batch-"+itoa(i), 0644|syscall.S_IFREG, 0, 0)
		if st != 0 {
			t.Fatalf("mknod %d: %s", i, st)
		}
		files = append(files, entry)
	}

	counting := &countingInlineWriteBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	now := time.Now()
	records := make([]*metaWALRecord, 0, len(files))
	for i, entry := range files {
		payload := []byte("inline batch payload")
		slice := meta.Slice{
			Id:   (uint64(entry.Inode) + 20000) | meta.InlineSliceIDBit,
			Size: uint32(len(payload)),
			Len:  uint32(len(payload)),
		}
		records = append(records, &metaWALRecord{
			Op:         "write_inline",
			Seq:        uint64(i + 1),
			Inode:      uint64(entry.Inode),
			Slice:      &slice,
			Payload:    append([]byte(nil), payload...),
			MtimeUnix:  now.Unix(),
			MtimeNsec:  uint32(now.Nanosecond()),
			RecordedAt: now.UnixNano(),
		})
	}
	v.metaOverlay.mu.Lock()
	v.metaOverlay.queue = append(v.metaOverlay.queue, records...)
	batch := v.metaOverlay.nextInlineWriteBatchLocked(0)
	v.metaOverlay.queue = nil
	v.metaOverlay.mu.Unlock()
	if len(batch) != len(records) {
		t.Fatalf("inline write batch len = %d, want %d", len(batch), len(records))
	}

	committed, err := v.metaOverlay.applyInlineWriteBatch(batch)
	if err != nil {
		t.Fatalf("applyInlineWriteBatch: committed=%d err=%s", committed, err)
	}
	if committed != len(records) {
		t.Fatalf("committed records = %d, want %d", committed, len(records))
	}
	if got := counting.maxBatchLen(); got != len(records) {
		t.Fatalf("WriteInlineSliceOnceBatch max len = %d, want %d", got, len(records))
	}
	for _, rec := range records {
		var slices []meta.Slice
		if st := counting.Meta.Read(ctx, meta.Ino(rec.Inode), 0, &slices); st != 0 {
			t.Fatalf("read slices inode %d: %s", rec.Inode, st)
		}
		if len(slices) != 1 || slices[0].Id != rec.Slice.Id {
			t.Fatalf("slices inode %d = %+v, want %d", rec.Inode, slices, rec.Slice.Id)
		}
	}
}

func makeRenameBatchRecords(t *testing.T, v *VFS, ctx Context, parent meta.Ino, names []string) []*metaWALRecord {
	t.Helper()
	records := make([]*metaWALRecord, 0, len(names))
	for i, name := range names {
		entry, st := v.Mknod(ctx, parent, name+".tmp", 0644|syscall.S_IFREG, 0, 0)
		if st != 0 {
			t.Fatalf("mknod %s.tmp: %s", name, st)
		}
		records = append(records, &metaWALRecord{
			Op:         "rename",
			Seq:        uint64(i + 1),
			Inode:      uint64(entry.Inode),
			Parent:     uint64(parent),
			Name:       name + ".tmp",
			NewParent:  uint64(parent),
			NewName:    name,
			RecordedAt: time.Now().UnixNano(),
		})
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush setup wal: %s", err)
	}
	return records
}

func TestMetaLocalWALRenameBatchCommitsConsecutiveRecords(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingRenameBatchMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "rename-batch-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	names := []string{"a", "b", "c", "d"}
	records := makeRenameBatchRecords(t, v, ctx, dir.Inode, names)
	committed, err := v.metaOverlay.applyRenameBatch(records)
	if err != nil {
		t.Fatalf("applyRenameBatch: committed=%d err=%s", committed, err)
	}
	if committed != len(records) {
		t.Fatalf("committed = %d, want %d", committed, len(records))
	}
	if maxLen := counting.maxBatchLen(); maxLen < 2 {
		t.Fatalf("max RenameBatch len = %d, want at least 2", maxLen)
	}
	if got := counting.renameCalls.Load(); got != 0 {
		t.Fatalf("direct Rename calls after batch = %d, want 0", got)
	}
	for i, name := range names {
		var got meta.Ino
		var attr meta.Attr
		if st := v.Meta.Lookup(ctx, dir.Inode, name, &got, &attr, false); st != 0 {
			t.Fatalf("lookup %s: %s", name, st)
		}
		if got != meta.Ino(records[i].Inode) || attr.Typ != meta.TypeFile {
			t.Fatalf("lookup %s = inode %d typ %d, want inode %d type file", name, got, attr.Typ, records[i].Inode)
		}
	}
}

func TestMetaLocalWALRenameBatchFallsBackToSingleRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	unsupported := &unsupportedRenameBatchMeta{Meta: v.Meta}
	v.Meta = unsupported
	installMetaWALForTestWithSync(t, v, unsupported, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "rename-fallback-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}

	records := makeRenameBatchRecords(t, v, ctx, dir.Inode, []string{"a", "b", "c", "d"})
	committed, err := v.metaOverlay.applyRenameBatch(records)
	if err != nil {
		t.Fatalf("applyRenameBatch fallback: committed=%d err=%s", committed, err)
	}
	if committed != 1 {
		t.Fatalf("fallback committed = %d, want 1", committed)
	}
	if got := unsupported.batchCalls.Load(); got == 0 {
		t.Fatal("RenameBatch was not attempted")
	}
	if got := unsupported.renameCalls.Load(); got != 1 {
		t.Fatalf("fallback Rename calls = %d, want 1", got)
	}
}

func makeUnlinkBatchRecords(t *testing.T, v *VFS, ctx Context, parent meta.Ino, names []string) []*metaWALRecord {
	t.Helper()
	records := make([]*metaWALRecord, 0, len(names))
	for i, name := range names {
		entry, st := v.Mknod(ctx, parent, name, 0644|syscall.S_IFREG, 0, 0)
		if st != 0 {
			t.Fatalf("mknod %s: %s", name, st)
		}
		records = append(records, &metaWALRecord{
			Op:         "unlink",
			Seq:        uint64(i + 1),
			Inode:      uint64(entry.Inode),
			Parent:     uint64(parent),
			Name:       name,
			RecordedAt: time.Now().UnixNano(),
		})
	}
	return records
}

func TestMetaLocalWALUnlinkBatchSelectionPreservesParentOrder(t *testing.T) {
	firstParent := uint64(meta.RootInode)
	secondParent := firstParent + 100
	w := &metaLocalWAL{
		queue: []*metaWALRecord{
			{Op: "unlink", Seq: 1, Inode: 101, Parent: firstParent, Name: "a"},
			{Op: "unlink", Seq: 2, Inode: 102, Parent: firstParent, Name: "b"},
			{Op: "unlink", Seq: 3, Inode: 103, Parent: secondParent, Name: "c"},
		},
		inflight: make(map[uint64]*metaWALRecord),
	}
	batch := w.nextUnlinkBatchLocked(0)
	if len(batch) != 2 || batch[0].Seq != 1 || batch[1].Seq != 2 {
		t.Fatalf("unlink batch = %+v, want seqs 1,2", batch)
	}

	w.queue = []*metaWALRecord{
		{Op: "unlink", Seq: 1, Inode: 101, Parent: firstParent, Name: "a"},
		{Op: "setattr", Seq: 2, Inode: 200, Set: meta.SetAttrMode, Attr: &meta.Attr{Mode: 0600}},
		{Op: "unlink", Seq: 3, Inode: 103, Parent: firstParent, Name: "c"},
	}
	if batch := w.nextUnlinkBatchLocked(0); batch != nil {
		t.Fatalf("unlink batch crossed intervening setattr: %+v", batch)
	}
}

func TestMetaLocalWALUnlinkBatchCommitsAndReplaysIdempotently(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "unlink-batch-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	names := []string{"a", "b", "c", "d"}
	records := makeUnlinkBatchRecords(t, v, ctx, dir.Inode, names)
	counting := &countingUnlinkBatchMeta{Meta: v.Meta}
	w := &metaLocalWAL{m: counting}

	committed, err := w.applyUnlinkBatch(records)
	if err != nil || committed != len(records) {
		t.Fatalf("applyUnlinkBatch: committed=%d err=%v", committed, err)
	}
	if maxLen := counting.maxBatchLen(); maxLen != len(records) {
		t.Fatalf("max BatchUnlink len = %d, want %d", maxLen, len(records))
	}
	if got := counting.unlinks.Load(); got != 0 {
		t.Fatalf("direct Unlink calls after batch = %d, want 0", got)
	}
	for _, rec := range records {
		var inode meta.Ino
		var attr meta.Attr
		if st := v.Meta.Lookup(ctx, dir.Inode, rec.Name, &inode, &attr, false); st != syscall.ENOENT {
			t.Fatalf("lookup deleted %s = %s, want ENOENT", rec.Name, st)
		}
	}

	committed, err = w.applyUnlinkBatch(records)
	if err != nil || committed != len(records) {
		t.Fatalf("replay applyUnlinkBatch: committed=%d err=%v", committed, err)
	}
}

func TestMetaLocalWALUnlinkBatchFallsBackToOneRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "unlink-fallback-dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	records := makeUnlinkBatchRecords(t, v, ctx, dir.Inode, []string{"a", "b"})
	counting := &countingUnlinkBatchMeta{Meta: v.Meta, batchStatus: syscall.ENOTSUP}
	w := &metaLocalWAL{m: counting}

	committed, err := w.applyUnlinkBatch(records)
	if err != nil || committed != 1 {
		t.Fatalf("applyUnlinkBatch fallback: committed=%d err=%v", committed, err)
	}
	if got := counting.unlinks.Load(); got != 1 {
		t.Fatalf("fallback Unlink calls = %d, want 1", got)
	}
	for i, rec := range records {
		var inode meta.Ino
		var attr meta.Attr
		got := v.Meta.Lookup(ctx, dir.Inode, rec.Name, &inode, &attr, false)
		want := syscall.Errno(0)
		if i == 0 {
			want = syscall.ENOENT
		}
		if got != want {
			t.Fatalf("lookup %s = %s, want %s", rec.Name, got, want)
		}
	}
}

func TestVFSSetAttrKeepsLocalAttrStableAfterRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingGetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "tar-dir", 0700, 0)
	if st != 0 {
		t.Fatalf("mkdir tar-dir: %s", st)
	}

	mt := time.Now().Add(-time.Hour).Truncate(time.Nanosecond)
	entry, st := v.SetAttr(ctx, dir.Inode, int(meta.SetAttrMode|meta.SetAttrMtime|metaWALFattrCtime), 0, 0755, 0, 0, 0, mt.Unix(), 0, uint32(mt.Nanosecond()), 0)
	if st != 0 {
		t.Fatalf("setattr dir mode/mtime: %s", st)
	}
	if entry == nil || entry.Attr == nil {
		t.Fatal("setattr returned nil attr")
	}
	want := *entry.Attr
	if err := v.metaOverlay.FlushInode(dir.Inode); err != nil {
		t.Fatalf("flush dir setattr: %s", err)
	}
	stale := *dir.Attr
	v.metaOverlay.RecordRemoteAttr(dir.Inode, &stale)
	staleEntry := &meta.Entry{Inode: dir.Inode, Name: []byte("tar-dir"), Attr: &stale}
	v.metaOverlay.RecordEntry(meta.RootInode, "tar-dir", staleEntry)
	v.metaOverlay.RecordLookup(meta.RootInode, "tar-dir", staleEntry, 0)

	counting.getAttrCalls.Store(0)
	got, st := v.GetAttr(ctx, dir.Inode, 0)
	if st != 0 {
		t.Fatalf("getattr after committed local setattr: %s", st)
	}
	if got == nil || got.Attr == nil {
		t.Fatal("getattr after committed local setattr returned nil attr")
	}
	if calls := counting.getAttrCalls.Load(); calls != 0 {
		t.Fatalf("backend GetAttr calls after committed local setattr = %d, want 0", calls)
	}
	if got.Attr.Mode != want.Mode ||
		got.Attr.Mtime != want.Mtime || got.Attr.Mtimensec != want.Mtimensec ||
		got.Attr.Ctime != want.Ctime || got.Attr.Ctimensec != want.Ctimensec {
		t.Fatalf("local attr changed after remote commit: got mode=%04o mtime=%d.%d ctime=%d.%d want mode=%04o mtime=%d.%d ctime=%d.%d",
			got.Attr.Mode, got.Attr.Mtime, got.Attr.Mtimensec, got.Attr.Ctime, got.Attr.Ctimensec,
			want.Mode, want.Mtime, want.Mtimensec, want.Ctime, want.Ctimensec)
	}
}

func TestVFSSetAttrInGitUsesLocalWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:        v.Meta,
		setAttrHit:  make(chan struct{}),
		setAttrWait: make(chan struct{}),
	}
	v.Meta = blocking
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	setAttrReleased := false
	t.Cleanup(func() {
		if !setAttrReleased {
			close(blocking.setAttrWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}
	entry, fh, st := v.Create(ctx, gitDir.Inode, "config", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create .git/config: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)

	done := make(chan syscall.Errno, 1)
	go func() {
		_, st := v.SetAttr(ctx, entry.Inode, int(meta.SetAttrMode|metaWALFattrCtime), 0, 0600, 0, 0, 0, 0, 0, 0, 0)
		done <- st
	}()
	waitMetaWALStarted(t, blocking.setAttrHit, ".git setattr")
	select {
	case st := <-done:
		if st != 0 {
			t.Fatalf("local .git setattr: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal(".git setattr waited for backend commit")
	}
	got, st := v.GetAttr(ctx, entry.Inode, 0)
	if st != 0 || got == nil || got.Attr == nil || got.Attr.Mode != 0600 {
		t.Fatalf("overlay .git/config mode before backend commit: entry=%+v errno=%s", got, st)
	}
	close(blocking.setAttrWait)
	setAttrReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush .git setattr: %s", err)
	}
}

func TestVFSSetAttrMtimePiggybacksPendingWrite(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingSetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	file, fh, st := v.Create(ctx, dir.Inode, "tmp", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create tmp: %s", st)
	}
	released := false
	defer func() {
		if !released {
			v.Release(ctx, file.Inode, fh)
		}
	}()
	if st := v.Write(ctx, file.Inode, []byte("payload"), 0, fh); st != 0 {
		t.Fatalf("write tmp: %s", st)
	}

	counting.setAttrCalls.Store(0)
	mt := time.Now().Add(-time.Hour)
	entry, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrMtime|meta.SetAttrCtime|fuseFattrFHBit), fh, 0, 0, 0, 0, mt.Unix(), 0, uint32(mt.Nanosecond()), 0)
	if st != 0 {
		t.Fatalf("setattr pending-write mtime: %s", st)
	}
	if got := counting.setAttrCalls.Load(); got != 0 {
		t.Fatalf("backend SetAttr calls with pending write = %d, want 0", got)
	}
	if entry.Attr.Length != uint64(len("payload")) {
		t.Fatalf("local length after piggyback setattr = %d, want %d", entry.Attr.Length, len("payload"))
	}
	if entry.Attr.Mtime != mt.Unix() || entry.Attr.Mtimensec != uint32(mt.Nanosecond()) {
		t.Fatalf("local mtime = %d.%d, want %d.%d", entry.Attr.Mtime, entry.Attr.Mtimensec, mt.Unix(), uint32(mt.Nanosecond()))
	}

	archiveMt := mt.Add(-time.Hour)
	entry, st = v.SetAttr(ctx, file.Inode, int(meta.SetAttrMtime|meta.SetAttrCtime), 0, 0, 0, 0, 0, archiveMt.Unix(), 0, uint32(archiveMt.Nanosecond()), 0)
	if st != 0 {
		t.Fatalf("path setattr pending-write mtime: %s", st)
	}
	if got := counting.setAttrCalls.Load(); got != 0 {
		t.Fatalf("backend SetAttr calls with pending write path mtime = %d, want 0", got)
	}
	if entry.Attr.Length != uint64(len("payload")) {
		t.Fatalf("local length after path piggyback setattr = %d, want %d", entry.Attr.Length, len("payload"))
	}
	if entry.Attr.Mtime != archiveMt.Unix() || entry.Attr.Mtimensec != uint32(archiveMt.Nanosecond()) {
		t.Fatalf("local path mtime = %d.%d, want %d.%d", entry.Attr.Mtime, entry.Attr.Mtimensec, archiveMt.Unix(), uint32(archiveMt.Nanosecond()))
	}

	if st := v.Flush(ctx, file.Inode, fh, 0); st != 0 {
		t.Fatalf("flush after piggyback setattr: %s", st)
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("meta overlay flush: %s", err)
	}
	var attr meta.Attr
	if st := v.Meta.GetAttr(ctx, file.Inode, &attr); st != 0 {
		t.Fatalf("backend getattr after flush: %s", st)
	}
	if attr.Length != uint64(len("payload")) {
		t.Fatalf("backend length after flush = %d, want %d", attr.Length, len("payload"))
	}
	if attr.Mtime != archiveMt.Unix() || attr.Mtimensec != uint32(archiveMt.Nanosecond()) {
		t.Fatalf("backend mtime after flush = %d.%d, want %d.%d", attr.Mtime, attr.Mtimensec, archiveMt.Unix(), uint32(archiveMt.Nanosecond()))
	}

	v.Release(ctx, file.Inode, fh)
	released = true
	for i := 0; i < 100 && len(v.findAllHandles(file.Inode)) > 0; i++ {
		time.Sleep(time.Millisecond)
	}
	if handles := len(v.findAllHandles(file.Inode)); handles != 0 {
		t.Fatalf("open handles after release = %d, want 0", handles)
	}

	counting.setAttrCalls.Store(0)
	mt = archiveMt.Add(-time.Hour)
	if _, st := v.SetAttr(ctx, file.Inode, int(meta.SetAttrMtime|meta.SetAttrCtime), 0, 0, 0, 0, 0, mt.Unix(), 0, uint32(mt.Nanosecond()), 0); st != 0 {
		t.Fatalf("setattr after pending write flush: %s", st)
	}
	if got := counting.setAttrCalls.Load(); got != 0 {
		t.Fatalf("backend SetAttr calls before local WAL flush = %d, want 0", got)
	}
	if err := v.metaOverlay.FlushInode(file.Inode); err != nil {
		t.Fatalf("flush post-write setattr: %s", err)
	}
	if got := counting.setAttrCalls.Load(); got == 0 {
		t.Fatal("backend SetAttr was not committed by local WAL flush")
	}
}

func TestMetaLocalWALFlushInodeWaitsForPendingSetAttrRecord(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	blocking := &blockingMeta{
		Meta:        v.Meta,
		setAttrHit:  make(chan struct{}),
		setAttrWait: make(chan struct{}),
	}
	installMetaWALForTest(t, v, blocking)
	setAttrReleased := false
	t.Cleanup(func() {
		if !setAttrReleased {
			close(blocking.setAttrWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	_, file := createMetaWALTestFile(t, v, ctx)

	if _, ok := v.metaOverlay.TrySetAttr(file.Inode, meta.SetAttrMode, &meta.Attr{Mode: 0600}); !ok {
		t.Fatal("TrySetAttr did not accept mode update")
	}
	waitMetaWALStarted(t, blocking.setAttrHit, "setattr")

	done := make(chan error, 1)
	go func() {
		done <- v.metaOverlay.FlushInode(file.Inode)
	}()
	select {
	case err := <-done:
		t.Fatalf("FlushInode returned before pending setattr committed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(blocking.setAttrWait)
	setAttrReleased = true
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("FlushInode after setattr release: %s", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("FlushInode did not finish after pending setattr release")
	}
}

func TestVFSSetAttrRootSkipsMtimePermissionPrecheck(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingCheckSetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	_, file := createMetaWALTestFile(t, v, ctx)

	counting.checkSetAttrCalls.Store(0)
	if _, st := v.SetAttr(ctx, file.Inode, meta.SetAttrMtime, 0, 0, 0, 0, time.Now().Unix(), time.Now().Unix(), 0, 123, 0); st != 0 {
		t.Fatalf("root setattr mtime: %s", st)
	}
	if got := counting.checkSetAttrCalls.Load(); got != 0 {
		t.Fatalf("root CheckSetAttr calls = %d, want 0", got)
	}

	userCtx := NewLogContext(meta.NewContext(0, 1000, []uint32{1000}))
	counting.checkSetAttrCalls.Store(0)
	_, _ = v.SetAttr(userCtx, file.Inode, meta.SetAttrMtime, 0, 0, 0, 0, time.Now().Unix(), time.Now().Unix(), 0, 456, 0)
	if got := counting.checkSetAttrCalls.Load(); got == 0 {
		t.Fatal("non-root mtime setattr did not call CheckSetAttr")
	}
}

func TestMetaLocalWALReaddirAppendsOverlayOnlyEntriesOnFirstPage(t *testing.T) {
	w := &metaLocalWAL{
		entries:   make(map[meta.Ino]map[string]*meta.Entry),
		knownDirs: make(map[meta.Ino]bool),
	}
	parent := meta.Ino(10)
	w.RecordEntry(parent, "a", &meta.Entry{Inode: 11, Name: []byte("a"), Attr: &meta.Attr{Typ: meta.TypeFile}})
	w.RecordEntry(parent, "b", &meta.Entry{Inode: 12, Name: []byte("b"), Attr: &meta.Attr{Typ: meta.TypeFile}})

	page := []*meta.Entry{{Inode: 11, Name: []byte("a"), Attr: &meta.Attr{Typ: meta.TypeFile}}}
	out := w.ApplyReaddir(parent, page, 0)
	if len(out) != 2 {
		t.Fatalf("first-page entries = %d, want 2", len(out))
	}
	if string(out[0].Name) != "a" || string(out[1].Name) != "b" {
		t.Fatalf("first-page names = %q,%q; want a,b", out[0].Name, out[1].Name)
	}
	page = []*meta.Entry{{Inode: 11, Name: []byte("a"), Attr: &meta.Attr{Typ: meta.TypeFile}}}
	out = w.ApplyReaddir(parent, page, 1)
	if len(out) != 1 {
		t.Fatalf("non-first-page entries = %d, want 1", len(out))
	}
	if string(out[0].Name) != "a" {
		t.Fatalf("non-first-page entry name = %q, want a", out[0].Name)
	}
}

func TestVFSReaddirShowsPendingCreateBeforeRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:      v.Meta,
		mknodHit:  make(chan struct{}),
		mknodWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	mknodReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
	})
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	entry, fh, st := v.Create(ctx, dir.Inode, "pending", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create pending: %s", st)
	}
	payload := make([]byte, metaWALInlineMinAsyncLen)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write pending: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush pending: %s", st)
	}
	waitMetaWALStarted(t, blocking.mknodHit, "tiny transaction mknod")
	v.Release(ctx, entry.Inode, fh)
	for i := 0; i < 100 && len(v.findAllHandles(entry.Inode)) > 0; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if handles := len(v.findAllHandles(entry.Inode)); handles != 0 {
		t.Fatalf("handles after release = %d, want 0", handles)
	}

	dfh, st := v.Opendir(ctx, dir.Inode, 0)
	if st != 0 {
		t.Fatalf("opendir: %s", st)
	}
	entries, _, st := v.Readdir(ctx, dir.Inode, 1024, 0, dfh, true)
	if st != 0 {
		t.Fatalf("readdir: %s", st)
	}
	next, _, st := v.Readdir(ctx, dir.Inode, 1024, len(entries), dfh, true)
	if st != 0 {
		t.Fatalf("readdir after merged snapshot: %s", st)
	}
	if len(next) != 0 {
		t.Fatalf("readdir after merged snapshot returned %d duplicate entries", len(next))
	}
	v.Releasedir(ctx, dir.Inode, dfh)
	found := false
	for _, e := range entries {
		if string(e.Name) == "pending" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("pending local create was not visible in readdir: %+v", entries)
	}

	if st := v.Unlink(ctx, dir.Inode, "pending"); st != 0 {
		t.Fatalf("unlink pending: %s", st)
	}
	done := make(chan syscall.Errno, 1)
	go func() {
		done <- v.Rmdir(ctx, meta.RootInode, "d")
	}()
	select {
	case st := <-done:
		t.Fatalf("rmdir returned before pending mknod was released: %s", st)
	case <-time.After(50 * time.Millisecond):
	}
	close(blocking.mknodWait)
	mknodReleased = true
	select {
	case st := <-done:
		if st != 0 {
			t.Fatalf("rmdir after pending unlink flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("rmdir did not finish after pending mknod release")
	}
}

func TestMetaLocalWALFlushPatchesOverlayAttrWithoutGetAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingGetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTest(t, v, counting)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	dir, st := v.Mkdir(ctx, meta.RootInode, "d", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	entry, fh, st := v.Create(ctx, dir.Inode, "file", 0644, 0, uint32(os.O_RDWR|os.O_CREATE))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}

	counting.getAttrCalls.Store(0)
	payload := []byte("payload")
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}
	if got := counting.getAttrCalls.Load(); got != 0 {
		t.Fatalf("GetAttr calls during overlay flush refresh = %d, want 0", got)
	}

	got, st := v.Lookup(ctx, dir.Inode, "file")
	if st != 0 {
		t.Fatalf("lookup: %s", st)
	}
	if got.Attr.Length != 7 {
		t.Fatalf("overlay length after flush = %d, want 7", got.Attr.Length)
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALKnownInodeENOENTSliceIsNotCommitted(t *testing.T) {
	w := &metaLocalWAL{
		m:       &enoentReadMeta{},
		entries: make(map[meta.Ino]map[string]*meta.Entry),
		parents: make(map[meta.Ino]metaWALParentName),
	}
	w.RecordEntry(meta.RootInode, "known", &meta.Entry{
		Inode: 2,
		Attr:  &meta.Attr{Typ: meta.TypeFile, Nlink: 1, Full: true},
	})
	committed, err := w.sliceCommitted(meta.Background(), 2, 0, 123)
	if err != nil {
		t.Fatalf("sliceCommitted: %s", err)
	}
	if committed {
		t.Fatal("known inode with ENOENT chunk list was treated as committed")
	}
}

func TestMetaLocalWALKnownInodeWriteInlineENOENTRetries(t *testing.T) {
	w := &metaLocalWAL{
		m:       &enoentWriteMeta{},
		entries: make(map[meta.Ino]map[string]*meta.Entry),
		parents: make(map[meta.Ino]metaWALParentName),
	}
	w.RecordEntry(meta.RootInode, "known", &meta.Entry{
		Inode: 2,
		Attr:  &meta.Attr{Typ: meta.TypeFile, Nlink: 1, Full: true},
	})
	err := w.applyRemote(&metaWALRecord{
		Op:    "write_inline",
		Inode: 2,
		Indx:  0,
		Off:   0,
		Slice: &meta.Slice{Id: meta.InlineSliceIDBit | 1, Size: 1, Len: 1},
	})
	if err == nil {
		t.Fatal("known inode write_inline ENOENT was swallowed")
	}
}

func TestMetaLocalWALDirectoryRemoteAttrCache(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingGetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	dir, st := v.Mkdir(ctx, meta.RootInode, "dir", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	counting.getAttrCalls.Store(0)
	got, st := v.GetAttr(ctx, dir.Inode, 0)
	if st != 0 {
		t.Fatalf("getattr cached dir: %s", st)
	}
	if got == nil || got.Attr == nil || got.Attr.Typ != meta.TypeDirectory {
		t.Fatalf("getattr cached dir returned %+v", got)
	}
	if calls := counting.getAttrCalls.Load(); calls != 0 {
		t.Fatalf("backend GetAttr calls for cached dir = %d, want 0", calls)
	}

	file, st := v.Mknod(ctx, dir.Inode, "file", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod file: %s", st)
	}
	counting.getAttrCalls.Store(0)
	if _, st := v.GetAttr(ctx, file.Inode, 0); st != 0 {
		t.Fatalf("first file getattr: %s", st)
	}
	if _, st := v.GetAttr(ctx, file.Inode, 0); st != 0 {
		t.Fatalf("second file getattr: %s", st)
	}
	if calls := counting.getAttrCalls.Load(); calls != 2 {
		t.Fatalf("backend GetAttr calls for file = %d, want 2", calls)
	}
}

func TestMetaLocalWALReadOnlyOpenUsesCachedAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	counting := &countingGetAttrMeta{Meta: v.Meta}
	v.Meta = counting
	installMetaWALForTestWithSync(t, v, counting, metaWALSyncModeAsync)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))

	var ino meta.Ino
	var attr meta.Attr
	if st := counting.Meta.Mknod(ctx, meta.RootInode, "known", meta.TypeFile, 0644, 0, 0, "", &ino, &attr); st != 0 {
		t.Fatalf("backend mknod known: %s", st)
	}
	v.metaOverlay.RecordEntry(meta.RootInode, "known", &meta.Entry{
		Inode: ino,
		Attr:  &attr,
	})
	counting.getAttrCalls.Store(0)
	entry, fh, st := v.Open(ctx, ino, syscall.O_RDONLY)
	if st != 0 {
		t.Fatalf("open cached file: %s", st)
	}
	v.Release(ctx, ino, fh)
	if entry == nil || entry.Attr == nil || entry.Attr.Typ != meta.TypeFile {
		t.Fatalf("open cached file returned %+v", entry)
	}
	if calls := counting.getAttrCalls.Load(); calls != 0 {
		t.Fatalf("backend GetAttr calls during cached open = %d, want 0", calls)
	}

	v.metaOverlay.RecordAttr(ino, &attr)
	if _, ok := v.metaOverlay.GetOpenAttr(ino); ok {
		t.Fatal("cached open attr survived RecordAttr")
	}
}

func TestMetaLocalWALAccessUsesOverlayAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	accessMeta := &enoentAccessMeta{Meta: v.Meta}
	v.Meta = accessMeta
	installMetaWALForTest(t, v, accessMeta)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	v.metaOverlay.RecordEntry(meta.RootInode, "known", &meta.Entry{
		Inode: 2,
		Attr: &meta.Attr{
			Typ:   meta.TypeFile,
			Mode:  0644,
			Uid:   0,
			Gid:   0,
			Nlink: 1,
			Full:  true,
		},
	})
	v.metaOverlay.PatchAttr(2, 0, time.Now())
	if st := v.Access(ctx, 2, unix.W_OK); st != 0 {
		t.Fatalf("access via overlay attr: %s", st)
	}
}

func TestMetaLocalWALGetAttrUsesOverlayAttr(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	getAttrMeta := &enoentGetAttrMeta{Meta: v.Meta}
	v.Meta = getAttrMeta
	installMetaWALForTest(t, v, getAttrMeta)
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	v.metaOverlay.RecordEntry(meta.RootInode, "known", &meta.Entry{
		Inode: 2,
		Attr: &meta.Attr{
			Typ:    meta.TypeFile,
			Mode:   0644,
			Uid:    0,
			Gid:    0,
			Nlink:  1,
			Length: 7,
			Full:   true,
		},
	})
	v.metaOverlay.PatchAttr(2, 7, time.Now())
	entry, st := v.GetAttr(ctx, 2, 0)
	if st != 0 {
		t.Fatalf("getattr via overlay attr: %s", st)
	}
	if entry.Attr.Length != 7 {
		t.Fatalf("overlay getattr length = %d, want 7", entry.Attr.Length)
	}
}

func TestMetaLocalWALInlineWriteVisibleBeforeRemoteCommit(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:      v.Meta,
		writeHit:  make(chan struct{}),
		writeWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	writeReleased := false
	t.Cleanup(func() {
		if !writeReleased {
			close(blocking.writeWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, meta.RootInode, "inline", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	payload := make([]byte, 256)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}

	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush waited for backend Write instead of local WAL")
	}
	waitMetaWALStarted(t, blocking.writeHit, "write_inline")

	var remote []meta.Slice
	st = blocking.Meta.Read(meta.Background(), entry.Inode, 0, &remote)
	if st != 0 && st != syscall.ENOENT {
		t.Fatalf("backend read before release: %s", st)
	}
	if len(remote) != 0 {
		t.Fatalf("backend chunk list committed before release: %+v", remote)
	}

	attrEntry, st := v.GetAttr(ctx, entry.Inode, 0)
	if st != 0 {
		t.Fatalf("getattr before release: %s", st)
	}
	if attrEntry.Attr.Length != uint64(len(payload)) {
		t.Fatalf("overlay length before release: want %d got %d", len(payload), attrEntry.Attr.Length)
	}

	buf := make([]byte, len(payload))
	n, st := v.Read(ctx, entry.Inode, buf, 0, fh)
	if st != 0 {
		t.Fatalf("read before release: %s", st)
	}
	if n != len(payload) || string(buf) != string(payload) {
		t.Fatalf("read before release mismatch: n=%d got %q want %q", n, buf, payload)
	}
	v.Release(ctx, entry.Inode, fh)

	reopened, rfh, st := v.Open(ctx, entry.Inode, uint32(os.O_RDONLY))
	if st != 0 {
		t.Fatalf("reopen before release: %s", st)
	}
	if reopened.Attr.Length != uint64(len(payload)) {
		t.Fatalf("reopen length before release: want %d got %d", len(payload), reopened.Attr.Length)
	}
	reopenBuf := make([]byte, len(payload))
	n, st = v.Read(ctx, entry.Inode, reopenBuf, 0, rfh)
	if st != 0 {
		t.Fatalf("reopen read before release: %s", st)
	}
	if n != len(payload) || string(reopenBuf) != string(payload) {
		t.Fatalf("reopen read before release mismatch: n=%d got %q want %q", n, reopenBuf, payload)
	}
	v.Release(ctx, entry.Inode, rfh)

	close(blocking.writeWait)
	writeReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
	if st := blocking.Meta.Read(meta.Background(), entry.Inode, 0, &remote); st != 0 {
		t.Fatalf("backend read after release: %s", st)
	}
	if len(remote) != 1 || remote[0].Len != uint32(len(payload)) || !meta.IsInlineSliceID(remote[0].Id) {
		t.Fatalf("backend inline slice after release: %+v", remote)
	}
}

func TestMetaLocalWALSubMinTinyInlineExistingFileUsesSyncInlineWriter(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, meta.RootInode, "existing-tiny", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create existing: %s", st)
	}
	releaseMetaWALHandleAndWait(t, v, ctx, entry.Inode, fh)

	blocking := &blockingMeta{
		Meta:            v.Meta,
		writeInlineHit:  make(chan struct{}),
		writeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	writeReleased := false
	t.Cleanup(func() {
		if !writeReleased {
			close(blocking.writeInlineWait)
		}
	})

	_, fh, st = v.Open(ctx, entry.Inode, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("open existing: %s", st)
	}
	payload := make([]byte, 96)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}

	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	waitMetaWALStarted(t, blocking.writeInlineHit, "sub-min tiny sync inline writer")
	select {
	case st := <-flushDone:
		t.Fatalf("sub-min tiny inline flush returned before WriteInlineSlice was released: %s", st)
	case <-time.After(200 * time.Millisecond):
	}

	close(blocking.writeInlineWait)
	writeReleased = true
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("flush after release: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush did not complete after WriteInlineSlice was released")
	}
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALSubMinLocalCreateUsesTinyFileTransaction(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:            v.Meta,
		mknodHit:        make(chan struct{}),
		mknodWait:       make(chan struct{}),
		storeInlineHit:  make(chan struct{}),
		storeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)

	var cacheCalls atomic.Int64
	v.StoreInodeCache = func(ino meta.Ino, off uint64, data []byte) syscall.Errno {
		cacheCalls.Add(1)
		return 0
	}
	mknodReleased := false
	storeReleased := false
	t.Cleanup(func() {
		if !mknodReleased {
			close(blocking.mknodWait)
		}
		if !storeReleased {
			close(blocking.storeInlineWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	if _, st := v.Lookup(ctx, meta.RootInode, "submin-sync"); st != syscall.ENOENT {
		t.Fatalf("preflight lookup: %s", st)
	}
	entry, fh, st := v.Create(ctx, meta.RootInode, "submin-sync", 0644, 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	select {
	case <-blocking.mknodHit:
		t.Fatal("remote mknod started before the first write decision")
	case <-time.After(20 * time.Millisecond):
	}

	payload := make([]byte, 96)
	for i := range payload {
		payload[i] = byte('A' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}

	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	waitMetaWALStarted(t, blocking.mknodHit, "tiny transaction mknod")
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("local WAL flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush waited for remote tiny transaction mknod")
	}
	if got := cacheCalls.Load(); got != 0 {
		t.Fatalf("StoreInodeCache calls = %d, want 0", got)
	}

	close(blocking.mknodWait)
	mknodReleased = true
	waitMetaWALStarted(t, blocking.storeInlineHit, "tiny transaction inline payload")

	close(blocking.storeInlineWait)
	storeReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALInlinePayloadStoredByBackgroundWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:            v.Meta,
		storeInlineHit:  make(chan struct{}),
		storeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	storeReleased := false
	t.Cleanup(func() {
		if !storeReleased {
			close(blocking.storeInlineWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, meta.RootInode, "wal-payload", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	payload := make([]byte, 256)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}

	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("flush: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush waited for foreground StoreInlineSlice")
	}
	waitMetaWALStarted(t, blocking.storeInlineHit, "store_inline")

	close(blocking.storeInlineWait)
	storeReleased = true
	if err := v.metaOverlay.Flush(); err != nil {
		t.Fatalf("flush wal: %s", err)
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALInlineFlushDoesNotInvalidateKernelData(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	installMetaWALForTestWithSync(t, v, v.Meta, metaWALSyncModeAsync)
	var invalidates atomic.Int64
	v.InvalidateInode = func(ino meta.Ino) syscall.Errno {
		invalidates.Add(1)
		return 0
	}

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, meta.RootInode, "inline-no-notify", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	payload := make([]byte, metaWALInlineMinAsyncLen)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}
	if got := invalidates.Load(); got != 0 {
		t.Fatalf("inode invalidations after inline WAL flush = %d, want 0", got)
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALGitExistingTinyInlineFallsBackToSync(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	gitDir, st := v.Mkdir(ctx, meta.RootInode, ".git", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir .git: %s", st)
	}
	entry, fh, st := v.Create(ctx, gitDir.Inode, "config", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create config: %s", st)
	}
	releaseMetaWALHandleAndWait(t, v, ctx, entry.Inode, fh)

	blocking := &blockingMeta{
		Meta:            v.Meta,
		writeInlineHit:  make(chan struct{}),
		writeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	writeReleased := false
	t.Cleanup(func() {
		if !writeReleased {
			close(blocking.writeInlineWait)
		}
	})

	_, fh, st = v.Open(ctx, entry.Inode, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("open config: %s", st)
	}
	payload := make([]byte, 96)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, payload, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}

	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	waitMetaWALStarted(t, blocking.writeInlineHit, "git tiny sync inline writer")
	select {
	case st := <-flushDone:
		t.Fatalf(".git tiny inline flush returned before WriteInlineSlice was released: %s", st)
	case <-time.After(200 * time.Millisecond):
	}

	close(blocking.writeInlineWait)
	writeReleased = true
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("flush after release: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush did not complete after WriteInlineSlice was released")
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALMultiWriteTinyInlineFallsBackToSync(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	v.Conf.Chunk.TinyInlineThreshold = 4096
	blocking := &blockingMeta{
		Meta:            v.Meta,
		writeInlineHit:  make(chan struct{}),
		writeInlineWait: make(chan struct{}),
	}
	v.Meta = blocking
	if dw, ok := v.writer.(*dataWriter); ok {
		dw.m = blocking
	}
	installMetaWALForTestWithSync(t, v, blocking, metaWALSyncModeAsync)
	writeReleased := false
	t.Cleanup(func() {
		if !writeReleased {
			close(blocking.writeInlineWait)
		}
	})

	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, meta.RootInode, "multi-tiny", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	first := make([]byte, 48)
	second := make([]byte, 48)
	for i := range first {
		first[i] = byte('a' + i%26)
		second[i] = byte('A' + i%26)
	}
	if st := v.Write(ctx, entry.Inode, first, 0, fh); st != 0 {
		t.Fatalf("write first: %s", st)
	}
	if st := v.Write(ctx, entry.Inode, second, uint64(len(first)), fh); st != 0 {
		t.Fatalf("write second: %s", st)
	}

	flushDone := make(chan syscall.Errno, 1)
	go func() {
		flushDone <- v.Flush(ctx, entry.Inode, fh, 0)
	}()
	waitMetaWALStarted(t, blocking.writeInlineHit, "multi-write tiny sync inline writer")
	select {
	case st := <-flushDone:
		t.Fatalf("multi-write tiny inline flush returned before WriteInlineSlice was released: %s", st)
	case <-time.After(200 * time.Millisecond):
	}

	close(blocking.writeInlineWait)
	writeReleased = true
	select {
	case st := <-flushDone:
		if st != 0 {
			t.Fatalf("flush after release: %s", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush did not complete after WriteInlineSlice was released")
	}
	v.Release(ctx, entry.Inode, fh)
}

func TestMetaLocalWALReplaySkipsCommittedInlineWrite(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	file, st := v.Mknod(ctx, meta.RootInode, "committed", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var id uint64
	if st := v.Meta.NewSlice(meta.Background(), &id); st != 0 {
		t.Fatalf("new slice: %s", st)
	}
	payload := []byte("already committed")
	inlineID := id | meta.InlineSliceIDBit
	inlineStore, ok := v.Meta.(meta.InlineSliceStore)
	if !ok {
		t.Fatalf("test meta does not implement inline store")
	}
	if st := inlineStore.StoreInlineSlice(meta.Background(), inlineID, payload); st != 0 {
		t.Fatalf("store inline: %s", st)
	}
	mtime := time.Now()
	slice := meta.Slice{Id: inlineID, Size: uint32(len(payload)), Off: 0, Len: uint32(len(payload))}
	if st := v.Meta.Write(meta.Background(), file.Inode, 0, 0, slice, mtime); st != 0 {
		t.Fatalf("initial write: %s", st)
	}

	dir := t.TempDir()
	rec := metaWALRecord{
		Op:         "write_inline",
		Seq:        1,
		Inode:      uint64(file.Inode),
		Slice:      &slice,
		MtimeUnix:  mtime.Unix(),
		MtimeNsec:  uint32(mtime.Nanosecond()),
		RecordedAt: time.Now().UnixNano(),
	}
	line, err := json.Marshal(&rec)
	if err != nil {
		t.Fatalf("marshal wal: %s", err)
	}
	if err := os.WriteFile(filepath.Join(dir, metaWALFileName), append(line, '\n'), 0600); err != nil {
		t.Fatalf("write wal: %s", err)
	}

	counting := &countingWriteMeta{Meta: v.Meta}
	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dir
	w, err := newMetaLocalWAL(&conf, counting)
	if err != nil {
		t.Fatalf("create meta WAL: %s", err)
	}
	if w == nil {
		t.Fatal("meta WAL was not created")
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatalf("close wal: %s", err)
		}
	}()
	if got := counting.writeCalls.Load(); got != 0 {
		t.Fatalf("replay duplicated committed inline Write calls: %d", got)
	}
	var slices []meta.Slice
	if st := v.Meta.Read(meta.Background(), file.Inode, 0, &slices); st != 0 {
		t.Fatalf("read chunk list: %s", st)
	}
	var seen int
	for _, s := range slices {
		if s.Id == inlineID {
			seen++
		}
	}
	if seen != 1 {
		t.Fatalf("inline slice count after replay: want 1 got %d slices=%+v", seen, slices)
	}
}

func TestMetaLocalWALReplayMknodWithReservedInode(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	committer, ok := v.Meta.(reservedMknodMeta)
	if !ok {
		t.Fatalf("test meta does not support reserved mknod")
	}
	ctx := meta.NewContext(0, 0, []uint32{0})
	var ino meta.Ino
	if st := committer.ReserveInode(ctx, &ino); st != 0 {
		t.Fatalf("reserve inode: %s", st)
	}
	now := time.Now()
	attr := &meta.Attr{
		Typ:       meta.TypeFile,
		Mode:      0644,
		Uid:       0,
		Gid:       0,
		Parent:    meta.RootInode,
		Nlink:     1,
		Full:      true,
		Atime:     now.Unix(),
		Atimensec: uint32(now.Nanosecond()),
		Mtime:     now.Unix(),
		Mtimensec: uint32(now.Nanosecond()),
		Ctime:     now.Unix(),
		Ctimensec: uint32(now.Nanosecond()),
	}
	dir := t.TempDir()
	rec := metaWALRecord{
		Op:         "mknod",
		Seq:        1,
		Inode:      uint64(ino),
		Parent:     uint64(meta.RootInode),
		Name:       "replayed-create",
		Typ:        meta.TypeFile,
		Mode:       0644,
		Uid:        0,
		Gids:       []uint32{0},
		Attr:       attr,
		RecordedAt: now.UnixNano(),
	}
	line, err := json.Marshal(&rec)
	if err != nil {
		t.Fatalf("marshal wal: %s", err)
	}
	if err := os.WriteFile(filepath.Join(dir, metaWALFileName), append(line, '\n'), 0600); err != nil {
		t.Fatalf("write wal: %s", err)
	}

	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dir
	w, err := newMetaLocalWAL(&conf, v.Meta)
	if err != nil {
		t.Fatalf("create meta WAL: %s", err)
	}
	if w == nil {
		t.Fatal("meta WAL was not created")
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatalf("close wal: %s", err)
		}
	}()

	var got meta.Ino
	var gotAttr meta.Attr
	if st := v.Meta.Lookup(ctx, meta.RootInode, "replayed-create", &got, &gotAttr, false); st != 0 {
		t.Fatalf("lookup replayed entry: %s", st)
	}
	if got != ino {
		t.Fatalf("replayed inode = %d, want %d", got, ino)
	}
}

func TestMetaLocalWALReplayStoresInlinePayloadFromWAL(t *testing.T) {
	v, _ := createTestVFS(nil, "")
	ctx := NewLogContext(meta.NewContext(0, 0, []uint32{0}))
	file, st := v.Mknod(ctx, meta.RootInode, "replay-payload", 0644|syscall.S_IFREG, 0, 0)
	if st != 0 {
		t.Fatalf("mknod: %s", st)
	}
	var id uint64
	if st := v.Meta.NewSlice(meta.Background(), &id); st != 0 {
		t.Fatalf("new slice: %s", st)
	}
	payload := []byte("payload restored from local wal")
	inlineID := id | meta.InlineSliceIDBit
	mtime := time.Now()
	slice := meta.Slice{Id: inlineID, Size: uint32(len(payload)), Off: 0, Len: uint32(len(payload))}

	dir := t.TempDir()
	rec := metaWALRecord{
		Op:         "write_inline",
		Seq:        1,
		Inode:      uint64(file.Inode),
		Slice:      &slice,
		Payload:    payload,
		MtimeUnix:  mtime.Unix(),
		MtimeNsec:  uint32(mtime.Nanosecond()),
		RecordedAt: time.Now().UnixNano(),
	}
	line, err := json.Marshal(&rec)
	if err != nil {
		t.Fatalf("marshal wal: %s", err)
	}
	if err := os.WriteFile(filepath.Join(dir, metaWALFileName), append(line, '\n'), 0600); err != nil {
		t.Fatalf("write wal: %s", err)
	}

	conf := *v.Conf
	conf.MetaLocalWAL = true
	conf.MetaWALDir = dir
	w, err := newMetaLocalWAL(&conf, v.Meta)
	if err != nil {
		t.Fatalf("create meta WAL: %s", err)
	}
	if w == nil {
		t.Fatal("meta WAL was not created")
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatalf("close wal: %s", err)
		}
	}()

	inlineStore, ok := v.Meta.(meta.InlineSliceStore)
	if !ok {
		t.Fatalf("test meta does not implement inline store")
	}
	var stored []byte
	if st := inlineStore.ReadInlineSlice(meta.Background(), inlineID, &stored); st != 0 {
		t.Fatalf("read inline after replay: %s", st)
	}
	if string(stored) != string(payload) {
		t.Fatalf("inline payload after replay = %q, want %q", stored, payload)
	}
	var slices []meta.Slice
	if st := v.Meta.Read(meta.Background(), file.Inode, 0, &slices); st != 0 {
		t.Fatalf("read chunk list after replay: %s", st)
	}
	if len(slices) != 1 || slices[0].Id != inlineID {
		t.Fatalf("replayed slices = %+v", slices)
	}
}
