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
	"context"
	"io"

	"github.com/juicedata/juicefs/pkg/object"
)

type Reader interface {
	ReadAt(ctx context.Context, p *Page, off int) (int, error)
}

type Writer interface {
	io.WriterAt
	ID() uint64
	SetID(id uint64)
	SetWriteback(enabled bool)
	FlushTo(offset int) error
	Finish(length int) error
	Abort()
}

// InlinePayloader is optionally implemented by write-side slices that can
// hand their not-yet-uploaded payload to the VFS tiny-file inline path.
type InlinePayloader interface {
	InlinePayload(length int) ([]byte, error)
}

// OwnerSetter is optionally implemented by Writers that participate in
// the Phase-C "pack-defer-meta-write" path. Implementations record the
// (inode, chunkIndex, chunkOffset, mtime) triple and pass it to the
// packer's AddSliceWithOwner at upload time, so the packer's flush can
// commit metadata for the whole pack in one pipelined roundtrip.
//
// Callers on the vfs side (see pkg/vfs/writer.go: sliceWriter.flushData)
// should type-assert to this and call SetOwner immediately after
// constructing the Writer. It's harmless to skip the assertion; the
// Writer falls back to the legacy per-slice m.Write path.
type OwnerSetter interface {
	SetOwner(inode uint64, indx uint32, chunkOff uint32, mtimeUnix int64, mtimeNsec uint32)
	// HasOwner reports whether SetOwner has been called with non-zero
	// inode. Used by the writer upload path to decide whether to hand
	// owner metadata to the packer.
	HasOwner() bool
	// MetaWriteDelegated reports whether the packer has accepted this
	// slice with owner metadata and will commit its chunk-list entry via
	// WriteBatch. The vfs commit path may skip m.Write only when this is
	// true, not merely because SetOwner was called.
	MetaWriteDelegated() bool
}

// PendingSliceReader is optionally implemented by ChunkStore. When
// present, callers on the read side (pkg/vfs/reader.go: sliceReader.run)
// can ask "are there any pack-buffered payloads for this (inode, indx)
// whose chunk-list metadata hasn't landed in Redis yet?" and satisfy
// the read from memory instead of zero-filling.
//
// This unblocks --pack-defer-meta-write in the presence of sequential
// close-then-read workloads (npm install, tar extract, cat > file).
// See RFC-3 §8.3 for why deferred metadata plus zero-fill was the
// blocker before this interface existed.
//
// The returned entries are read-only snapshots; the payload byte slice
// is safe to memcpy but must not be retained after the read is done.
type PendingSliceReader interface {
	LookupPendingSlicesFor(inode uint64, indx uint32) []PendingSliceView
}

// PendingSliceView is the shape a reader sees for a pack-buffered slice.
// Kept minimal on purpose — just enough for vfs to fake a meta.Slice
// entry pointing at an in-memory buffer.
type PendingSliceView struct {
	SliceId uint64
	Off     uint32 // offset inside the chunk
	Size    uint32 // slice payload length
	Payload []byte // immutable; caller must not mutate
}

type ChunkStore interface {
	NewReader(id uint64, length int) Reader
	NewWriter(id uint64, tierID uint8) Writer
	Remove(id uint64, length int) error
	FillCache(id uint64, length uint32) error
	EvictCache(id uint64, length uint32) error
	CheckCache(id uint64, length uint32, handler func(exists bool, loc string, size int)) error
	UsedMemory() int64
	UpdateLimit(upload, download int64)
	BlobStorage() object.ObjectStorage
}
