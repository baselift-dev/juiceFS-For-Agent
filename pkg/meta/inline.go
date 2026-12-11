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

import (
	"syscall"
	"time"
)

// InlineSliceIDBit marks a slice id whose payload is stored in metadata
// instead of object storage. Real slice ids are allocated far below 2^62;
// pending VFS-only slices use the top bit (1<<63), so keep this distinct.
const InlineSliceIDBit uint64 = 1 << 62

// IsInlineSliceID reports whether id points to an inline metadata payload.
func IsInlineSliceID(id uint64) bool {
	return id&InlineSliceIDBit != 0
}

// InlineSliceStore is an optional metadata-engine capability used by the
// tiny-file inline fast path. Engines that do not implement it simply make
// the VFS fall back to the object/packer path.
type InlineSliceStore interface {
	StoreInlineSlice(ctx Context, sliceId uint64, payload []byte) syscall.Errno
	ReadInlineSlice(ctx Context, sliceId uint64, out *[]byte) syscall.Errno
	DeleteInlineSlice(ctx Context, sliceId uint64) syscall.Errno
}

// InlineSliceWriter is an optional metadata-engine fast path for synchronous
// tiny-file writes. It is semantically equivalent to:
//
//	StoreInlineSlice(ctx, slice.Id, payload)
//	Write(ctx, inode, indx, off, slice, mtime)
//
// but lets engines commit the payload and chunk-list/attr update in one
// backend transaction or pipeline.
type InlineSliceWriter interface {
	WriteInlineSlice(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte) syscall.Errno
}

// InlineSliceWriteOnce is an optional replay fast path for local metadata WAL.
// It is equivalent to InlineSliceWriter, but must be idempotent for the same
// slice id so a crash after the remote commit and before the local done marker
// cannot append duplicate chunk-list entries during WAL replay.
type InlineSliceWriteOnce interface {
	WriteInlineSliceOnce(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte) syscall.Errno
}

type InlineSliceWriteEntry struct {
	Inode     Ino
	Indx      uint32
	Off       uint32
	Slice     Slice
	MtimeUnix int64
	MtimeNsec uint32
	Payload   []byte
}

// InlineSliceWriteOnceBatch batches idempotent local-WAL inline write replay.
// It may commit a prefix and return that prefix length together with an error
// for the next entry; callers must only mark the committed prefix durable.
type InlineSliceWriteOnceBatch interface {
	WriteInlineSliceOnceBatch(ctx Context, entries []InlineSliceWriteEntry) (int, syscall.Errno)
}

func dumpedSliceFromRaw(s *slice, inline []byte) *DumpedSlice {
	ds := &DumpedSlice{Id: s.id, Pos: s.pos, Size: s.size, Off: s.off, Len: s.len}
	if IsInlineSliceID(s.id) && len(inline) > 0 {
		ds.Inline = inline
	}
	return ds
}
