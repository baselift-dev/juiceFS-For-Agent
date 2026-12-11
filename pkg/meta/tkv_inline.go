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

import "syscall"

func (m *kvMeta) inlineSliceKey(sliceId uint64) []byte {
	return m.fmtKey("I", sliceId)
}

func (m *kvMeta) StoreInlineSlice(ctx Context, sliceId uint64, payload []byte) syscall.Errno {
	if !IsInlineSliceID(sliceId) || len(payload) == 0 {
		return syscall.EINVAL
	}
	return errno(m.setValue(m.inlineSliceKey(sliceId), append([]byte(nil), payload...)))
}

func (m *kvMeta) ReadInlineSlice(ctx Context, sliceId uint64, out *[]byte) syscall.Errno {
	if !IsInlineSliceID(sliceId) {
		return syscall.EINVAL
	}
	payload, err := m.get(m.inlineSliceKey(sliceId))
	if err != nil {
		return errno(err)
	}
	if payload == nil {
		return syscall.ENOENT
	}
	*out = append((*out)[:0], payload...)
	return 0
}

func (m *kvMeta) DeleteInlineSlice(ctx Context, sliceId uint64) syscall.Errno {
	if !IsInlineSliceID(sliceId) {
		return syscall.EINVAL
	}
	return errno(m.deleteKeys(m.inlineSliceKey(sliceId)))
}

var _ InlineSliceStore = (*kvMeta)(nil)
