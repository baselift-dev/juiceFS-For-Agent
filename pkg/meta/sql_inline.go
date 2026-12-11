//go:build !nosqlite || !nomysql || !nopg
// +build !nosqlite !nomysql !nopg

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

	"xorm.io/xorm"
)

func (m *dbMeta) StoreInlineSlice(ctx Context, sliceId uint64, payload []byte) syscall.Errno {
	if !IsInlineSliceID(sliceId) || len(payload) == 0 {
		return syscall.EINVAL
	}
	cp := append([]byte(nil), payload...)
	return errno(m.txn(func(s *xorm.Session) error {
		row := &inlineSlice{Id: sliceId, Payload: cp}
		n, err := s.ID(sliceId).Cols("payload").Update(row)
		if err != nil {
			return err
		}
		if n > 0 {
			return nil
		}
		return mustInsert(s, row)
	}))
}

func (m *dbMeta) ReadInlineSlice(ctx Context, sliceId uint64, out *[]byte) syscall.Errno {
	if !IsInlineSliceID(sliceId) {
		return syscall.EINVAL
	}
	row := &inlineSlice{Id: sliceId}
	var ok bool
	err := m.simpleTxn(ctx, func(s *xorm.Session) error {
		var err error
		ok, err = s.Get(row)
		return err
	})
	if err != nil {
		return errno(err)
	}
	if !ok {
		return syscall.ENOENT
	}
	*out = append((*out)[:0], row.Payload...)
	return 0
}

func (m *dbMeta) DeleteInlineSlice(ctx Context, sliceId uint64) syscall.Errno {
	if !IsInlineSliceID(sliceId) {
		return syscall.EINVAL
	}
	return errno(m.txn(func(s *xorm.Session) error {
		_, err := s.Delete(&inlineSlice{Id: sliceId})
		return err
	}))
}

var _ InlineSliceStore = (*dbMeta)(nil)
