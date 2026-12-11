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

import (
	"fmt"
	"strconv"
	"strings"
	"syscall"
	"time"

	aclAPI "github.com/juicedata/juicefs/pkg/acl"
	"github.com/redis/go-redis/v9"
)

func (m *redisMeta) inlineSlicesKey() string {
	return m.prefix + "inl"
}

func inlineSliceField(sliceId uint64) string {
	return strconv.FormatUint(sliceId, 10)
}

func (m *redisMeta) StoreInlineSlice(ctx Context, sliceId uint64, payload []byte) syscall.Errno {
	if !IsInlineSliceID(sliceId) || len(payload) == 0 {
		return syscall.EINVAL
	}
	if err := m.rdb.HSet(ctx, m.inlineSlicesKey(), inlineSliceField(sliceId), payload).Err(); err != nil {
		return errno(err)
	}
	return 0
}

func (m *redisMeta) ReadInlineSlice(ctx Context, sliceId uint64, out *[]byte) syscall.Errno {
	if !IsInlineSliceID(sliceId) {
		return syscall.EINVAL
	}
	payload, err := m.rdb.HGet(ctx, m.inlineSlicesKey(), inlineSliceField(sliceId)).Bytes()
	if err == redis.Nil {
		return syscall.ENOENT
	}
	if err != nil {
		return errno(err)
	}
	*out = payload
	return 0
}

func (m *redisMeta) DeleteInlineSlice(ctx Context, sliceId uint64) syscall.Errno {
	if !IsInlineSliceID(sliceId) {
		return syscall.EINVAL
	}
	if err := m.rdb.HDel(ctx, m.inlineSlicesKey(), inlineSliceField(sliceId)).Err(); err != nil {
		return errno(err)
	}
	return 0
}

func (m *redisMeta) WriteInlineSlice(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte) syscall.Errno {
	if !IsInlineSliceID(slice.Id) || slice.Len == 0 || len(payload) < int(slice.Len) {
		return syscall.EINVAL
	}
	defer m.timeit("WriteInlineSlice", time.Now())
	f := m.of.find(inode)
	if f != nil {
		f.Lock()
		defer f.Unlock()
	}
	defer func() { m.of.InvalidateChunk(inode, indx) }()
	var numSlices int
	var delta dirStat
	var attr Attr
	st, done := m.doWriteInlineSliceFast(ctx, inode, indx, off, slice, mtime, payload[:slice.Len], &numSlices, &delta, &attr)
	if !done {
		st = m.doWriteInlineSlice(ctx, inode, indx, off, slice, mtime, payload[:slice.Len], &numSlices, &delta, &attr)
	}
	if st == 0 {
		m.updateParentStat(ctx, inode, attr.Parent, delta.length, delta.space)
		m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, delta.space, 0)
		if numSlices%100 == 99 || numSlices > 350 {
			if numSlices < maxSlices {
				go m.compactChunk(inode, indx, false, false, int(attr.Tier))
			} else {
				m.compactChunk(inode, indx, true, false, int(attr.Tier))
			}
		}
	}
	return st
}

func (m *redisMeta) WriteInlineSliceOnce(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte) syscall.Errno {
	if !IsInlineSliceID(slice.Id) || slice.Len == 0 || len(payload) < int(slice.Len) {
		return syscall.EINVAL
	}
	defer m.timeit("WriteInlineSliceOnce", time.Now())
	f := m.of.find(inode)
	if f != nil {
		f.Lock()
		defer f.Unlock()
	}
	defer func() { m.of.InvalidateChunk(inode, indx) }()
	var numSlices int
	var delta dirStat
	var attr Attr
	st, duplicate, done := m.doWriteInlineSliceOnceFast(ctx, inode, indx, off, slice, mtime, payload[:slice.Len], &numSlices, &delta, &attr)
	if !done {
		return syscall.ENOTSUP
	}
	if st == 0 && !duplicate {
		m.updateParentStat(ctx, inode, attr.Parent, delta.length, delta.space)
		m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, delta.space, 0)
		if numSlices%100 == 99 || numSlices > 350 {
			if numSlices < maxSlices {
				go m.compactChunk(inode, indx, false, false, int(attr.Tier))
			} else {
				m.compactChunk(inode, indx, true, false, int(attr.Tier))
			}
		}
	}
	return st
}

func (m *redisMeta) WriteInlineSliceOnceBatch(ctx Context, entries []InlineSliceWriteEntry) (int, syscall.Errno) {
	if len(entries) == 0 {
		return 0, 0
	}
	start := time.Now()
	format := m.getFormat()
	if m.shaInlineOnce == "" || format.ChangeLog || format.UserGroupQuota || format.Capacity > 0 || format.Inodes > 0 {
		m.recordFastPath("write_inline_once_batch", "miss", start)
		return 0, syscall.ENOTSUP
	}
	limit := len(entries)
	for i := range entries {
		if !inlineWriteOnceBatchSupported(entries[i]) {
			limit = i
			break
		}
	}
	if limit == 0 {
		m.recordFastPath("write_inline_once_batch", "miss", start)
		return 0, syscall.ENOTSUP
	}

	cmds, err := m.writeInlineOnceBatchPipeline(ctx, entries[:limit])
	if err != nil && strings.Contains(err.Error(), "NOSCRIPT") {
		if sha, e2 := m.rdb.ScriptLoad(ctx, scriptWriteInlineOnceFast).Result(); e2 == nil {
			m.shaInlineOnce = sha
			cmds, err = m.writeInlineOnceBatchPipeline(ctx, entries[:limit])
		}
	}

	committed := 0
	for i, cmd := range cmds {
		if cmd == nil {
			m.recordFastPath("write_inline_once_batch", "error", start)
			return committed, errno(err)
		}
		if e := cmd.Err(); e != nil {
			m.recordFastPath("write_inline_once_batch", "error", start)
			return committed, errno(e)
		}
		var numSlices int
		var delta dirStat
		var attr Attr
		st, duplicate, done := m.parseWriteInlineOnceFastResult(cmd.Val(), entries[i].Inode, &numSlices, &delta, &attr)
		if !done {
			m.recordFastPath("write_inline_once_batch", "miss", start)
			return committed, syscall.ENOTSUP
		}
		if st != 0 {
			m.recordFastPath("write_inline_once_batch", fastPathResult(st), start)
			return committed, st
		}
		if !duplicate {
			m.updateParentStat(ctx, entries[i].Inode, attr.Parent, delta.length, delta.space)
			m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, delta.space, 0)
			if numSlices%100 == 99 || numSlices > 350 {
				if numSlices < maxSlices {
					go m.compactChunk(entries[i].Inode, entries[i].Indx, false, false, int(attr.Tier))
				} else {
					m.compactChunk(entries[i].Inode, entries[i].Indx, true, false, int(attr.Tier))
				}
			}
		}
		m.of.InvalidateChunk(entries[i].Inode, entries[i].Indx)
		committed++
	}
	if err != nil {
		m.recordFastPath("write_inline_once_batch", "error", start)
		return committed, errno(err)
	}
	if limit < len(entries) {
		m.recordFastPath("write_inline_once_batch", "miss", start)
		return committed, syscall.ENOTSUP
	}
	m.recordFastPath("write_inline_once_batch", "hit", start)
	return committed, 0
}

func inlineWriteOnceBatchSupported(entry InlineSliceWriteEntry) bool {
	return entry.Inode != 0 &&
		entry.Slice.Len != 0 &&
		IsInlineSliceID(entry.Slice.Id) &&
		len(entry.Payload) >= int(entry.Slice.Len)
}

func (m *redisMeta) writeInlineOnceBatchPipeline(ctx Context, entries []InlineSliceWriteEntry) ([]*redis.Cmd, error) {
	cmds := make([]*redis.Cmd, len(entries))
	now := time.Now()
	_, err := m.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i := range entries {
			entry := entries[i]
			mtime := time.Unix(entry.MtimeUnix, int64(entry.MtimeNsec))
			if entry.MtimeUnix == 0 && entry.MtimeNsec == 0 {
				mtime = now
			}
			keys := []string{
				m.inodeKey(entry.Inode),
				m.chunkKey(entry.Inode, entry.Indx),
				m.inlineSlicesKey(),
				m.usedSpaceKey(),
			}
			args := []interface{}{
				inlineSliceField(entry.Slice.Id),
				entry.Payload[:entry.Slice.Len],
				marshalSlice(entry.Off, entry.Slice.Id, entry.Slice.Size, entry.Slice.Off, entry.Slice.Len),
				uint64(entry.Indx)*ChunkSize + uint64(entry.Off) + uint64(entry.Slice.Len),
				mtime.Unix(),
				uint32(mtime.Nanosecond()),
				now.Unix(),
				uint32(now.Nanosecond()),
			}
			cmds[i] = pipe.EvalSha(ctx, m.shaInlineOnce, keys, args...)
		}
		return nil
	})
	return cmds, err
}

func (m *redisMeta) doWriteInlineSliceFast(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte, numSlices *int, delta *dirStat, attr *Attr) (syscall.Errno, bool) {
	format := m.getFormat()
	if m.shaInline == "" || format.ChangeLog || format.UserGroupQuota || format.Capacity > 0 || format.Inodes > 0 {
		return 0, false
	}
	now := time.Now()
	keys := []string{
		m.inodeKey(inode),
		m.chunkKey(inode, indx),
		m.inlineSlicesKey(),
		m.usedSpaceKey(),
	}
	args := []interface{}{
		inlineSliceField(slice.Id),
		payload,
		marshalSlice(off, slice.Id, slice.Size, slice.Off, slice.Len),
		uint64(indx)*ChunkSize + uint64(off) + uint64(slice.Len),
		mtime.Unix(),
		uint32(mtime.Nanosecond()),
		now.Unix(),
		uint32(now.Nanosecond()),
	}
	res, err := m.rdb.EvalSha(ctx, m.shaInline, keys, args...).Result()
	if err != nil && strings.Contains(err.Error(), "NOSCRIPT") {
		if sha, e2 := m.rdb.ScriptLoad(ctx, scriptWriteInlineFast).Result(); e2 == nil {
			m.shaInline = sha
			res, err = m.rdb.EvalSha(ctx, m.shaInline, keys, args...).Result()
		}
	}
	if err != nil {
		logger.Debugf("write inline fast path errored, falling back: %v", err)
		return 0, false
	}
	vals, ok := res.([]interface{})
	if !ok || len(vals) == 0 {
		logger.Warnf("write inline fast path: unexpected script result %#v, falling back", res)
		return 0, false
	}
	status, _ := vals[0].(string)
	switch {
	case status == "OK":
		if len(vals) < 5 {
			logger.Warnf("write inline fast path: short OK result %#v, falling back", vals)
			return 0, false
		}
		raw, ok := vals[1].(string)
		if !ok {
			logger.Warnf("write inline fast path: non-string attr result %#v, falling back", vals[1])
			return 0, false
		}
		m.parseAttr([]byte(raw), attr)
		dlen, err1 := strconv.ParseInt(fmt.Sprint(vals[2]), 10, 64)
		dspace, err2 := strconv.ParseInt(fmt.Sprint(vals[3]), 10, 64)
		ns, err3 := strconv.Atoi(fmt.Sprint(vals[4]))
		if err1 != nil || err2 != nil || err3 != nil {
			logger.Warnf("write inline fast path: invalid delta result %#v, falling back", vals)
			return 0, false
		}
		*delta = dirStat{length: dlen, space: dspace}
		*numSlices = ns
		return 0, true
	case status == "ENOENT":
		return syscall.ENOENT, true
	case status == "EPERM":
		return syscall.EPERM, true
	case strings.HasPrefix(status, "SLOWPATH"):
		logger.Debugf("write inline fast path: inode=%d -> %s", inode, status)
		return 0, false
	default:
		logger.Warnf("write inline fast path: unexpected status %q, falling back", status)
		return 0, false
	}
}

func (m *redisMeta) doWriteInlineSliceOnceFast(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte, numSlices *int, delta *dirStat, attr *Attr) (syscall.Errno, bool, bool) {
	format := m.getFormat()
	if m.shaInlineOnce == "" || format.ChangeLog || format.UserGroupQuota || format.Capacity > 0 || format.Inodes > 0 {
		return 0, false, false
	}
	now := time.Now()
	keys := []string{
		m.inodeKey(inode),
		m.chunkKey(inode, indx),
		m.inlineSlicesKey(),
		m.usedSpaceKey(),
	}
	args := []interface{}{
		inlineSliceField(slice.Id),
		payload,
		marshalSlice(off, slice.Id, slice.Size, slice.Off, slice.Len),
		uint64(indx)*ChunkSize + uint64(off) + uint64(slice.Len),
		mtime.Unix(),
		uint32(mtime.Nanosecond()),
		now.Unix(),
		uint32(now.Nanosecond()),
	}
	res, err := m.rdb.EvalSha(ctx, m.shaInlineOnce, keys, args...).Result()
	if err != nil && strings.Contains(err.Error(), "NOSCRIPT") {
		if sha, e2 := m.rdb.ScriptLoad(ctx, scriptWriteInlineOnceFast).Result(); e2 == nil {
			m.shaInlineOnce = sha
			res, err = m.rdb.EvalSha(ctx, m.shaInlineOnce, keys, args...).Result()
		}
	}
	if err != nil {
		logger.Debugf("write inline once fast path errored, falling back: %v", err)
		return 0, false, false
	}
	return m.parseWriteInlineOnceFastResult(res, inode, numSlices, delta, attr)
}

func (m *redisMeta) parseWriteInlineOnceFastResult(res interface{}, inode Ino, numSlices *int, delta *dirStat, attr *Attr) (syscall.Errno, bool, bool) {
	vals, ok := res.([]interface{})
	if !ok || len(vals) == 0 {
		logger.Warnf("write inline once fast path: unexpected script result %#v, falling back", res)
		return 0, false, false
	}
	status, _ := vals[0].(string)
	switch {
	case status == "OK":
		if len(vals) < 5 {
			logger.Warnf("write inline once fast path: short OK result %#v, falling back", vals)
			return 0, false, false
		}
		raw, ok := vals[1].(string)
		if !ok {
			logger.Warnf("write inline once fast path: non-string attr result %#v", vals[1])
			return 0, false, false
		}
		m.parseAttr([]byte(raw), attr)
		dlen, err1 := strconv.ParseInt(fmt.Sprint(vals[2]), 10, 64)
		dspace, err2 := strconv.ParseInt(fmt.Sprint(vals[3]), 10, 64)
		ns, err3 := strconv.Atoi(fmt.Sprint(vals[4]))
		if err1 != nil || err2 != nil || err3 != nil {
			logger.Warnf("write inline once fast path: invalid delta result %#v, falling back", vals)
			return 0, false, false
		}
		*delta = dirStat{length: dlen, space: dspace}
		*numSlices = ns
		duplicate := len(vals) > 5 && redisResultString(vals[5]) == "DUP"
		return 0, duplicate, true
	case status == "ENOENT":
		return syscall.ENOENT, false, true
	case status == "EPERM":
		return syscall.EPERM, false, true
	case strings.HasPrefix(status, "SLOWPATH"):
		logger.Debugf("write inline once fast path: inode=%d -> %s", inode, status)
		return 0, false, false
	default:
		logger.Warnf("write inline once fast path: unexpected status %q, falling back", status)
		return 0, false, false
	}
}

func (m *redisMeta) doWriteInlineSlice(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, mtime time.Time, payload []byte, numSlices *int, delta *dirStat, attr *Attr) syscall.Errno {
	return errno(m.txn(ctx, func(tx *redis.Tx) error {
		*delta = dirStat{}
		*attr = Attr{}
		a, err := tx.Get(ctx, m.inodeKey(inode)).Bytes()
		if err != nil {
			return err
		}
		m.parseAttr(a, attr)
		if attr.Typ != TypeFile {
			return syscall.EPERM
		}
		newleng := uint64(indx)*ChunkSize + uint64(off) + uint64(slice.Len)
		if newleng > attr.Length {
			delta.length = int64(newleng - attr.Length)
			delta.space = align4K(newleng) - align4K(attr.Length)
			attr.Length = newleng
		}
		if err := m.checkQuota(ctx, delta.space, 0, attr.Uid, attr.Gid, m.getParents(ctx, tx, inode, attr.Parent)...); err != 0 {
			return err
		}
		now := time.Now()
		attr.Mtime = mtime.Unix()
		attr.Mtimensec = uint32(mtime.Nanosecond())
		attr.Ctime = now.Unix()
		attr.Ctimensec = uint32(now.Nanosecond())

		var rpush *redis.IntCmd
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.HSet(ctx, m.inlineSlicesKey(), inlineSliceField(slice.Id), payload)
			rpush = pipe.RPush(ctx, m.chunkKey(inode, indx), marshalSlice(off, slice.Id, slice.Size, slice.Off, slice.Len))
			pipe.Set(ctx, m.inodeKey(inode), m.marshal(attr), 0)
			if delta.space > 0 {
				pipe.IncrBy(ctx, m.usedSpaceKey(), delta.space)
			}
			m.genLog(ctx, pipe, now, "WRITEINLINE(%d,%d,%d,%d,%d,%d,%d):%d", inode, indx, off, slice.Id, slice.Len, attr.Mtime, attr.Mtimensec, *numSlices)
			return nil
		})
		if err == nil {
			*numSlices = int(rpush.Val())
		}
		return err
	}, m.inodeKey(inode)))
}

func (m *redisMeta) TinyFileBatch(ctx Context, entries []TinyFileBatchEntry) (int, syscall.Errno) {
	if len(entries) == 0 {
		return 0, 0
	}
	start := time.Now()
	format := m.getFormat()
	if m.shaTinyFile == "" || format.ChangeLog || format.UserGroupQuota || format.Capacity > 0 || format.Inodes > 0 {
		m.recordFastPath("tiny_file_batch", "miss", start)
		return 0, syscall.ENOTSUP
	}

	total := len(entries)
	limit := total
	for i := range entries {
		if !m.tinyFileBatchSupported(entries[i]) {
			limit = i
			break
		}
	}
	if limit == 0 {
		m.recordFastPath("tiny_file_batch", "miss", start)
		return 0, syscall.ENOTSUP
	}

	cmds, err := m.tinyFileBatchPipeline(ctx, entries[:limit])
	if err != nil && strings.Contains(err.Error(), "NOSCRIPT") {
		if sha, e2 := m.rdb.ScriptLoad(ctx, scriptTinyFileFast).Result(); e2 == nil {
			m.shaTinyFile = sha
			cmds, err = m.tinyFileBatchPipeline(ctx, entries[:limit])
		}
	}

	committed := 0
	for i, cmd := range cmds {
		if cmd == nil {
			m.recordFastPath("tiny_file_batch", "error", start)
			return committed, errno(err)
		}
		if e := cmd.Err(); e != nil {
			m.recordFastPath("tiny_file_batch", "error", start)
			return committed, errno(e)
		}
		s := redisResultString(cmd.Val())
		if s != "OK" {
			logger.Debugf("tiny file batch fast path: parent=%d name=%q inode=%d -> %s", entries[i].Mknod.Parent, entries[i].Mknod.Name, entries[i].Mknod.Inode, s)
		}
		switch {
		case s == "OK":
			m.afterTinyFileBatchCommit(ctx, entries[i])
			committed++
		case s == "EEXIST":
			m.recordFastPath("tiny_file_batch", fastPathResult(syscall.EEXIST), start)
			return committed, syscall.EEXIST
		case s == "ENOENT":
			m.recordFastPath("tiny_file_batch", fastPathResult(syscall.ENOENT), start)
			return committed, syscall.ENOENT
		case s == "ENOTDIR":
			m.recordFastPath("tiny_file_batch", fastPathResult(syscall.ENOTDIR), start)
			return committed, syscall.ENOTDIR
		case strings.HasPrefix(s, "SLOWPATH"):
			m.recordFastPath("tiny_file_batch", "miss", start)
			return committed, syscall.ENOTSUP
		default:
			logger.Warnf("tiny file batch fast path: unexpected script result %q, falling back", s)
			m.recordFastPath("tiny_file_batch", "miss", start)
			return committed, syscall.ENOTSUP
		}
	}
	if err != nil {
		m.recordFastPath("tiny_file_batch", "error", start)
		return committed, errno(err)
	}
	if limit < total {
		m.recordFastPath("tiny_file_batch", "miss", start)
		return committed, syscall.ENOTSUP
	}
	m.recordFastPath("tiny_file_batch", "hit", start)
	return committed, 0
}

func (m *redisMeta) tinyFileBatchPipeline(ctx Context, entries []TinyFileBatchEntry) ([]*redis.Cmd, error) {
	cmds := make([]*redis.Cmd, len(entries))
	nowNsec := time.Now().UnixNano()
	skipNsec := m.conf.SkipDirMtime.Nanoseconds()
	_, err := m.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i := range entries {
			entry := entries[i]
			mknod := entry.Mknod
			keys := []string{
				m.inodeKey(mknod.Parent),
				m.entryKey(mknod.Parent),
				m.inodeKey(mknod.Inode),
				m.chunkKey(mknod.Inode, entry.Indx),
				m.inlineSlicesKey(),
				m.usedSpaceKey(),
				m.totalInodesKey(),
			}
			args := []interface{}{
				mknod.Name,
				m.packEntry(mknod.Typ, mknod.Inode),
				string(m.marshal(&entry.FinalAttr)),
				inlineSliceField(entry.Slice.Id),
				entry.Payload[:entry.Slice.Len],
				marshalSlice(entry.Off, entry.Slice.Id, entry.Slice.Size, entry.Slice.Off, entry.Slice.Len),
				nowNsec,
				skipNsec,
				align4K(entry.FinalAttr.Length),
			}
			cmds[i] = pipe.EvalSha(ctx, m.shaTinyFile, keys, args...)
		}
		return nil
	})
	return cmds, err
}

func (m *redisMeta) tinyFileBatchSupported(entry TinyFileBatchEntry) bool {
	if !m.mknodReservedBatchSupported(entry.Mknod) {
		return false
	}
	if !IsInlineSliceID(entry.Slice.Id) || entry.Slice.Len == 0 || len(entry.Payload) < int(entry.Slice.Len) {
		return false
	}
	if entry.FinalAttr.Typ != TypeFile || entry.FinalAttr.Parent != entry.Mknod.Parent || entry.FinalAttr.Nlink != 1 {
		return false
	}
	if entry.FinalAttr.AccessACL != aclAPI.None || entry.FinalAttr.DefaultACL != aclAPI.None {
		return false
	}
	if entry.HasSetAttr {
		const supported = SetAttrMode | SetAttrUID | SetAttrGID | SetAttrAtime | SetAttrMtime | SetAttrCtime
		if entry.Set == 0 || entry.Set&^supported != 0 {
			return false
		}
	}
	return true
}

func (m *redisMeta) afterTinyFileBatchCommit(ctx Context, entry TinyFileBatchEntry) {
	m.of.InvalidateChunk(entry.Mknod.Inode, entry.Indx)
	space := align4K(entry.FinalAttr.Length)
	m.updateStats(space, 1)
	m.updateDirStat(ctx, entry.Mknod.Parent, int64(entry.FinalAttr.Length), space, 1)
	m.updateDirQuota(ctx, entry.Mknod.Parent, space, 1)
	m.updateUserGroupStat(ctx, entry.FinalAttr.Uid, entry.FinalAttr.Gid, space, 1)
}

var _ InlineSliceStore = (*redisMeta)(nil)
var _ InlineSliceWriter = (*redisMeta)(nil)
var _ InlineSliceWriteOnce = (*redisMeta)(nil)
var _ InlineSliceWriteOnceBatch = (*redisMeta)(nil)
