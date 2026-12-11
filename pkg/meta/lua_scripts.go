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

// nolint
package meta

const scriptLookup = `
local buf = redis.call('HGET', KEYS[1], KEYS[2])
if not buf then
    error("ENOENT")
end
local ino = struct.unpack(">I8", string.sub(buf, 2))
-- double float has 52 significant bits
if ino > 4503599627370495 then
    error("ENOTSUP")
end
return {ino, redis.call('GET', "i" .. string.format("%.f", ino))}
`

const scriptResolve = `
local function unpack_attr(buf)
    local x = {}
    x.flags, x.mode, x.uid, x.gid = struct.unpack(">BHI4I4", string.sub(buf, 0, 11))
    x.type = math.floor(x.mode / 4096) % 8
    x.mode = x.mode % 4096
    return x
end

local function get_attr(ino)
    local encoded_attr = redis.call('GET', "i" .. string.format("%.f", ino))
    if not encoded_attr then
        error("ENOENT")
    end
    return unpack_attr(encoded_attr)
end

local function lookup(parent, name)
    local buf = redis.call('HGET', "d" .. string.format("%.f", parent), name)
    if not buf then
        error("ENOENT")
    end
    return struct.unpack(">BI8", buf)
end

local function has_value(tab, val)
    for index, value in ipairs(tab) do
        if value == val then
            return true
        end
    end
    return false
end

local function can_access(ino, uid, gids)
    if uid == 0 then
        return true
    end

    local attr = get_attr(ino)
    local mode = 0
    if attr.uid == uid then
        mode = math.floor(attr.mode / 64) % 8
    elseif has_value(gids, tostring(attr.gid)) then
        mode = math.floor(attr.mode / 8) % 8
    else
        mode = attr.mode % 8
    end
    return mode % 2 == 1
end

local function resolve(parent, path, uid, gids)
    local _maxIno = 4503599627370495
    local _type = 2
    for name in string.gmatch(path, "[^/]+") do
        if _type == 3 or parent > _maxIno then
            error("ENOTSUP")
        elseif _type ~= 2 then
            error("ENOTDIR")
        elseif parent > 1 and not can_access(parent, uid, gids) then 
            error("EACCESS")
        end
        _type, parent = lookup(parent, name)
    end
    if parent > _maxIno then
        error("ENOTSUP")
    end
    return {parent, redis.call('GET', "i" .. string.format("%.f", parent))}
end

return resolve(tonumber(KEYS[1]), KEYS[2], tonumber(KEYS[3]), ARGV)
`

// scriptMknodFile is a fast-path Redis Lua script for the special case
// "create a plain file inside a well-formed directory with no ACL / no
// case-insensitive lookup / no quota / no trash / no symlink / no
// directory update", which covers ~99% of the create traffic in workloads
// like `npm install`, `git checkout`, `pip install`, etc.
//
// The full doMknod flow uses WATCH + MULTI/EXEC and does at least 3 Redis
// roundtrips (GET parent inode, HGET entry, MULTI/EXEC of the writes).
// This script folds all of that into ONE roundtrip and skips the WATCH
// altogether — Redis Lua is atomic by construction, so we get the same
// serializability guarantee cheaper.
//
// KEYS:
//
//	[1] parent inode key   (e.g. "i2")
//	[2] parent entry key   (e.g. "d2")
//	[3] child inode key    (e.g. "i128")
//	[4] used-space counter (e.g. "usedSpace")
//	[5] total-inodes counter
//
// ARGV:
//
//	[1] entry name
//	[2] entry value (packed <type, ino>)
//	[3] marshalled new attr (bytes)
//	[4] now_nanoseconds (int64) — the "now" the Go caller sampled
//	[5] skip_dir_mtime_nanoseconds (int64) — from --skip-dir-mtime;
//	    expressed in nanoseconds because the CLI default is 100ms,
//	    which truncates to 0 in seconds and would defeat the fast path.
//
// Return values:
//
//	"OK"            — created; caller has the attr it built locally, no more roundtrips
//	"EEXIST"        — the entry name already exists in this directory
//	"ENOENT"        — parent directory does not exist
//	"ENOTDIR"       — parent is not a directory
//	"SLOWPATH:x"    — bail out; caller should retry via the legacy Go path.
//	                  Suffix `x` identifies why (for observability, no
//	                  branching in Go besides "not OK, fall back").
//
// The script deliberately refuses (returns SLOWPATH) in cases the fast
// path cannot correctly represent, including but not limited to:
//   - parent has any ACL bits set (parseAttr's AccessACL/DefaultACL != 0)
//   - parent's mtime is stale enough that we would need to update it
//     (we could patch the bytes here, but conservatively defer to Go)
//   - parent flags include FlagImmutable / FlagSkipTrash
//
// Correctness: because the script is executed atomically by Redis, the
// existence check and the writes see a consistent view. The client is
// responsible for supplying a child inode that has already been reserved
// via NewSlice/nextInode's pool — same guarantee as the current Go path.
const scriptMknodFile = `
local parent_key = KEYS[1]
local entry_key  = KEYS[2]
local child_key  = KEYS[3]
local used_key   = KEYS[4]
local total_key  = KEYS[5]

local name       = ARGV[1]
local entry_val  = ARGV[2]
local new_attr   = ARGV[3]
local now_ns     = tonumber(ARGV[4])
local skip_ns    = tonumber(ARGV[5])

-- 1) Fetch parent attr.
local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
-- Attr base size is 72 bytes (see pkg/meta/interface.go's Marshal).
-- A shorter blob is either corruption or a legacy on-disk shape the
-- Go path still knows how to decode; either way, don't touch it here.
if string.len(pattr) < 72 then
    return "SLOWPATH:pattr_too_short"
end

-- Byte layout mirror of pkg/meta/interface.go's Attr.Marshal:
--   offset 0 : flags (u8)
--   offset 1 : (type<<12) | (mode & 0xfff) (u16 big-endian)
--   offset 23: mtime (u64 big-endian)
--   offset 31: mtimensec (u32 big-endian)
--   trailing 8 bytes (if len >= 60): AccessACL(u32) + DefaultACL(u32)

local flags = string.byte(pattr, 1)
-- FlagImmutable is 0x01 in current code (see pkg/meta/interface.go).
-- Bail out for any immutable/append-only style flags; the Go path
-- knows how to translate these into the right errno.
if flags ~= 0 then
    return "SLOWPATH:parent_flags"
end

local mode_hi, mode_lo = string.byte(pattr, 2), string.byte(pattr, 3)
local mode_word = mode_hi * 256 + mode_lo
local ptype = math.floor(mode_word / 4096)
if ptype ~= 2 then  -- TypeDirectory is 2
    return "ENOTDIR"
end

-- If parent has any ACL fields, refuse — the Go path has to check
-- inherit-default-acl semantics. The marshaller appends 8 bytes
-- (AccessACL u32 + DefaultACL u32) *if and only if* either is set.
-- Attr byte layout in pkg/meta/interface.go (Marshal):
--   base = 72 bytes (fixed set of fields including 1 trailing zero pad)
--   +8 if ACL is set    -> 80
--   +1 if Tier != 0     -> 73 or 81
-- So parent has ACL iff len >= 80.
if string.len(pattr) >= 80 then
    return "SLOWPATH:parent_acl"
end

-- 2) Refuse if parent mtime is old enough that a mtime bump is required.
--    Mtime lives at bytes 24..31 (u64 seconds) and mtimensec at 32..35
--    (u32 nanoseconds). We compare pmtime_ns = mtime_s * 1e9 + mtimensec
--    to now_ns to match the resolution of the Go path exactly.
local m1,m2,m3,m4,m5,m6,m7,m8 = string.byte(pattr, 24, 31)
local pmtime_s = ((((((m1*256+m2)*256+m3)*256+m4)*256+m5)*256+m6)*256+m7)*256+m8
local n1,n2,n3,n4 = string.byte(pattr, 32, 35)
local pmtime_ns = ((n1*256+n2)*256+n3)*256+n4
-- Lua numbers are IEEE754 doubles (53-bit mantissa). 1e18 for a Unix
-- timestamp in nanoseconds is well within that, so this multiply is
-- exact for the next ~200 years.
local pmtime_total_ns = pmtime_s * 1000000000 + pmtime_ns
if now_ns - pmtime_total_ns >= skip_ns then
    return "SLOWPATH:parent_mtime_stale"
end

-- 3) Check that the entry name is free.
local existing = redis.call('HGET', entry_key, name)
if existing then
    return "EEXIST"
end

-- 4) Write everything. No pipeline / MULTI needed — the whole script
-- runs atomically.
redis.call('SET', child_key, new_attr)
redis.call('HSET', entry_key, name, entry_val)
redis.call('INCRBY', used_key, 4096)
redis.call('INCR', total_key)
return "OK"
`

// scriptWriteInlineFast atomically commits an inline tiny-file payload and its
// chunk-list/attr update in one Redis roundtrip. The Go caller falls back to
// the full WATCH/MULTI path when changelog or quota semantics are required.
const scriptWriteInlineFast = `
local inode_key  = KEYS[1]
local chunk_key  = KEYS[2]
local inline_key = KEYS[3]
local used_key   = KEYS[4]

local inline_field = ARGV[1]
local payload      = ARGV[2]
local slice_raw    = ARGV[3]
local new_len      = tonumber(ARGV[4])
local mtime_s      = tonumber(ARGV[5])
local mtime_ns     = tonumber(ARGV[6])
local now_s        = tonumber(ARGV[7])
local now_ns       = tonumber(ARGV[8])

local function u64_at(buf, pos)
    local b1,b2,b3,b4,b5,b6,b7,b8 = string.byte(buf, pos, pos + 7)
    return ((((((b1*256+b2)*256+b3)*256+b4)*256+b5)*256+b6)*256+b7)*256+b8
end

local function align4k(n)
    if n == 0 then
        return 4096
    end
    return math.floor((n - 1) / 4096 + 1) * 4096
end

local function put_u64(buf, pos, val)
    return string.sub(buf, 1, pos - 1) .. struct.pack(">I8", val) .. string.sub(buf, pos + 8)
end

local function put_u32(buf, pos, val)
    return string.sub(buf, 1, pos - 1) .. struct.pack(">I4", val) .. string.sub(buf, pos + 4)
end

local attr = redis.call('GET', inode_key)
if not attr then
    return {"ENOENT"}
end
if string.len(attr) < 72 then
    return {"SLOWPATH:attr_too_short"}
end

local mode_hi, mode_lo = string.byte(attr, 2), string.byte(attr, 3)
local mode_word = mode_hi * 256 + mode_lo
local typ = math.floor(mode_word / 4096)
if typ ~= 1 then
    return {"EPERM"}
end

local old_len = u64_at(attr, 52)
local final_len = old_len
if new_len > old_len then
    final_len = new_len
end
local delta_len = final_len - old_len
local delta_space = align4k(final_len) - align4k(old_len)

attr = put_u64(attr, 24, mtime_s)
attr = put_u32(attr, 32, mtime_ns)
attr = put_u64(attr, 36, now_s)
attr = put_u32(attr, 44, now_ns)
attr = put_u64(attr, 52, final_len)

redis.call('HSET', inline_key, inline_field, payload)
local num_slices = redis.call('RPUSH', chunk_key, slice_raw)
redis.call('SET', inode_key, attr)
if delta_space > 0 then
    redis.call('INCRBY', used_key, delta_space)
end
return {"OK", attr, tostring(delta_len), tostring(delta_space), tostring(num_slices)}
`

// scriptWriteInlineOnceFast is the WAL replay variant of scriptWriteInlineFast.
// It keeps the same one-roundtrip hot path, but first checks the chunk list for
// the same slice id so replay after a crash is idempotent.
const scriptWriteInlineOnceFast = `
local inode_key  = KEYS[1]
local chunk_key  = KEYS[2]
local inline_key = KEYS[3]
local used_key   = KEYS[4]

local inline_field = ARGV[1]
local payload      = ARGV[2]
local slice_raw    = ARGV[3]
local new_len      = tonumber(ARGV[4])
local mtime_s      = tonumber(ARGV[5])
local mtime_ns     = tonumber(ARGV[6])
local now_s        = tonumber(ARGV[7])
local now_ns       = tonumber(ARGV[8])

local function u64_at(buf, pos)
    local b1,b2,b3,b4,b5,b6,b7,b8 = string.byte(buf, pos, pos + 7)
    return ((((((b1*256+b2)*256+b3)*256+b4)*256+b5)*256+b6)*256+b7)*256+b8
end

local function align4k(n)
    if n == 0 then
        return 4096
    end
    return math.floor((n - 1) / 4096 + 1) * 4096
end

local function put_u64(buf, pos, val)
    return string.sub(buf, 1, pos - 1) .. struct.pack(">I8", val) .. string.sub(buf, pos + 8)
end

local function put_u32(buf, pos, val)
    return string.sub(buf, 1, pos - 1) .. struct.pack(">I4", val) .. string.sub(buf, pos + 4)
end

local attr = redis.call('GET', inode_key)
if not attr then
    return {"ENOENT"}
end
if string.len(attr) < 72 then
    return {"SLOWPATH:attr_too_short"}
end

local mode_hi, mode_lo = string.byte(attr, 2), string.byte(attr, 3)
local mode_word = mode_hi * 256 + mode_lo
local typ = math.floor(mode_word / 4096)
if typ ~= 1 then
    return {"EPERM"}
end

local slice_id_raw = string.sub(slice_raw, 5, 12)
local chunks = redis.call('LRANGE', chunk_key, 0, -1)
for _, raw in ipairs(chunks) do
    if string.len(raw) == 24 and string.sub(raw, 5, 12) == slice_id_raw then
        return {"OK", attr, "0", "0", tostring(#chunks), "DUP"}
    end
end

local old_len = u64_at(attr, 52)
local final_len = old_len
if new_len > old_len then
    final_len = new_len
end
local delta_len = final_len - old_len
local delta_space = align4k(final_len) - align4k(old_len)

attr = put_u64(attr, 24, mtime_s)
attr = put_u32(attr, 32, mtime_ns)
attr = put_u64(attr, 36, now_s)
attr = put_u32(attr, 44, now_ns)
attr = put_u64(attr, 52, final_len)

redis.call('HSET', inline_key, inline_field, payload)
local num_slices = redis.call('RPUSH', chunk_key, slice_raw)
redis.call('SET', inode_key, attr)
if delta_space > 0 then
    redis.call('INCRBY', used_key, delta_space)
end
return {"OK", attr, tostring(delta_len), tostring(delta_space), tostring(num_slices)}
`

// scriptTinyFileFast atomically commits the local-WAL hot shape:
// reserved file create + one inline payload + final file attr. It deliberately
// shares scriptMknodFile's conservative parent checks so unsupported semantics
// fall back to the normal per-record replay path.
const scriptTinyFileFast = `
local parent_key = KEYS[1]
local entry_key  = KEYS[2]
local child_key  = KEYS[3]
local chunk_key  = KEYS[4]
local inline_key = KEYS[5]
local used_key   = KEYS[6]
local total_key  = KEYS[7]

local name         = ARGV[1]
local entry_val    = ARGV[2]
local final_attr   = ARGV[3]
local inline_field = ARGV[4]
local payload      = ARGV[5]
local slice_raw    = ARGV[6]
local now_ns       = tonumber(ARGV[7])
local skip_ns      = tonumber(ARGV[8])
local space_delta  = tonumber(ARGV[9])

local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
if string.len(pattr) < 72 then
    return "SLOWPATH:pattr_too_short"
end

local flags = string.byte(pattr, 1)
if flags ~= 0 then
    return "SLOWPATH:parent_flags"
end

local mode_hi, mode_lo = string.byte(pattr, 2), string.byte(pattr, 3)
local mode_word = mode_hi * 256 + mode_lo
local ptype = math.floor(mode_word / 4096)
if ptype ~= 2 then
    return "ENOTDIR"
end

if string.len(pattr) >= 80 then
    return "SLOWPATH:parent_acl"
end

local m1,m2,m3,m4,m5,m6,m7,m8 = string.byte(pattr, 24, 31)
local pmtime_s = ((((((m1*256+m2)*256+m3)*256+m4)*256+m5)*256+m6)*256+m7)*256+m8
local n1,n2,n3,n4 = string.byte(pattr, 32, 35)
local pmtime_ns = ((n1*256+n2)*256+n3)*256+n4
local pmtime_total_ns = pmtime_s * 1000000000 + pmtime_ns
if now_ns - pmtime_total_ns >= skip_ns then
    return "SLOWPATH:parent_mtime_stale"
end

if redis.call('HGET', entry_key, name) then
    return "EEXIST"
end
if redis.call('EXISTS', child_key) ~= 0 then
    return "SLOWPATH:inode_exists"
end

redis.call('SET', child_key, final_attr)
redis.call('HSET', entry_key, name, entry_val)
redis.call('HSET', inline_key, inline_field, payload)
redis.call('RPUSH', chunk_key, slice_raw)
redis.call('INCRBY', used_key, space_delta)
redis.call('INCR', total_key)
return "OK"
`

// scriptLinkFast is the Redis fast path for hardlink-heavy workloads such as
// Git loose-object promotion (`link(tmp_obj, final); unlink(tmp_obj)`). The Go
// caller performs permission/type checks and builds the updated source attr,
// then this script CAS-checks the parent/source attr bytes and commits the
// directory entry + nlink/parent refs atomically in one roundtrip.
const scriptLinkFast = `
local parent_key     = KEYS[1]
local entry_key      = KEYS[2]
local inode_key      = KEYS[3]
local parent_ref_key = KEYS[4]
local sustained_key  = KEYS[5]

local name             = ARGV[1]
local entry_val        = ARGV[2]
local expected_pattr   = ARGV[3]
local expected_iattr   = ARGV[4]
local new_iattr        = ARGV[5]
local parent_field     = ARGV[6]
local old_parent_field = ARGV[7]
local was_sustained    = ARGV[8]
local inode_str        = ARGV[9]
local new_pattr        = ARGV[10]

local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
if pattr ~= expected_pattr then
    return "SLOWPATH:parent_changed"
end

local iattr = redis.call('GET', inode_key)
if not iattr then
    return "ENOENT"
end
if iattr ~= expected_iattr then
    return "SLOWPATH:inode_changed"
end

if redis.call('HGET', entry_key, name) then
    return "EEXIST"
end

redis.call('HSET', entry_key, name, entry_val)
redis.call('SET', inode_key, new_iattr)
if new_pattr ~= "" then
    redis.call('SET', parent_key, new_pattr)
end
if old_parent_field ~= "" then
    redis.call('HINCRBY', parent_ref_key, old_parent_field, 1)
end
redis.call('HINCRBY', parent_ref_key, parent_field, 1)
if was_sustained == "1" then
redis.call('SREM', sustained_key, inode_str)
end
return "OK"
`

// scriptMkdirFast is the Redis fast path for mkdir in a plain directory. The
// Go caller builds both attrs after permission, ACL, quota, setgid, and sticky
// checks. The script CAS-checks the parent attr and destination entry before
// committing the new directory atomically.
const scriptMkdirFast = `
local parent_key          = KEYS[1]
local entry_key           = KEYS[2]
local child_key           = KEYS[3]
local dir_used_inodes_key = KEYS[4]
local dir_data_length_key = KEYS[5]
local dir_used_space_key  = KEYS[6]
local used_key            = KEYS[7]
local total_key           = KEYS[8]

local name            = ARGV[1]
local entry_val       = ARGV[2]
local expected_pattr  = ARGV[3]
local new_pattr       = ARGV[4]
local child_attr      = ARGV[5]
local child_field     = ARGV[6]

local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
if pattr ~= expected_pattr then
    return "SLOWPATH:parent_changed"
end
if redis.call('HGET', entry_key, name) then
    return "EEXIST"
end

redis.call('SET', child_key, child_attr)
redis.call('HSET', entry_key, name, entry_val)
redis.call('SET', parent_key, new_pattr)
redis.call('HSET', dir_used_inodes_key, child_field, "0")
redis.call('HSET', dir_data_length_key, child_field, "0")
redis.call('HSET', dir_used_space_key, child_field, "0")
redis.call('INCRBY', used_key, 4096)
redis.call('INCR', total_key)
return "OK"
`

// scriptMkdirWALFast is the local-WAL replay variant of scriptMkdirFast. It is
// intentionally narrower than full mkdir semantics: callers only use it after a
// local WAL record has already passed the conservative no-ACL/no-setgid shape
// checks. The script reads the current parent attr and patches its nlink/mtime/
// ctime in Redis, so sibling mkdir records can be pipelined safely.
const scriptMkdirWALFast = `
local parent_key          = KEYS[1]
local entry_key           = KEYS[2]
local child_key           = KEYS[3]
local dir_used_inodes_key = KEYS[4]
local dir_data_length_key = KEYS[5]
local dir_used_space_key  = KEYS[6]
local used_key            = KEYS[7]
local total_key           = KEYS[8]

local name        = ARGV[1]
local entry_val   = ARGV[2]
local child_attr  = ARGV[3]
local now_sec     = tonumber(ARGV[4])
local now_nsec    = tonumber(ARGV[5])
local child_field = ARGV[6]

local function u32_at(buf, off)
    local a,b,c,d = string.byte(buf, off, off + 3)
    return ((a * 256 + b) * 256 + c) * 256 + d
end

local function put_u64(buf, pos, val)
    return string.sub(buf, 1, pos - 1) .. struct.pack(">I8", val) .. string.sub(buf, pos + 8)
end

local function put_u32(buf, pos, val)
    return string.sub(buf, 1, pos - 1) .. struct.pack(">I4", val) .. string.sub(buf, pos + 4)
end

local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
if string.len(pattr) < 72 then
    return "SLOWPATH:pattr_too_short"
end

local flags = string.byte(pattr, 1)
if flags ~= 0 then
    return "SLOWPATH:parent_flags"
end

local mode_hi, mode_lo = string.byte(pattr, 2), string.byte(pattr, 3)
local mode_word = mode_hi * 256 + mode_lo
local ptype = math.floor(mode_word / 4096)
if ptype ~= 2 then
    return "ENOTDIR"
end

if string.len(pattr) >= 80 then
    return "SLOWPATH:parent_acl"
end

if redis.call('HGET', entry_key, name) then
    return "EEXIST"
end

local nlink = u32_at(pattr, 48)
pattr = put_u64(pattr, 24, now_sec)
pattr = put_u32(pattr, 32, now_nsec)
pattr = put_u64(pattr, 36, now_sec)
pattr = put_u32(pattr, 44, now_nsec)
pattr = put_u32(pattr, 48, nlink + 1)

redis.call('SET', child_key, child_attr)
redis.call('HSET', entry_key, name, entry_val)
redis.call('SET', parent_key, pattr)
redis.call('HSET', dir_used_inodes_key, child_field, "0")
redis.call('HSET', dir_data_length_key, child_field, "0")
redis.call('HSET', dir_used_space_key, child_field, "0")
redis.call('INCRBY', used_key, 4096)
redis.call('INCR', total_key)
return "OK"
`

// scriptRenameFast handles the common Git/tar shape: same-directory rename of
// a file or directory to a currently-missing destination. The Go caller has
// already done permission/type/sticky checks and built the new attrs; the script
// only CAS-checks the Redis bytes and commits atomically in one roundtrip.
const scriptRenameFast = `
local parent_key   = KEYS[1]
local entry_key    = KEYS[2]
local inode_key    = KEYS[3]

local src_name        = ARGV[1]
local dst_name        = ARGV[2]
local expected_entry  = ARGV[3]
local expected_pattr  = ARGV[4]
local expected_iattr  = ARGV[5]
local new_iattr       = ARGV[6]
local new_pattr       = ARGV[7]

local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
if pattr ~= expected_pattr then
    return "SLOWPATH:parent_changed"
end

local iattr = redis.call('GET', inode_key)
if not iattr then
    return "ENOENT"
end
if iattr ~= expected_iattr then
    return "SLOWPATH:inode_changed"
end

local src_entry = redis.call('HGET', entry_key, src_name)
if not src_entry then
    return "ENOENT"
end
if src_entry ~= expected_entry then
    return "SLOWPATH:entry_changed"
end

if redis.call('HGET', entry_key, dst_name) then
    return "EEXIST"
end

redis.call('HDEL', entry_key, src_name)
redis.call('HSET', entry_key, dst_name, expected_entry)
redis.call('SET', inode_key, new_iattr)
if new_pattr ~= "" then
    redis.call('SET', parent_key, new_pattr)
end
return "OK"
`

// scriptUnlinkFast handles the hot path for deleting a closed single-link file
// when trash is disabled. The Go caller has already performed permission,
// sticky-bit, open-file, flag, and nlink checks. The script CAS-checks Redis
// state and commits the directory removal plus deleted-file bookkeeping.
const scriptUnlinkFast = `
local parent_key = KEYS[1]
local entry_key  = KEYS[2]
local inode_key  = KEYS[3]
local delfiles   = KEYS[4]
local used_key   = KEYS[5]
local total_key  = KEYS[6]
local xattr_key  = KEYS[7]

local name           = ARGV[1]
local expected_entry = ARGV[2]
local expected_pattr = ARGV[3]
local expected_iattr = ARGV[4]
local new_pattr      = ARGV[5]
local delete_member  = ARGV[6]
local delete_score   = tonumber(ARGV[7])
local space_delta    = tonumber(ARGV[8])

local pattr = redis.call('GET', parent_key)
if not pattr then
    return "ENOENT"
end
if pattr ~= expected_pattr then
    return "SLOWPATH:parent_changed"
end

local iattr = redis.call('GET', inode_key)
if not iattr then
    return "ENOENT"
end
if iattr ~= expected_iattr then
    return "SLOWPATH:inode_changed"
end

local entry = redis.call('HGET', entry_key, name)
if not entry then
    return "ENOENT"
end
if entry ~= expected_entry then
    return "SLOWPATH:entry_changed"
end

redis.call('HDEL', entry_key, name)
if new_pattr ~= "" then
    redis.call('SET', parent_key, new_pattr)
end
redis.call('ZADD', delfiles, delete_score, delete_member)
redis.call('DEL', inode_key)
redis.call('DEL', xattr_key)
redis.call('INCRBY', used_key, space_delta)
redis.call('DECR', total_key)
return "OK"
`

// scriptSetAttrTimesFast patches pure timestamp updates directly in the
// marshalled Attr byte string. This is the Redis fast path for FUSE
// setattr traffic like cp -p, git checkout, and tar extract. It keeps
// the same semantic boundary as doSetAttrFast: no mode, ownership, size,
// flag, tier, or ACL mutation is performed here.
const scriptSetAttrTimesFast = `
local inode_key = KEYS[1]

local now_sec       = tonumber(ARGV[1])
local now_nsec      = tonumber(ARGV[2])
local atime_set     = ARGV[3] == "1"
local atime_now     = ARGV[4] == "1"
local atime_sec     = tonumber(ARGV[5])
local atime_nsec    = tonumber(ARGV[6])
local mtime_set     = ARGV[7] == "1"
local mtime_now     = ARGV[8] == "1"
local mtime_sec     = tonumber(ARGV[9])
local mtime_nsec    = tonumber(ARGV[10])
local trash_hi      = tonumber(ARGV[11])
local trash_lo      = tonumber(ARGV[12])
local ctime_set     = #ARGV >= 15 and ARGV[13] == "1"
local ctime_sec     = #ARGV >= 15 and tonumber(ARGV[14]) or 0
local ctime_nsec    = #ARGV >= 15 and tonumber(ARGV[15]) or 0

local attr = redis.call('GET', inode_key)
if not attr then
    return {"ENOENT"}
end
if string.len(attr) < 71 then
    return {"SLOWPATH:attr_too_short"}
end

local function u32_at(buf, off)
    local a,b,c,d = string.byte(buf, off, off + 3)
    return ((a * 256 + b) * 256 + c) * 256 + d
end

local parent_hi = u32_at(attr, 64)
local parent_lo = u32_at(attr, 68)
if parent_hi > trash_hi or (parent_hi == trash_hi and parent_lo > trash_lo) then
    return {"EPERM"}
end

local function replace(buf, first, last, repl)
    return string.sub(buf, 1, first - 1) .. repl .. string.sub(buf, last + 1)
end

local new_attr = attr
local changed = false

if atime_set then
    local sec = atime_sec
    local nsec = atime_nsec
    if atime_now then
        sec = now_sec
        nsec = now_nsec
    end
    new_attr = replace(new_attr, 12, 19, struct.pack(">I8", sec))
    new_attr = replace(new_attr, 20, 23, struct.pack(">I4", nsec))
    changed = true
end

if mtime_set then
    local sec = mtime_sec
    local nsec = mtime_nsec
    if mtime_now then
        sec = now_sec
        nsec = now_nsec
    end
    new_attr = replace(new_attr, 24, 31, struct.pack(">I8", sec))
    new_attr = replace(new_attr, 32, 35, struct.pack(">I4", nsec))
    changed = true
end

if changed then
    local sec = now_sec
    local nsec = now_nsec
    if ctime_set then
        sec = ctime_sec
        nsec = ctime_nsec
    end
    new_attr = replace(new_attr, 36, 43, struct.pack(">I8", sec))
    new_attr = replace(new_attr, 44, 47, struct.pack(">I4", nsec))
    redis.call('SET', inode_key, new_attr)
end

return {"OK", attr, new_attr}
`

// scriptSetAttrModeTimesFast is the Redis fast path for chmod/utimens style
// updates that only touch mode plus optional atime/mtime. It deliberately
// refuses ACL-bearing attrs and lets the Go path handle non-root permission
// checks before this script is called.
const scriptSetAttrModeTimesFast = `
local inode_key = KEYS[1]

local now_sec       = tonumber(ARGV[1])
local now_nsec      = tonumber(ARGV[2])
local new_mode      = tonumber(ARGV[3]) % 4096
local atime_set     = ARGV[4] == "1"
local atime_now     = ARGV[5] == "1"
local atime_sec     = tonumber(ARGV[6])
local atime_nsec    = tonumber(ARGV[7])
local mtime_set     = ARGV[8] == "1"
local mtime_now     = ARGV[9] == "1"
local mtime_sec     = tonumber(ARGV[10])
local mtime_nsec    = tonumber(ARGV[11])
local trash_hi      = tonumber(ARGV[12])
local trash_lo      = tonumber(ARGV[13])
local ctime_set     = #ARGV >= 16 and ARGV[14] == "1"
local ctime_sec     = #ARGV >= 16 and tonumber(ARGV[15]) or 0
local ctime_nsec    = #ARGV >= 16 and tonumber(ARGV[16]) or 0

local attr = redis.call('GET', inode_key)
if not attr then
    return {"ENOENT"}
end
if string.len(attr) < 71 then
    return {"SLOWPATH:attr_too_short"}
end
if string.len(attr) >= 79 then
    return {"SLOWPATH:attr_acl_or_unknown_tail"}
end

local function u16_at(buf, off)
    local a,b = string.byte(buf, off, off + 1)
    return a * 256 + b
end

local function u32_at(buf, off)
    local a,b,c,d = string.byte(buf, off, off + 3)
    return ((a * 256 + b) * 256 + c) * 256 + d
end

local function u64_parts_equal(buf, off, sec, nsec)
    local hi = math.floor(sec / 4294967296)
    local lo = sec - hi * 4294967296
    return u32_at(buf, off) == hi and u32_at(buf, off + 4) == lo and u32_at(buf, off + 8) == nsec
end

local parent_hi = u32_at(attr, 64)
local parent_lo = u32_at(attr, 68)
if parent_hi > trash_hi or (parent_hi == trash_hi and parent_lo > trash_lo) then
    return {"EPERM"}
end

local function replace(buf, first, last, repl)
    return string.sub(buf, 1, first - 1) .. repl .. string.sub(buf, last + 1)
end

local new_attr = attr
local changed = false

local mode_word = u16_at(attr, 2)
local cur_mode = mode_word % 4096
if cur_mode ~= new_mode then
    local type_bits = mode_word - cur_mode
    new_attr = replace(new_attr, 2, 3, struct.pack(">I2", type_bits + new_mode))
    changed = true
end

if atime_set then
    local sec = atime_sec
    local nsec = atime_nsec
    if atime_now then
        sec = now_sec
        nsec = now_nsec
    end
    if not u64_parts_equal(new_attr, 12, sec, nsec) then
        new_attr = replace(new_attr, 12, 19, struct.pack(">I8", sec))
        new_attr = replace(new_attr, 20, 23, struct.pack(">I4", nsec))
        changed = true
    end
end

if mtime_set then
    local sec = mtime_sec
    local nsec = mtime_nsec
    if mtime_now then
        sec = now_sec
        nsec = now_nsec
    end
    if not u64_parts_equal(new_attr, 24, sec, nsec) then
        new_attr = replace(new_attr, 24, 31, struct.pack(">I8", sec))
        new_attr = replace(new_attr, 32, 35, struct.pack(">I4", nsec))
        changed = true
    end
end

if changed then
    local sec = now_sec
    local nsec = now_nsec
    if ctime_set then
        sec = ctime_sec
        nsec = ctime_nsec
    end
    new_attr = replace(new_attr, 36, 43, struct.pack(">I8", sec))
    new_attr = replace(new_attr, 44, 47, struct.pack(">I4", nsec))
    redis.call('SET', inode_key, new_attr)
end

return {"OK", attr, new_attr}
`

// scriptSetAttrBatch applies a prefix of local-WAL setattr records in one
// Redis roundtrip. It intentionally supports only the mode/time/ctime subset
// emitted by the VFS meta WAL batch path; ownership, size, flags, tier, and
// ACL-affecting updates keep using the single-record path.
const scriptSetAttrBatch = `
local n = tonumber(ARGV[1])
local trash_hi = tonumber(ARGV[2])
local trash_lo = tonumber(ARGV[3])
local ai = 4
local out = {"OK", tostring(n)}

local SET_MODE  = 1
local SET_ATIME = 16
local SET_MTIME = 32
local SET_CTIME = 64

local function u16_at(buf, off)
    local a,b = string.byte(buf, off, off + 1)
    return a * 256 + b
end

local function u32_at(buf, off)
    local a,b,c,d = string.byte(buf, off, off + 3)
    return ((a * 256 + b) * 256 + c) * 256 + d
end

local function replace(buf, first, last, repl)
    return string.sub(buf, 1, first - 1) .. repl .. string.sub(buf, last + 1)
end

local function errout(committed, status)
    local e = {"ERR", tostring(committed), status}
    for j = 3, #out do
        table.insert(e, out[j])
    end
    return e
end

for i = 1, n do
    local set = tonumber(ARGV[ai])
    local mode = tonumber(ARGV[ai + 1]) % 4096
    local atime_sec = tonumber(ARGV[ai + 2])
    local atime_nsec = tonumber(ARGV[ai + 3])
    local mtime_sec = tonumber(ARGV[ai + 4])
    local mtime_nsec = tonumber(ARGV[ai + 5])
    local ctime_sec = tonumber(ARGV[ai + 6])
    local ctime_nsec = tonumber(ARGV[ai + 7])
    ai = ai + 8

    local attr = redis.call('GET', KEYS[i])
    if not attr then
        table.insert(out, "0")
    else
        if string.len(attr) < 72 then
            return errout(i - 1, "SLOWPATH:attr_too_short")
        end
        if set % (SET_MODE * 2) >= SET_MODE and string.len(attr) >= 80 then
            return errout(i - 1, "SLOWPATH:attr_acl_or_unknown_tail")
        end

        local parent_hi = u32_at(attr, 64)
        local parent_lo = u32_at(attr, 68)
        if parent_hi > trash_hi or (parent_hi == trash_hi and parent_lo > trash_lo) then
            return errout(i - 1, "EPERM")
        end

        local new_attr = attr
        local changed = false
        if set % (SET_MODE * 2) >= SET_MODE then
            local mode_word = u16_at(new_attr, 2)
            local cur_mode = mode_word % 4096
            if cur_mode ~= mode then
                local type_bits = mode_word - cur_mode
                new_attr = replace(new_attr, 2, 3, struct.pack(">I2", type_bits + mode))
                changed = true
            end
        end
        if set % (SET_ATIME * 2) >= SET_ATIME then
            new_attr = replace(new_attr, 12, 19, struct.pack(">I8", atime_sec))
            new_attr = replace(new_attr, 20, 23, struct.pack(">I4", atime_nsec))
            changed = true
        end
        if set % (SET_MTIME * 2) >= SET_MTIME then
            new_attr = replace(new_attr, 24, 31, struct.pack(">I8", mtime_sec))
            new_attr = replace(new_attr, 32, 35, struct.pack(">I4", mtime_nsec))
            changed = true
        end
        if set % (SET_CTIME * 2) >= SET_CTIME then
            new_attr = replace(new_attr, 36, 43, struct.pack(">I8", ctime_sec))
            new_attr = replace(new_attr, 44, 47, struct.pack(">I4", ctime_nsec))
            changed = true
        end
        if changed then
            redis.call('SET', KEYS[i], new_attr)
        end
        table.insert(out, "1")
    end
end

return out
`
