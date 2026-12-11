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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	metaWALFileName            = "meta-wal.jsonl"
	metaWALBinaryFileName      = "meta-wal-v2.bin"
	metaWALSyncModeDurable     = "durable"
	metaWALSyncModeAsync       = "async"
	metaWALAsyncSyncInterval   = 10 * time.Millisecond
	metaWALAttrStableWindow    = 30 * time.Second
	metaWALRemoteDirAttrTTL    = 2 * time.Second
	metaWALRemoteFileOpenTTL   = 250 * time.Millisecond
	metaWALDetachedAttrTTL     = 2 * time.Second
	metaWALInlineMinAsyncLen   = 128
	metaWALSetAttrCoalesce     = 750 * time.Microsecond
	metaWALTinyFileCoalesce    = 0
	metaWALTinyFileBatchWait   = 250 * time.Microsecond
	metaWALMknodCoalesce       = 0
	metaWALMaxSetAttrBatch     = 128
	metaWALMaxMknodBatch       = 128
	metaWALMaxTinyFileBatch    = 128
	metaWALMaxInlineWriteBatch = 128
	metaWALMaxRenameBatch      = 128
	metaWALMaxUnlinkBatch      = 128
	metaWALCommitWorkers       = 2
	metaWALFattrLockowner      = 1 << 9
	metaWALFattrCtime          = 1 << 10
	metaWALCheckpointIdleBytes = 4 << 20
	metaWALCheckpointGrowBytes = 64 << 20
)

const (
	metaWALBinaryMagic   uint32 = 0x324c4157 // "WAL2" little endian
	metaWALBinaryVersion uint16 = 1

	metaWALBinaryKindMknod uint16 = iota + 1
	metaWALBinaryKindWriteInline
	metaWALBinaryKindSetAttr
	metaWALBinaryKindDone
	metaWALBinaryKindRename
	metaWALBinaryKindUnlink
	metaWALBinaryKindLink
	metaWALBinaryKindTinyFileTxn
)

var (
	metaWALAppendDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "meta_wal_append_duration_seconds",
		Help:    "Local metadata WAL append and durable sync latency by operation and outcome.",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 18),
	}, []string{"operation", "status"})
	metaWALCommitDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "meta_wal_commit_duration_seconds",
		Help:    "Background metadata WAL remote commit latency by operation and outcome.",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 20),
	}, []string{"operation", "status"})
	metaWALSyncDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "meta_wal_sync_duration_seconds",
		Help:    "Local metadata WAL fdatasync latency by reason and outcome.",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 18),
	}, []string{"reason", "status"})
	metaWALRecordsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "meta_wal_records_total",
		Help: "Local metadata WAL records by operation and outcome.",
	}, []string{"operation", "status"})
	metaWALTinyFileHoldsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "meta_wal_tiny_file_holds_total",
		Help: "Tiny-file create holds by lifecycle action.",
	}, []string{"action"})
	metaWALLinkAdmissionTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "meta_wal_link_admission_total",
		Help: "Hardlink local-WAL admission decisions by outcome.",
	}, []string{"outcome"})
	metaWALLocalReadCacheTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "meta_wal_local_read_cache_total",
		Help: "Local-WAL kernel-cache preservation decisions by outcome.",
	}, []string{"outcome"})
	metaWALCheckpointDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "meta_wal_checkpoint_duration_seconds",
		Help:    "Metadata WAL checkpoint latency by outcome.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 18),
	}, []string{"status"})
)

type metaWALRecord struct {
	Op         string      `json:"op"`
	Seq        uint64      `json:"seq"`
	Inode      uint64      `json:"inode,omitempty"`
	Indx       uint32      `json:"indx,omitempty"`
	Off        uint32      `json:"off,omitempty"`
	Slice      *meta.Slice `json:"slice,omitempty"`
	Payload    []byte      `json:"payload,omitempty"`
	MtimeUnix  int64       `json:"mtime_unix,omitempty"`
	MtimeNsec  uint32      `json:"mtime_nsec,omitempty"`
	Set        uint16      `json:"set,omitempty"`
	Attr       *meta.Attr  `json:"attr,omitempty"`
	Typ        uint8       `json:"typ,omitempty"`
	Mode       uint16      `json:"mode,omitempty"`
	Cumask     uint16      `json:"cumask,omitempty"`
	Rdev       uint32      `json:"rdev,omitempty"`
	Path       string      `json:"path,omitempty"`
	Uid        uint32      `json:"uid,omitempty"`
	Gids       []uint32    `json:"gids,omitempty"`
	Parent     uint64      `json:"parent,omitempty"`
	Name       string      `json:"name,omitempty"`
	NewParent  uint64      `json:"new_parent,omitempty"`
	NewName    string      `json:"new_name,omitempty"`
	Flags      uint32      `json:"flags,omitempty"`
	FinalAttr  *meta.Attr  `json:"final_attr,omitempty"`
	Supersedes []uint64    `json:"supersedes,omitempty"`
	RecordedAt int64       `json:"recorded_at,omitempty"`
	doneSeqs   []uint64    `json:"-"`
}

type metaWALParentName struct {
	parent meta.Ino
	name   string
}

type localPendingSliceReader interface {
	addLocalPendingSlice(meta.Ino, uint32, uint32, meta.Slice, []byte)
	removeLocalPendingSlice(meta.Ino, uint32, uint64)
}

type reservedMknodMeta interface {
	ReserveInode(ctx meta.Context, inode *meta.Ino) syscall.Errno
	MknodReserved(ctx meta.Context, parent meta.Ino, name string, typ uint8, mode, cumask uint16, rdev uint32, path string, inode meta.Ino, attr *meta.Attr) syscall.Errno
}

type setAttrBatchMeta interface {
	SetAttrBatch(ctx meta.Context, entries []meta.SetAttrBatchEntry) (int, syscall.Errno)
}

type mknodReservedBatchMeta interface {
	MknodReservedBatch(ctx meta.Context, entries []meta.MknodReservedBatchEntry) (int, syscall.Errno)
}

type renameBatchMeta interface {
	RenameBatch(ctx meta.Context, entries []meta.RenameBatchEntry) (int, syscall.Errno)
}

type tinyFileBatchMeta interface {
	TinyFileBatch(ctx meta.Context, entries []meta.TinyFileBatchEntry) (int, syscall.Errno)
}

type inlineWriteOnceBatchMeta interface {
	WriteInlineSliceOnceBatch(ctx meta.Context, entries []meta.InlineSliceWriteEntry) (int, syscall.Errno)
}

type metaLocalWAL struct {
	m    meta.Meta
	path string

	fileMu        sync.Mutex
	syncMu        sync.Mutex
	file          *os.File
	binFile       *os.File
	fileGen       uint64
	fileSyncedGen uint64
	binGen        uint64
	binSyncedGen  uint64
	syncFile      func(*os.File) error
	doneMu        sync.Mutex
	donePending   []uint64
	checkpointMu  sync.Mutex
	checkpointAt  atomic.Int64

	mu                 sync.Mutex
	cond               *sync.Cond
	nextSeq            uint64
	queue              []*metaWALRecord
	inflight           map[uint64]*metaWALRecord
	tinyFileHolds      map[meta.Ino]uint64
	retrySeq           uint64
	retryAt            time.Time
	setAttrCoalescing  bool
	tinyFileCoalescing bool
	tinyFileWaited     map[uint64]bool
	tinyFileReadyAt    map[uint64]time.Time
	mknodCoalescing    bool
	lastErr            error
	closed             bool
	entries            map[meta.Ino]map[string]*meta.Entry
	parents            map[meta.Ino]metaWALParentName
	aliases            map[meta.Ino]map[metaWALParentName]struct{}
	detachedAttrs      map[meta.Ino]*meta.Attr
	detachedAttrOpen   map[meta.Ino]bool
	detachedAttrUntil  map[meta.Ino]time.Time
	knownDirs          map[meta.Ino]bool
	createdDirs        map[meta.Ino]bool
	dirtyAttrs         map[meta.Ino]bool
	attrVisibleUntil   map[meta.Ino]time.Time
	openAttrUntil      map[meta.Ino]time.Time
	pendingReader      localPendingSliceReader

	syncMode string
	syncStop chan struct{}
	syncDone chan struct{}
	syncOnce sync.Once
}

func newMetaLocalWAL(conf *Config, m meta.Meta) (*metaLocalWAL, error) {
	if conf == nil || !conf.MetaLocalWAL {
		return nil, nil
	}
	dir := conf.MetaWALDir
	if dir == "" {
		dir = defaultMetaWALDir(conf)
	}
	if dir == "" {
		return nil, errors.New("meta-local-wal enabled but no disk cache dir is available")
	}
	syncMode := normalizeMetaWALSyncMode(conf.MetaWALSync)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("meta-local-wal: create %s: %w", dir, err)
	}
	path := filepath.Join(dir, metaWALFileName)
	live, maxSeq, jsonSize, binarySize, err := readMetaWALLiveWithSizes(path)
	if err != nil {
		return nil, fmt.Errorf("meta-local-wal: read %s: %w", path, err)
	}
	w := &metaLocalWAL{
		m:                 m,
		path:              path,
		nextSeq:           maxSeq + 1,
		entries:           make(map[meta.Ino]map[string]*meta.Entry),
		inflight:          make(map[uint64]*metaWALRecord),
		tinyFileHolds:     make(map[meta.Ino]uint64),
		tinyFileWaited:    make(map[uint64]bool),
		tinyFileReadyAt:   make(map[uint64]time.Time),
		parents:           make(map[meta.Ino]metaWALParentName),
		aliases:           make(map[meta.Ino]map[metaWALParentName]struct{}),
		detachedAttrs:     make(map[meta.Ino]*meta.Attr),
		detachedAttrOpen:  make(map[meta.Ino]bool),
		detachedAttrUntil: make(map[meta.Ino]time.Time),
		knownDirs:         map[meta.Ino]bool{meta.RootInode: false},
		createdDirs:       make(map[meta.Ino]bool),
		dirtyAttrs:        make(map[meta.Ino]bool),
		attrVisibleUntil:  make(map[meta.Ino]time.Time),
		openAttrUntil:     make(map[meta.Ino]time.Time),
		syncMode:          syncMode,
	}
	w.cond = sync.NewCond(&w.mu)
	f, err := openMetaWALAppend(path, jsonSize)
	if err != nil {
		return nil, fmt.Errorf("meta-local-wal: open %s: %w", path, err)
	}
	w.file = f
	binaryPath := filepath.Join(dir, metaWALBinaryFileName)
	bf, err := openMetaWALAppend(binaryPath, binarySize)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("meta-local-wal: open %s: %w", binaryPath, err)
	}
	w.binFile = bf
	if err := w.replay(live); err != nil {
		_ = f.Close()
		_ = bf.Close()
		return nil, fmt.Errorf("meta-local-wal: replay %s: %w", path, err)
	}
	if w.syncMode == metaWALSyncModeAsync {
		w.syncStop = make(chan struct{})
		w.syncDone = make(chan struct{})
		go w.syncWorker()
	}
	for i := 0; i < metaWALCommitWorkers; i++ {
		go w.worker()
	}
	return w, nil
}

func openMetaWALAppend(path string, validSize int64) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(validSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func normalizeMetaWALSyncMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", metaWALSyncModeDurable:
		return metaWALSyncModeDurable
	case metaWALSyncModeAsync:
		return metaWALSyncModeAsync
	default:
		logger.Warnf("meta-local-wal: unknown sync mode %q; using %s", mode, metaWALSyncModeDurable)
		return metaWALSyncModeDurable
	}
}

func defaultMetaWALDir(conf *Config) string {
	if conf == nil || conf.Chunk == nil || conf.Chunk.CacheDir == "" || conf.Chunk.CacheDir == "memory" {
		return ""
	}
	dir := strings.Split(conf.Chunk.CacheDir, string(os.PathListSeparator))[0]
	if dir == "" || dir == "memory" {
		return ""
	}
	return filepath.Join(dir, "meta-wal")
}

type metaWALLiveState struct {
	live   map[uint64]*metaWALRecord
	done   map[uint64]bool
	maxSeq uint64
}

func newMetaWALLiveState() *metaWALLiveState {
	return &metaWALLiveState{
		live: make(map[uint64]*metaWALRecord),
		done: make(map[uint64]bool),
	}
}

func (s *metaWALLiveState) add(rec *metaWALRecord) {
	if rec == nil {
		return
	}
	if rec.Seq > s.maxSeq {
		s.maxSeq = rec.Seq
	}
	if rec.Op == "done" {
		s.done[rec.Seq] = true
		return
	}
	if validateMetaWALRecord(rec) {
		for _, seq := range rec.Supersedes {
			if seq == 0 || seq == rec.Seq {
				continue
			}
			s.done[seq] = true
			delete(s.live, seq)
		}
		cp := *rec
		s.live[rec.Seq] = &cp
	}
}

func (s *metaWALLiveState) records() []*metaWALRecord {
	for seq := range s.done {
		delete(s.live, seq)
	}
	out := make([]*metaWALRecord, 0, len(s.live))
	for _, rec := range s.live {
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

func validateMetaWALRecord(rec *metaWALRecord) bool {
	switch rec.Op {
	case "rename", "unlink", "link", "mknod":
		if rec.Seq == 0 || rec.Parent == 0 || rec.Name == "" {
			logger.Warnf("meta-local-wal: skip invalid %s record seq=%d", rec.Op, rec.Seq)
			return false
		}
		if rec.Op == "link" && rec.Inode == 0 {
			logger.Warnf("meta-local-wal: skip invalid link record seq=%d", rec.Seq)
			return false
		}
		if rec.Op == "mknod" && (rec.Inode == 0 || rec.Attr == nil || rec.Typ == 0) {
			logger.Warnf("meta-local-wal: skip invalid mknod record seq=%d", rec.Seq)
			return false
		}
		return true
	case "tiny_file_txn":
		if rec.Seq == 0 || !canTinyFileTxnRecord(rec) {
			logger.Warnf("meta-local-wal: skip invalid tiny_file_txn record seq=%d", rec.Seq)
			return false
		}
		return true
	case "setattr":
		if rec.Seq == 0 || rec.Inode == 0 || rec.Set == 0 || rec.Attr == nil {
			logger.Warnf("meta-local-wal: skip invalid setattr record seq=%d", rec.Seq)
			return false
		}
		return true
	case "write_inline":
		if rec.Seq == 0 || rec.Inode == 0 || rec.Slice == nil || rec.Slice.Id == 0 || rec.Slice.Len == 0 {
			logger.Warnf("meta-local-wal: skip invalid write_inline record seq=%d", rec.Seq)
			return false
		}
		return true
	default:
		logger.Warnf("meta-local-wal: skip unknown WAL op %q seq=%d", rec.Op, rec.Seq)
		return false
	}
}

func readMetaWALLive(path string) ([]*metaWALRecord, uint64, error) {
	live, maxSeq, _, _, err := readMetaWALLiveWithSizes(path)
	return live, maxSeq, err
}

func readMetaWALLiveWithSizes(path string) ([]*metaWALRecord, uint64, int64, int64, error) {
	state := newMetaWALLiveState()
	jsonSize, err := readMetaWALJSONLive(path, state)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	binarySize, err := readMetaWALBinaryLive(metaWALBinaryPath(path), state)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	return state.records(), state.maxSeq, jsonSize, binarySize, nil
}

func readMetaWALJSONLive(path string, state *metaWALLiveState) (int64, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	validSize := 0
	for validSize < len(data) {
		relEnd := bytes.IndexByte(data[validSize:], '\n')
		if relEnd < 0 {
			break // only an incomplete final JSON record may be truncated
		}
		end := validSize + relEnd + 1
		line := bytes.TrimSpace(data[validSize : end-1])
		if len(line) > 0 {
			var rec metaWALRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				return 0, fmt.Errorf("malformed WAL record at offset %d: %w", validSize, err)
			}
			if rec.Op == "done" {
				if rec.Seq == 0 {
					return 0, fmt.Errorf("invalid WAL completion record at offset %d", validSize)
				}
			} else if !validateMetaWALRecord(&rec) {
				return 0, fmt.Errorf("invalid WAL record at offset %d", validSize)
			}
			state.add(&rec)
		}
		validSize = end
	}
	return int64(validSize), nil
}

func metaWALBinaryPath(jsonPath string) string {
	dir := filepath.Dir(jsonPath)
	return filepath.Join(dir, metaWALBinaryFileName)
}

func readMetaWALBinaryLive(path string, state *metaWALLiveState) (int64, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	const headerLen = 16
	off := 0
	for off+headerLen <= len(data) {
		frameStart := off
		magic := binary.LittleEndian.Uint32(data[off:])
		version := binary.LittleEndian.Uint16(data[off+4:])
		kind := binary.LittleEndian.Uint16(data[off+6:])
		length := binary.LittleEndian.Uint32(data[off+8:])
		crc := binary.LittleEndian.Uint32(data[off+12:])
		off += headerLen
		if magic != metaWALBinaryMagic {
			return 0, fmt.Errorf("invalid binary WAL magic at offset %d", frameStart)
		}
		if length > 64<<20 {
			return 0, fmt.Errorf("oversized binary WAL frame at offset %d: %d", frameStart, length)
		}
		if off+int(length) > len(data) {
			return int64(frameStart), nil
		}
		payload := data[off : off+int(length)]
		off += int(length)
		if crc32.ChecksumIEEE(payload) != crc {
			return 0, fmt.Errorf("binary WAL checksum mismatch at offset %d", frameStart)
		}
		if version != metaWALBinaryVersion {
			return 0, fmt.Errorf("unsupported binary WAL version %d at offset %d", version, frameStart)
		}
		rec, err := decodeMetaWALBinaryRecord(kind, payload)
		if err != nil {
			return 0, fmt.Errorf("decode binary WAL frame at offset %d: %w", frameStart, err)
		}
		if rec.Op == "done" {
			if rec.Seq == 0 {
				return 0, fmt.Errorf("invalid binary WAL completion at offset %d", frameStart)
			}
		} else if !validateMetaWALRecord(rec) {
			return 0, fmt.Errorf("invalid binary WAL record at offset %d", frameStart)
		}
		state.add(rec)
	}
	return int64(off), nil
}

func encodeMetaWALBinaryRecord(rec *metaWALRecord) (uint16, []byte, bool, error) {
	if rec == nil {
		return 0, nil, false, nil
	}
	var payload []byte
	switch rec.Op {
	case "mknod":
		if rec.Attr == nil {
			return 0, nil, false, fmt.Errorf("mknod missing attr")
		}
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU64(payload, rec.Parent)
		payload = append(payload, rec.Typ)
		payload = appendWALU16(payload, rec.Mode)
		payload = appendWALU16(payload, rec.Cumask)
		payload = appendWALU32(payload, rec.Rdev)
		payload = appendWALU32(payload, rec.Uid)
		payload = appendWALString(payload, rec.Name)
		payload = appendWALString(payload, rec.Path)
		payload = appendWALU32(payload, uint32(len(rec.Gids)))
		for _, gid := range rec.Gids {
			payload = appendWALU32(payload, gid)
		}
		payload = appendWALBytes(payload, rec.Attr.Marshal())
		return metaWALBinaryKindMknod, payload, true, nil
	case "write_inline":
		if rec.Slice == nil {
			return 0, nil, false, fmt.Errorf("write_inline missing slice")
		}
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU32(payload, rec.Indx)
		payload = appendWALU32(payload, rec.Off)
		payload = appendWALU64(payload, rec.Slice.Id)
		payload = appendWALU32(payload, rec.Slice.Size)
		payload = appendWALU32(payload, rec.Slice.Off)
		payload = appendWALU32(payload, rec.Slice.Len)
		payload = appendWALI64(payload, rec.MtimeUnix)
		payload = appendWALU32(payload, rec.MtimeNsec)
		payload = appendWALBytes(payload, rec.Payload)
		return metaWALBinaryKindWriteInline, payload, true, nil
	case "setattr":
		if rec.Attr == nil {
			return 0, nil, false, fmt.Errorf("setattr missing attr")
		}
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU16(payload, rec.Set)
		payload = appendWALBytes(payload, rec.Attr.Marshal())
		return metaWALBinaryKindSetAttr, payload, true, nil
	case "done":
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		return metaWALBinaryKindDone, payload, true, nil
	case "rename":
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU64(payload, rec.Parent)
		payload = appendWALString(payload, rec.Name)
		payload = appendWALU64(payload, rec.NewParent)
		payload = appendWALString(payload, rec.NewName)
		payload = appendWALU32(payload, rec.Flags)
		return metaWALBinaryKindRename, payload, true, nil
	case "unlink":
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU64(payload, rec.Parent)
		payload = appendWALString(payload, rec.Name)
		return metaWALBinaryKindUnlink, payload, true, nil
	case "link":
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU64(payload, rec.Parent)
		payload = appendWALString(payload, rec.Name)
		return metaWALBinaryKindLink, payload, true, nil
	case "tiny_file_txn":
		if !canTinyFileTxnRecord(rec) {
			return 0, nil, false, fmt.Errorf("invalid tiny_file_txn")
		}
		payload = appendWALU64(payload, rec.Seq)
		payload = appendWALI64(payload, rec.RecordedAt)
		payload = appendWALU32(payload, uint32(len(rec.Supersedes)))
		for _, seq := range rec.Supersedes {
			payload = appendWALU64(payload, seq)
		}
		payload = appendWALU64(payload, rec.Inode)
		payload = appendWALU64(payload, rec.Parent)
		payload = append(payload, rec.Typ)
		payload = appendWALU16(payload, rec.Mode)
		payload = appendWALU16(payload, rec.Cumask)
		payload = appendWALU32(payload, rec.Rdev)
		payload = appendWALU32(payload, rec.Uid)
		payload = appendWALString(payload, rec.Name)
		payload = appendWALString(payload, rec.Path)
		payload = appendWALU32(payload, uint32(len(rec.Gids)))
		for _, gid := range rec.Gids {
			payload = appendWALU32(payload, gid)
		}
		payload = appendWALBytes(payload, rec.Attr.Marshal())
		payload = appendWALU32(payload, rec.Indx)
		payload = appendWALU32(payload, rec.Off)
		payload = appendWALU64(payload, rec.Slice.Id)
		payload = appendWALU32(payload, rec.Slice.Size)
		payload = appendWALU32(payload, rec.Slice.Off)
		payload = appendWALU32(payload, rec.Slice.Len)
		payload = appendWALI64(payload, rec.MtimeUnix)
		payload = appendWALU32(payload, rec.MtimeNsec)
		payload = appendWALBytes(payload, rec.Payload)
		payload = appendWALU16(payload, rec.Set)
		if rec.FinalAttr != nil {
			payload = append(payload, 1)
			payload = appendWALBytes(payload, rec.FinalAttr.Marshal())
		} else {
			payload = append(payload, 0)
		}
		return metaWALBinaryKindTinyFileTxn, payload, true, nil
	default:
		return 0, nil, false, nil
	}
}

func decodeMetaWALBinaryRecord(kind uint16, payload []byte) (*metaWALRecord, error) {
	r := metaWALBinaryReader{data: payload}
	rec := &metaWALRecord{}
	switch kind {
	case metaWALBinaryKindMknod:
		rec.Op = "mknod"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		rec.Inode = r.u64()
		rec.Parent = r.u64()
		rec.Typ = r.u8()
		rec.Mode = r.u16()
		rec.Cumask = r.u16()
		rec.Rdev = r.u32()
		rec.Uid = r.u32()
		rec.Name = r.string()
		rec.Path = r.string()
		ngids := r.u32()
		if ngids > 1024 {
			return nil, fmt.Errorf("too many gids: %d", ngids)
		}
		rec.Gids = make([]uint32, ngids)
		for i := range rec.Gids {
			rec.Gids[i] = r.u32()
		}
		attrBytes := r.bytes()
		attr := &meta.Attr{}
		attr.Unmarshal(attrBytes)
		rec.Attr = attr
	case metaWALBinaryKindWriteInline:
		rec.Op = "write_inline"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		rec.Inode = r.u64()
		rec.Indx = r.u32()
		rec.Off = r.u32()
		rec.Slice = &meta.Slice{
			Id:   r.u64(),
			Size: r.u32(),
			Off:  r.u32(),
			Len:  r.u32(),
		}
		rec.MtimeUnix = r.i64()
		rec.MtimeNsec = r.u32()
		rec.Payload = r.bytes()
	case metaWALBinaryKindSetAttr:
		rec.Op = "setattr"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		rec.Inode = r.u64()
		rec.Set = r.u16()
		attrBytes := r.bytes()
		attr := &meta.Attr{}
		attr.Unmarshal(attrBytes)
		rec.Attr = attr
	case metaWALBinaryKindDone:
		rec.Op = "done"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
	case metaWALBinaryKindRename:
		rec.Op = "rename"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		rec.Inode = r.u64()
		rec.Parent = r.u64()
		rec.Name = r.string()
		rec.NewParent = r.u64()
		rec.NewName = r.string()
		rec.Flags = r.u32()
	case metaWALBinaryKindUnlink:
		rec.Op = "unlink"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		rec.Inode = r.u64()
		rec.Parent = r.u64()
		rec.Name = r.string()
	case metaWALBinaryKindLink:
		rec.Op = "link"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		rec.Inode = r.u64()
		rec.Parent = r.u64()
		rec.Name = r.string()
	case metaWALBinaryKindTinyFileTxn:
		rec.Op = "tiny_file_txn"
		rec.Seq = r.u64()
		rec.RecordedAt = r.i64()
		nseq := r.u32()
		if nseq > 1024 {
			return nil, fmt.Errorf("too many superseded seqs: %d", nseq)
		}
		rec.Supersedes = make([]uint64, nseq)
		for i := range rec.Supersedes {
			rec.Supersedes[i] = r.u64()
		}
		rec.Inode = r.u64()
		rec.Parent = r.u64()
		rec.Typ = r.u8()
		rec.Mode = r.u16()
		rec.Cumask = r.u16()
		rec.Rdev = r.u32()
		rec.Uid = r.u32()
		rec.Name = r.string()
		rec.Path = r.string()
		ngids := r.u32()
		if ngids > 1024 {
			return nil, fmt.Errorf("too many gids: %d", ngids)
		}
		rec.Gids = make([]uint32, ngids)
		for i := range rec.Gids {
			rec.Gids[i] = r.u32()
		}
		attrBytes := r.bytes()
		attr := &meta.Attr{}
		attr.Unmarshal(attrBytes)
		rec.Attr = attr
		rec.Indx = r.u32()
		rec.Off = r.u32()
		rec.Slice = &meta.Slice{
			Id:   r.u64(),
			Size: r.u32(),
			Off:  r.u32(),
			Len:  r.u32(),
		}
		rec.MtimeUnix = r.i64()
		rec.MtimeNsec = r.u32()
		rec.Payload = r.bytes()
		rec.Set = r.u16()
		if r.u8() != 0 {
			finalAttrBytes := r.bytes()
			finalAttr := &meta.Attr{}
			finalAttr.Unmarshal(finalAttrBytes)
			rec.FinalAttr = finalAttr
		}
	default:
		return nil, fmt.Errorf("unknown kind %d", kind)
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.off != len(r.data) {
		return nil, fmt.Errorf("trailing bytes: %d", len(r.data)-r.off)
	}
	return rec, nil
}

type metaWALBinaryReader struct {
	data []byte
	off  int
	err  error
}

func (r *metaWALBinaryReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || r.off+n > len(r.data) {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	out := r.data[r.off : r.off+n]
	r.off += n
	return out
}

func (r *metaWALBinaryReader) u8() uint8 {
	b := r.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}

func (r *metaWALBinaryReader) u16() uint16 {
	b := r.take(2)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint16(b)
}

func (r *metaWALBinaryReader) u32() uint32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(b)
}

func (r *metaWALBinaryReader) u64() uint64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}

func (r *metaWALBinaryReader) i64() int64 {
	return int64(r.u64())
}

func (r *metaWALBinaryReader) bytes() []byte {
	n := r.u32()
	if n > 64<<20 {
		r.err = fmt.Errorf("binary field too large: %d", n)
		return nil
	}
	b := r.take(int(n))
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

func (r *metaWALBinaryReader) string() string {
	return string(r.bytes())
}

func appendWALU16(dst []byte, v uint16) []byte {
	var buf [2]byte
	binary.LittleEndian.PutUint16(buf[:], v)
	return append(dst, buf[:]...)
}

func appendWALU32(dst []byte, v uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], v)
	return append(dst, buf[:]...)
}

func appendWALU64(dst []byte, v uint64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return append(dst, buf[:]...)
}

func appendWALI64(dst []byte, v int64) []byte {
	return appendWALU64(dst, uint64(v))
}

func appendWALBytes(dst []byte, b []byte) []byte {
	dst = appendWALU32(dst, uint32(len(b)))
	return append(dst, b...)
}

func appendWALString(dst []byte, s string) []byte {
	return appendWALBytes(dst, []byte(s))
}

func (w *metaLocalWAL) replay(records []*metaWALRecord) error {
	for _, rec := range records {
		if err := w.applyRemote(rec); err != nil {
			return err
		}
		if err := w.appendDone(rec.Seq); err != nil {
			return err
		}
	}
	if len(records) > 0 {
		return w.syncRecords()
	}
	return nil
}

func (w *metaLocalWAL) appendRecord(rec *metaWALRecord, durable bool) error {
	start := time.Now()
	status := "ok"
	defer func() {
		metaWALAppendDuration.WithLabelValues(rec.Op, status).Observe(time.Since(start).Seconds())
		metaWALRecordsTotal.WithLabelValues(rec.Op, status).Inc()
	}()
	line, err := json.Marshal(rec)
	if err != nil {
		status = "error"
		return err
	}
	if err := w.writeRecordLine(append(line, '\n'), durable); err != nil {
		status = "error"
		return err
	}
	return nil
}

func (w *metaLocalWAL) writeRecordLine(line []byte, durable bool) error {
	w.fileMu.Lock()
	if _, err := w.file.Write(line); err != nil {
		w.fileMu.Unlock()
		return err
	}
	w.fileGen++
	target := w.fileGen
	w.fileMu.Unlock()
	if durable {
		return w.syncFileThrough(false, target)
	}
	return nil
}

func (w *metaLocalWAL) appendBinaryRecord(rec *metaWALRecord, durable bool) (bool, error) {
	frame, ok, err := encodeMetaWALBinaryFrame(rec)
	if !ok || err != nil {
		return ok, err
	}
	return true, w.writeBinaryFrame(frame, durable)
}

func encodeMetaWALBinaryFrame(rec *metaWALRecord) ([]byte, bool, error) {
	kind, payload, ok, err := encodeMetaWALBinaryRecord(rec)
	if !ok || err != nil {
		return nil, ok, err
	}
	frame := make([]byte, 16, 16+len(payload))
	binary.LittleEndian.PutUint32(frame[0:], metaWALBinaryMagic)
	binary.LittleEndian.PutUint16(frame[4:], metaWALBinaryVersion)
	binary.LittleEndian.PutUint16(frame[6:], kind)
	binary.LittleEndian.PutUint32(frame[8:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[12:], crc32.ChecksumIEEE(payload))
	frame = append(frame, payload...)
	return frame, true, nil
}

func (w *metaLocalWAL) writeBinaryFrame(frame []byte, durable bool) error {
	if w.binFile == nil {
		return fmt.Errorf("binary WAL file is not open")
	}
	w.fileMu.Lock()
	if _, err := w.binFile.Write(frame); err != nil {
		w.fileMu.Unlock()
		return err
	}
	w.binGen++
	target := w.binGen
	w.fileMu.Unlock()
	if durable {
		return w.syncFileThrough(true, target)
	}
	return nil
}

func (w *metaLocalWAL) syncFileThrough(binaryFile bool, target uint64) error {
	if target == 0 {
		return nil
	}
	w.syncMu.Lock()
	defer w.syncMu.Unlock()

	w.fileMu.Lock()
	f := w.file
	current := w.fileGen
	synced := w.fileSyncedGen
	if binaryFile {
		f = w.binFile
		current = w.binGen
		synced = w.binSyncedGen
	}
	if f == nil || synced >= target {
		w.fileMu.Unlock()
		return nil
	}
	w.fileMu.Unlock()

	syncFile := w.syncFile
	if syncFile == nil {
		syncFile = syncMetaWALFile
	}
	if err := syncFile(f); err != nil {
		return err
	}

	// Writes may finish while fdatasync is running. Only advance through the
	// generation observed before the syscall; later writes stay dirty for the
	// next background sync.
	w.fileMu.Lock()
	if binaryFile {
		if w.binSyncedGen < current {
			w.binSyncedGen = current
		}
	} else if w.fileSyncedGen < current {
		w.fileSyncedGen = current
	}
	w.fileMu.Unlock()
	return nil
}

func (w *metaLocalWAL) syncTargets() (fileGen, binGen uint64, dirty bool) {
	w.fileMu.Lock()
	defer w.fileMu.Unlock()
	fileGen = w.fileGen
	binGen = w.binGen
	dirty = fileGen > w.fileSyncedGen || binGen > w.binSyncedGen
	return
}

func (w *metaLocalWAL) syncRecords() error {
	start := time.Now()
	status := "ok"
	defer func() {
		metaWALSyncDuration.WithLabelValues("barrier", status).Observe(time.Since(start).Seconds())
	}()
	if err := w.flushDoneRecords(); err != nil {
		status = "error"
		return err
	}
	fileGen, binGen, _ := w.syncTargets()
	if err := w.syncFileThrough(false, fileGen); err != nil {
		status = "error"
		return err
	}
	if err := w.syncFileThrough(true, binGen); err != nil {
		status = "error"
		return err
	}
	w.maybeCheckpoint()
	return nil
}

func (w *metaLocalWAL) syncDirtyRecords(reason string) error {
	start := time.Now()
	status := "ok"
	defer func() {
		if status != "skip" {
			metaWALSyncDuration.WithLabelValues(reason, status).Observe(time.Since(start).Seconds())
		}
	}()
	if err := w.flushDoneRecords(); err != nil {
		status = "error"
		return err
	}
	fileGen, binGen, dirty := w.syncTargets()
	if !dirty {
		status = "skip"
		return nil
	}
	if err := w.syncFileThrough(false, fileGen); err != nil {
		status = "error"
		return err
	}
	if err := w.syncFileThrough(true, binGen); err != nil {
		status = "error"
		return err
	}
	w.maybeCheckpoint()
	return nil
}

func (w *metaLocalWAL) maybeCheckpoint() {
	jsonInfo, jsonErr := os.Stat(w.path)
	binInfo, binErr := os.Stat(metaWALBinaryPath(w.path))
	if jsonErr != nil || binErr != nil {
		return
	}
	total := jsonInfo.Size() + binInfo.Size()
	w.mu.Lock()
	idle := len(w.queue) == 0 && len(w.inflight) == 0
	w.mu.Unlock()
	if idle {
		if total < metaWALCheckpointIdleBytes {
			return
		}
	} else if total < w.checkpointAt.Load()+metaWALCheckpointGrowBytes {
		return
	}
	if err := w.checkpoint(); err != nil {
		logger.Warnf("meta-local-wal: checkpoint failed: %s", err)
		return
	}
	w.checkpointAt.Store(total)
}

func (w *metaLocalWAL) checkpoint() (err error) {
	if w == nil {
		return nil
	}
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	start := time.Now()
	status := "ok"
	defer func() {
		metaWALCheckpointDuration.WithLabelValues(status).Observe(time.Since(start).Seconds())
	}()

	if err = w.flushDoneRecords(); err != nil {
		status = "error"
		return err
	}
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.fileMu.Lock()
	defer w.fileMu.Unlock()

	live, _, _, _, err := readMetaWALLiveWithSizes(w.path)
	if err != nil {
		status = "error"
		return err
	}
	jsonTmp, jsonTmpPath, err := openMetaWALCheckpointFile(w.path)
	if err != nil {
		status = "error"
		return err
	}
	jsonOwned := true
	defer func() {
		if jsonOwned {
			_ = jsonTmp.Close()
			_ = os.Remove(jsonTmpPath)
		}
	}()
	binPath := metaWALBinaryPath(w.path)
	binTmp, binTmpPath, err := openMetaWALCheckpointFile(binPath)
	if err != nil {
		status = "error"
		return err
	}
	binOwned := true
	defer func() {
		if binOwned {
			_ = binTmp.Close()
			_ = os.Remove(binTmpPath)
		}
	}()

	for _, rec := range live {
		line, marshalErr := json.Marshal(rec)
		if marshalErr != nil {
			status = "error"
			return marshalErr
		}
		if _, err = jsonTmp.Write(append(line, '\n')); err != nil {
			status = "error"
			return err
		}
	}
	if err = jsonTmp.Sync(); err != nil {
		status = "error"
		return err
	}
	if err = binTmp.Sync(); err != nil {
		status = "error"
		return err
	}

	if err = os.Rename(jsonTmpPath, w.path); err != nil {
		status = "error"
		return err
	}
	jsonOwned = false
	oldJSON := w.file
	w.file = jsonTmp
	w.fileGen = 0
	w.fileSyncedGen = 0
	if closeErr := oldJSON.Close(); closeErr != nil {
		status = "error"
		err = closeErr
	}
	if syncErr := syncMetaWALDirectory(filepath.Dir(w.path)); syncErr != nil && err == nil {
		status = "error"
		err = syncErr
	}

	if renameErr := os.Rename(binTmpPath, binPath); renameErr != nil {
		status = "error"
		if err == nil {
			err = renameErr
		}
		return err
	}
	binOwned = false
	oldBinary := w.binFile
	w.binFile = binTmp
	w.binGen = 0
	w.binSyncedGen = 0
	if closeErr := oldBinary.Close(); closeErr != nil && err == nil {
		status = "error"
		err = closeErr
	}
	if syncErr := syncMetaWALDirectory(filepath.Dir(binPath)); syncErr != nil && err == nil {
		status = "error"
		err = syncErr
	}
	return err
}

func openMetaWALCheckpointFile(path string) (*os.File, string, error) {
	tmpPath := fmt.Sprintf("%s.checkpoint-%d", path, os.Getpid())
	_ = os.Remove(tmpPath)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	return f, tmpPath, err
}

func syncMetaWALDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (w *metaLocalWAL) appendOperation(rec *metaWALRecord) error {
	start := time.Now()
	if ok, err := w.appendBinaryRecord(rec, w.syncMode == metaWALSyncModeDurable); ok || err != nil {
		status := "ok"
		if err != nil {
			status = "error"
		}
		metaWALAppendDuration.WithLabelValues(rec.Op, status).Observe(time.Since(start).Seconds())
		metaWALRecordsTotal.WithLabelValues(rec.Op, status).Inc()
		return err
	}
	return w.appendRecord(rec, w.syncMode == metaWALSyncModeDurable)
}

func (w *metaLocalWAL) appendDone(seq uint64) error {
	// Done records only suppress replay. The operation record itself
	// was already durable before it was acknowledged to the kernel, and
	// all currently supported replay operations are idempotent. The next
	// sync cycle or explicit Flush barrier persists these markers without
	// making every worker completion contend on a WAL write and fdatasync.
	w.doneMu.Lock()
	w.donePending = append(w.donePending, seq)
	w.doneMu.Unlock()
	return nil
}

func (w *metaLocalWAL) flushDoneRecords() (err error) {
	w.doneMu.Lock()
	seqs := w.donePending
	w.donePending = nil
	w.doneMu.Unlock()
	if len(seqs) == 0 {
		return nil
	}

	start := time.Now()
	status := "ok"
	defer func() {
		metaWALAppendDuration.WithLabelValues("done_batch", status).Observe(time.Since(start).Seconds())
		metaWALRecordsTotal.WithLabelValues("done", status).Add(float64(len(seqs)))
		if err != nil {
			w.doneMu.Lock()
			w.donePending = append(seqs, w.donePending...)
			w.doneMu.Unlock()
		}
	}()

	now := time.Now().UnixNano()
	frames := make([]byte, 0, len(seqs)*32)
	for _, seq := range seqs {
		frame, ok, encodeErr := encodeMetaWALBinaryFrame(&metaWALRecord{Op: "done", Seq: seq, RecordedAt: now})
		if encodeErr != nil || !ok {
			status = "error"
			if encodeErr != nil {
				return encodeErr
			}
			return fmt.Errorf("binary done WAL encoding is unavailable")
		}
		frames = append(frames, frame...)
	}
	if err = w.writeBinaryFrame(frames, false); err != nil {
		status = "error"
		return err
	}
	return nil
}

func (w *metaLocalWAL) syncWorker() {
	timer := time.NewTimer(metaWALAsyncSyncInterval)
	defer func() {
		timer.Stop()
		close(w.syncDone)
	}()
	for {
		select {
		case <-timer.C:
			if err := w.syncDirtyRecords("background"); err != nil {
				logger.Warnf("meta-local-wal: background sync failed: %s", err)
			}
			timer.Reset(metaWALAsyncSyncInterval)
		case <-w.syncStop:
			if err := w.syncDirtyRecords("close"); err != nil {
				logger.Warnf("meta-local-wal: close sync failed: %s", err)
			}
			return
		}
	}
}

func (w *metaLocalWAL) stopSyncWorker() {
	if w.syncStop == nil {
		return
	}
	w.syncOnce.Do(func() {
		close(w.syncStop)
		<-w.syncDone
	})
}

func (w *metaLocalWAL) worker() {
	for {
		w.mu.Lock()
		var batch []*metaWALRecord
		tinyFileBatchWaited := false
		for len(batch) == 0 {
			for len(w.queue) == 0 && !w.closed {
				w.cond.Wait()
			}
			if len(w.queue) == 0 && w.closed {
				w.mu.Unlock()
				return
			}
			idx := w.nextDispatchIndexLocked()
			if idx < 0 {
				w.cond.Wait()
				continue
			}
			rec := w.queue[idx]
			if idx == 0 && rec != nil && rec.Op == "rename" {
				if b := w.nextRenameBatchLocked(idx); len(b) > 1 {
					batch = b
					break
				}
			}
			if rec != nil && rec.Op == "unlink" {
				if b := w.nextUnlinkBatchLocked(idx); len(b) > 1 {
					batch = b
					break
				}
			}
			if rec != nil && rec.Op == "mknod" {
				if b := w.nextTinyFileTxnBatchLocked(idx); len(b) > 1 {
					batch = b
					break
				}
				if metaWALTinyFileCoalesce > 0 && w.shouldWaitTinyFileTxnLocked(idx) {
					w.cond.Wait()
					continue
				}
				if b := w.nextMknodBatchLocked(idx); len(b) > 1 {
					batch = b
					break
				}
				if metaWALMknodCoalesce > 0 {
					if w.mknodCoalescing {
						w.cond.Wait()
						continue
					}
					w.mknodCoalescing = true
					w.mu.Unlock()
					time.Sleep(metaWALMknodCoalesce)
					w.mu.Lock()
					w.mknodCoalescing = false
					w.cond.Broadcast()
					if len(w.queue) == 0 {
						continue
					}
					idx = w.nextDispatchIndexLocked()
					if idx < 0 {
						continue
					}
					rec = w.queue[idx]
					if rec != nil && rec.Op == "mknod" {
						if b := w.nextMknodBatchLocked(idx); len(b) > 1 {
							batch = b
							break
						}
					}
					batch = []*metaWALRecord{rec}
					break
				}
			}
			if rec != nil && rec.Op == "tiny_file_txn" {
				if b := w.nextTinyFileTxnRecordBatchLocked(idx); len(b) > 1 {
					batch = b
					break
				}
				if metaWALTinyFileBatchWait > 0 && !tinyFileBatchWaited {
					if w.tinyFileCoalescing {
						w.cond.Wait()
						continue
					}
					w.tinyFileCoalescing = true
					w.mu.Unlock()
					time.Sleep(metaWALTinyFileBatchWait)
					w.mu.Lock()
					w.tinyFileCoalescing = false
					tinyFileBatchWaited = true
					w.cond.Broadcast()
					continue
				}
			}
			if rec != nil && rec.Op == "write_inline" {
				if b := w.nextInlineWriteBatchLocked(idx); len(b) > 1 {
					batch = b
					break
				}
			}
			if rec != nil && rec.Op == "setattr" {
				if b := w.nextSetAttrBatchAtLocked(idx); len(b) > 1 {
					batch = b
					break
				}
				if metaWALSetAttrCoalesce > 0 {
					if w.setAttrCoalescing {
						w.cond.Wait()
						continue
					}
					w.setAttrCoalescing = true
					w.mu.Unlock()
					time.Sleep(metaWALSetAttrCoalesce)
					w.mu.Lock()
					w.setAttrCoalescing = false
					w.cond.Broadcast()
					if len(w.queue) == 0 {
						continue
					}
					idx = w.nextDispatchIndexLocked()
					if idx < 0 {
						continue
					}
					rec = w.queue[idx]
					if rec != nil && rec.Op == "setattr" {
						if b := w.nextSetAttrBatchAtLocked(idx); len(b) > 1 {
							batch = b
							break
						}
					}
					batch = []*metaWALRecord{rec}
					break
				}
				batch = []*metaWALRecord{rec}
				break
			}
			if idx == 0 {
				if b := w.nextSetAttrBatchLocked(); len(b) > 1 {
					batch = b
					break
				}
			}
			batch = []*metaWALRecord{rec}
		}
		w.markInflightLocked(batch)
		w.mu.Unlock()

		if len(batch) == 1 && batch[0] != nil && batch[0].Op == "setattr" {
			w.commitSetAttrBatch(batch)
			continue
		}
		if len(batch) > 1 {
			switch batch[0].Op {
			case "mknod":
				if isTinyFileTxnBatch(batch) {
					w.commitTinyFileTxn(batch)
				} else {
					w.commitMknodBatch(batch)
				}
			case "tiny_file_txn":
				w.commitTinyFileTxn(batch)
			case "rename":
				w.commitRenameBatch(batch)
			case "unlink":
				w.commitUnlinkBatch(batch)
			case "write_inline":
				w.commitInlineWriteBatch(batch)
			case "setattr":
				w.commitSetAttrBatch(batch)
			default:
				w.commitSetAttrBatch(batch)
			}
			continue
		}

		rec := batch[0]
		commitStart := time.Now()
		err := w.applyRemote(rec)
		if err == nil {
			w.afterRemoteCommit(rec)
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					break
				}
			}
		}
		if err != nil {
			metaWALCommitDuration.WithLabelValues(rec.Op, "error").Observe(time.Since(commitStart).Seconds())
		} else {
			metaWALCommitDuration.WithLabelValues(rec.Op, "ok").Observe(time.Since(commitStart).Seconds())
		}

		w.mu.Lock()
		w.clearInflightLocked(batch)
		if err != nil {
			w.lastErr = err
			w.setRetryLocked(rec.Seq)
			w.mu.Unlock()
			logger.Warnf("meta-local-wal: commit seq=%d op=%s failed: %s; retrying", rec.Seq, rec.Op, err)
			continue
		}
		w.lastErr = nil
		w.clearRetryLocked(rec.Seq)
		w.removeQueueRecordLocked(rec)
		w.clearDirtyAttrAfterCommitLocked(rec)
		w.cond.Broadcast()
		w.mu.Unlock()
	}
}

func (w *metaLocalWAL) nextDispatchIndexLocked() int {
	if w.retrySeq != 0 {
		retryIdx := -1
		var retryRec *metaWALRecord
		for i, rec := range w.queue {
			if rec != nil && rec.Seq == w.retrySeq {
				retryIdx = i
				retryRec = rec
				break
			}
		}
		if retryRec == nil {
			w.retrySeq = 0
			w.retryAt = time.Time{}
		} else {
			if !time.Now().Before(w.retryAt) && !w.recordInflightLocked(retryRec) &&
				!w.recordHeldForTinyFileLocked(retryRec) && !w.recordBlockedLocked(retryIdx) {
				return retryIdx
			}
			// A failed record only orders operations in its dependency domain.
			// Dispatch an earlier prerequisite or a later unrelated create while
			// the retry deadline is pending.
			for i, rec := range w.queue {
				if i == retryIdx || rec == nil || w.recordInflightLocked(rec) ||
					w.recordHeldForTinyFileLocked(rec) || w.recordBlockedLocked(i) {
					continue
				}
				if i > 0 && !canBypassWALHead(rec) {
					continue
				}
				if i > retryIdx && walRecordsConflict(retryRec, rec) {
					continue
				}
				return i
			}
			return -1
		}
	}
	for i := 1; i < len(w.queue); i++ {
		rec := w.queue[i]
		if !canBypassWALHead(rec) || w.recordInflightLocked(rec) || w.recordHeldForTinyFileLocked(rec) || w.recordBlockedLocked(i) {
			continue
		}
		return i
	}
	if len(w.queue) == 0 || w.recordInflightLocked(w.queue[0]) || w.recordHeldForTinyFileLocked(w.queue[0]) || w.recordBlockedLocked(0) {
		return -1
	}
	return 0
}

func (w *metaLocalWAL) setRetryLocked(seq uint64) {
	if seq == 0 {
		return
	}
	w.retrySeq = seq
	w.retryAt = time.Now().Add(100 * time.Millisecond)
	retryAt := w.retryAt
	time.AfterFunc(time.Until(retryAt), func() {
		w.mu.Lock()
		if w.retrySeq == seq && w.retryAt.Equal(retryAt) {
			w.cond.Broadcast()
		}
		w.mu.Unlock()
	})
}

func (w *metaLocalWAL) clearRetryLocked(seq uint64) {
	if w.retrySeq != seq {
		return
	}
	w.retrySeq = 0
	w.retryAt = time.Time{}
}

func (w *metaLocalWAL) recordHeldForTinyFileLocked(rec *metaWALRecord) bool {
	if rec == nil || rec.Op != "mknod" || rec.Inode == 0 {
		return false
	}
	seq, ok := w.tinyFileHolds[meta.Ino(rec.Inode)]
	return ok && seq == rec.Seq
}

func canBypassWALHead(rec *metaWALRecord) bool {
	if rec == nil {
		return false
	}
	return rec.Op == "mknod" || rec.Op == "write_inline" || rec.Op == "tiny_file_txn"
}

func (w *metaLocalWAL) recordBlockedLocked(idx int) bool {
	if idx < 0 || idx >= len(w.queue) {
		return true
	}
	rec := w.queue[idx]
	for i := 0; i < idx; i++ {
		prev := w.queue[i]
		if prev != nil && walRecordsConflict(prev, rec) {
			return true
		}
	}
	for _, in := range w.inflight {
		if in != rec && walRecordsConflict(in, rec) {
			return true
		}
	}
	return false
}

func walRecordsConflict(a, b *metaWALRecord) bool {
	if a == nil || b == nil {
		return false
	}
	aInodes := walRecordInodes(a)
	bInodes := walRecordInodes(b)
	aParents := walRecordParents(a)
	bParents := walRecordParents(b)
	return walRecordIDsOverlap(aInodes, bInodes) ||
		walRecordIDsOverlap(aParents, bParents) ||
		walRecordIDsOverlap(aInodes, bParents) ||
		walRecordIDsOverlap(aParents, bInodes)
}

func walRecordIDsOverlap(a, b []uint64) bool {
	for _, av := range a {
		if av == 0 {
			continue
		}
		for _, bv := range b {
			if av == bv {
				return true
			}
		}
	}
	return false
}

func walRecordInodes(rec *metaWALRecord) []uint64 {
	if rec == nil || rec.Inode == 0 {
		return nil
	}
	return []uint64{rec.Inode}
}

func walRecordParents(rec *metaWALRecord) []uint64 {
	if rec == nil {
		return nil
	}
	switch rec.Op {
	case "mknod", "unlink", "link", "tiny_file_txn":
		if rec.Parent != 0 {
			return []uint64{rec.Parent}
		}
	case "rename":
		switch {
		case rec.Parent != 0 && rec.NewParent != 0 && rec.Parent != rec.NewParent:
			return []uint64{rec.Parent, rec.NewParent}
		case rec.Parent != 0:
			return []uint64{rec.Parent}
		case rec.NewParent != 0:
			return []uint64{rec.NewParent}
		}
	}
	return nil
}

func (w *metaLocalWAL) markInflightLocked(records []*metaWALRecord) {
	if w.inflight == nil {
		w.inflight = make(map[uint64]*metaWALRecord)
	}
	for _, rec := range records {
		for _, seq := range rec.doneSequences() {
			w.inflight[seq] = rec
		}
	}
}

func (w *metaLocalWAL) clearInflightLocked(records []*metaWALRecord) {
	for _, rec := range records {
		for _, seq := range rec.doneSequences() {
			delete(w.inflight, seq)
		}
	}
}

func (w *metaLocalWAL) recordInflightLocked(rec *metaWALRecord) bool {
	if rec == nil {
		return false
	}
	for _, seq := range rec.doneSequences() {
		if w.inflight[seq] != nil {
			return true
		}
	}
	return false
}

func (w *metaLocalWAL) removeQueueRecordLocked(rec *metaWALRecord) {
	for i, pending := range w.queue {
		if pending == rec || pending != nil && rec != nil && pending.Seq == rec.Seq {
			for _, seq := range rec.doneSequences() {
				delete(w.tinyFileWaited, seq)
				delete(w.tinyFileReadyAt, seq)
			}
			copy(w.queue[i:], w.queue[i+1:])
			w.queue[len(w.queue)-1] = nil
			w.queue = w.queue[:len(w.queue)-1]
			return
		}
	}
}

func (w *metaLocalWAL) nextSetAttrBatchLocked() []*metaWALRecord {
	return w.nextSetAttrBatchAtLocked(0)
}

func (w *metaLocalWAL) nextSetAttrBatchAtLocked(start int) []*metaWALRecord {
	if start < 0 || start >= len(w.queue) || len(w.queue)-start < 2 {
		return nil
	}
	first := w.queue[start]
	if w.recordInflightLocked(first) || !canBatchSetAttrRecord(first) || w.recordBlockedLocked(start) {
		return nil
	}
	batch := make([]*metaWALRecord, 0, metaWALMaxSetAttrBatch)
	for i := start; i < len(w.queue) && len(batch) < metaWALMaxSetAttrBatch; i++ {
		rec := w.queue[i]
		if w.recordInflightLocked(rec) || !canBatchSetAttrRecord(rec) || w.recordBlockedBeforeLocked(i, start) {
			break
		}
		batch = append(batch, rec)
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func canBatchSetAttrRecord(rec *metaWALRecord) bool {
	if rec == nil || rec.Op != "setattr" || rec.Attr == nil {
		return false
	}
	const supported = meta.SetAttrMode | meta.SetAttrAtime | meta.SetAttrMtime | meta.SetAttrCtime
	return rec.Set != 0 && rec.Set&^supported == 0
}

func (w *metaLocalWAL) shouldWaitTinyFileTxnLocked(start int) bool {
	if start < 0 || start >= len(w.queue) {
		return false
	}
	rec := w.queue[start]
	if !canStartTinyFileTxn(rec) || w.tinyFileWaited[rec.Seq] || w.recordInflightLocked(rec) || w.recordBlockedLocked(start) {
		return false
	}
	now := time.Now()
	readyAt, ok := w.tinyFileReadyAt[rec.Seq]
	if !ok {
		readyAt = now.Add(metaWALTinyFileCoalesce)
		if w.tinyFileReadyAt == nil {
			w.tinyFileReadyAt = make(map[uint64]time.Time)
		}
		w.tinyFileReadyAt[rec.Seq] = readyAt
		w.scheduleTinyFileReadyWakeLocked(rec.Seq, readyAt)
	}
	if now.Before(readyAt) {
		return true
	}
	w.tinyFileWaited[rec.Seq] = true
	delete(w.tinyFileReadyAt, rec.Seq)
	return false
}

func (w *metaLocalWAL) scheduleTinyFileReadyWakeLocked(seq uint64, readyAt time.Time) {
	delay := time.Until(readyAt)
	if delay < 0 {
		delay = 0
	}
	time.AfterFunc(delay, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if !w.queueHasSeqLocked(seq) {
			delete(w.tinyFileReadyAt, seq)
			delete(w.tinyFileWaited, seq)
			return
		}
		w.tinyFileWaited[seq] = true
		delete(w.tinyFileReadyAt, seq)
		w.cond.Broadcast()
	})
}

func (w *metaLocalWAL) queueHasSeqLocked(seq uint64) bool {
	for _, rec := range w.queue {
		if rec == nil {
			continue
		}
		for _, doneSeq := range rec.doneSequences() {
			if doneSeq == seq {
				return true
			}
		}
	}
	return false
}

func (w *metaLocalWAL) nextTinyFileTxnLocked(start int) []*metaWALRecord {
	batch, _ := w.nextTinyFileTxnAtLocked(start, -1)
	return batch
}

func (w *metaLocalWAL) nextTinyFileTxnBatchLocked(start int) []*metaWALRecord {
	batch := make([]*metaWALRecord, 0, metaWALMaxTinyFileBatch*3)
	idx := start
	for len(batch) < metaWALMaxTinyFileBatch*3 {
		blockBefore := -1
		if len(batch) > 0 {
			blockBefore = start
		}
		txn, next := w.nextTinyFileTxnAtLocked(idx, blockBefore)
		if len(txn) < 2 {
			break
		}
		batch = append(batch, txn...)
		idx = next
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func (w *metaLocalWAL) nextTinyFileTxnRecordBatchLocked(start int) []*metaWALRecord {
	if start < 0 || start >= len(w.queue) || len(w.queue)-start < 2 {
		return nil
	}
	first := w.queue[start]
	if w.recordInflightLocked(first) || !canTinyFileTxnRecord(first) || w.recordBlockedLocked(start) {
		return nil
	}
	batch := make([]*metaWALRecord, 0, metaWALMaxTinyFileBatch)
	for i := start; i < len(w.queue) && len(batch) < metaWALMaxTinyFileBatch; i++ {
		rec := w.queue[i]
		if w.recordInflightLocked(rec) || !canTinyFileTxnRecord(rec) || w.recordBlockedBeforeLocked(i, start) {
			break
		}
		batch = append(batch, rec)
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func (w *metaLocalWAL) nextTinyFileTxnAtLocked(start int, blockBefore int) ([]*metaWALRecord, int) {
	if start < 0 || start >= len(w.queue) || len(w.queue)-start < 2 {
		return nil, start
	}
	mknod := w.queue[start]
	blocked := w.recordBlockedLocked(start)
	if blockBefore >= 0 {
		blocked = w.recordBlockedBeforeLocked(start, blockBefore)
	}
	if !canStartTinyFileTxn(mknod) || w.recordInflightLocked(mknod) || blocked {
		return nil, start
	}
	writeIdx := start + 1
	if writeIdx >= len(w.queue) {
		return nil, start
	}
	write := w.queue[writeIdx]
	if !canTinyFileTxnWrite(mknod, write) || w.recordInflightLocked(write) {
		return nil, start
	}
	batch := []*metaWALRecord{mknod, write}
	next := writeIdx + 1
	if attrIdx := writeIdx + 1; attrIdx < len(w.queue) {
		setattr := w.queue[attrIdx]
		if canTinyFileTxnSetAttr(mknod, setattr) && !w.recordInflightLocked(setattr) {
			batch = append(batch, setattr)
			next = attrIdx + 1
		}
	}
	return batch, next
}

func isTinyFileTxnBatch(batch []*metaWALRecord) bool {
	return len(batch) > 0 && (canTinyFileTxnRecord(batch[0]) || len(batch) >= 2 && canStartTinyFileTxn(batch[0]) && canTinyFileTxnWrite(batch[0], batch[1]))
}

func canStartTinyFileTxn(rec *metaWALRecord) bool {
	return canBatchFileMknodRecord(rec)
}

func canTinyFileTxnWrite(mknod, write *metaWALRecord) bool {
	return mknod != nil && write != nil &&
		write.Op == "write_inline" &&
		write.Inode == mknod.Inode &&
		write.Slice != nil &&
		write.Slice.Len > 0 &&
		len(write.Payload) >= int(write.Slice.Len) &&
		meta.IsInlineSliceID(write.Slice.Id) &&
		write.Indx == 0 &&
		write.Off == 0 &&
		write.Slice.Off == 0
}

func canTinyFileTxnSetAttr(mknod, setattr *metaWALRecord) bool {
	if mknod == nil || setattr == nil || setattr.Op != "setattr" || setattr.Attr == nil || setattr.Inode != mknod.Inode {
		return false
	}
	const supported = meta.SetAttrMode | meta.SetAttrUID | meta.SetAttrGID | meta.SetAttrAtime | meta.SetAttrMtime | meta.SetAttrCtime
	return setattr.Set != 0 && setattr.Set&^supported == 0
}

func canTinyFileTxnRecord(rec *metaWALRecord) bool {
	return rec != nil &&
		rec.Op == "tiny_file_txn" &&
		rec.Attr != nil &&
		rec.Inode != 0 &&
		rec.Parent != 0 &&
		rec.Name != "" &&
		rec.Typ == meta.TypeFile &&
		rec.Rdev == 0 &&
		rec.Path == "" &&
		rec.Slice != nil &&
		rec.Slice.Len > 0 &&
		len(rec.Payload) >= int(rec.Slice.Len) &&
		meta.IsInlineSliceID(rec.Slice.Id) &&
		rec.Indx == 0 &&
		rec.Off == 0 &&
		rec.Slice.Off == 0 &&
		(rec.Set == 0 || rec.FinalAttr != nil)
}

func canTinyFileTxnRecordSetAttr(txn *metaWALRecord, set uint16, attr *meta.Attr) bool {
	if !canTinyFileTxnRecord(txn) || attr == nil {
		return false
	}
	const supported = meta.SetAttrMode | meta.SetAttrUID | meta.SetAttrGID | meta.SetAttrAtime | meta.SetAttrMtime | meta.SetAttrCtime
	return set != 0 && set&^supported == 0
}

func (w *metaLocalWAL) nextInlineWriteBatchLocked(start int) []*metaWALRecord {
	if start < 0 || start >= len(w.queue) || len(w.queue)-start < 2 {
		return nil
	}
	first := w.queue[start]
	if w.recordInflightLocked(first) || !canBatchInlineWriteRecord(first) || w.recordBlockedLocked(start) {
		return nil
	}
	batch := make([]*metaWALRecord, 0, metaWALMaxInlineWriteBatch)
	for i := start; i < len(w.queue) && len(batch) < metaWALMaxInlineWriteBatch; i++ {
		rec := w.queue[i]
		if w.recordInflightLocked(rec) || !canBatchInlineWriteRecord(rec) || w.recordBlockedBeforeLocked(i, start) {
			break
		}
		batch = append(batch, rec)
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func canBatchInlineWriteRecord(rec *metaWALRecord) bool {
	return rec != nil &&
		rec.Op == "write_inline" &&
		rec.Inode != 0 &&
		rec.Slice != nil &&
		rec.Slice.Len > 0 &&
		meta.IsInlineSliceID(rec.Slice.Id) &&
		len(rec.Payload) >= int(rec.Slice.Len)
}

func (w *metaLocalWAL) nextMknodBatchLocked(start int) []*metaWALRecord {
	if start < 0 || start >= len(w.queue) || len(w.queue)-start < 2 {
		return nil
	}
	first := w.queue[start]
	if w.recordInflightLocked(first) || w.recordHeldForTinyFileLocked(first) || !canBatchMknodRecord(first) || w.recordBlockedLocked(start) {
		return nil
	}
	batch := make([]*metaWALRecord, 0, metaWALMaxMknodBatch)
	for i := start; i < len(w.queue) && len(batch) < metaWALMaxMknodBatch; i++ {
		rec := w.queue[i]
		if w.recordInflightLocked(rec) || w.recordHeldForTinyFileLocked(rec) || !canBatchMknodRecord(rec) || w.recordBlockedBeforeLocked(i, start) {
			break
		}
		batch = append(batch, rec)
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func (w *metaLocalWAL) recordBlockedBeforeLocked(idx, stop int) bool {
	if idx < 0 || idx >= len(w.queue) || stop < 0 || stop > idx {
		return true
	}
	rec := w.queue[idx]
	for i := 0; i < stop; i++ {
		prev := w.queue[i]
		if prev != nil && walRecordsConflict(prev, rec) {
			return true
		}
	}
	for _, in := range w.inflight {
		if in != rec && walRecordsConflict(in, rec) {
			return true
		}
	}
	return false
}

func canBatchMknodRecord(rec *metaWALRecord) bool {
	return canBatchFileMknodRecord(rec) || canBatchDirMknodRecord(rec)
}

func canBatchFileMknodRecord(rec *metaWALRecord) bool {
	return rec != nil && rec.Op == "mknod" && rec.Attr != nil &&
		rec.Inode != 0 && rec.Parent != 0 && rec.Name != "" &&
		rec.Typ == meta.TypeFile && rec.Rdev == 0 && rec.Path == ""
}

func canBatchDirMknodRecord(rec *metaWALRecord) bool {
	return rec != nil && rec.Op == "mknod" && rec.Attr != nil &&
		rec.Inode != 0 && rec.Parent != 0 && rec.Name != "" &&
		rec.Typ == meta.TypeDirectory && rec.Rdev == 0 && rec.Path == ""
}

func (w *metaLocalWAL) nextUnlinkBatchLocked(start int) []*metaWALRecord {
	if start < 0 || start >= len(w.queue) || len(w.queue)-start < 2 {
		return nil
	}
	first := w.queue[start]
	if w.recordInflightLocked(first) || !canBatchUnlinkRecord(first) || w.recordBlockedLocked(start) {
		return nil
	}
	batch := make([]*metaWALRecord, 0, metaWALMaxUnlinkBatch)
	for i := start; i < len(w.queue) && len(batch) < metaWALMaxUnlinkBatch; i++ {
		rec := w.queue[i]
		if w.recordInflightLocked(rec) || !canBatchUnlinkRecord(rec) || rec.Parent != first.Parent || w.recordBlockedBeforeLocked(i, start) {
			break
		}
		batch = append(batch, rec)
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func canBatchUnlinkRecord(rec *metaWALRecord) bool {
	return rec != nil && rec.Op == "unlink" &&
		rec.Inode != 0 && rec.Parent != 0 && rec.Name != ""
}

func (w *metaLocalWAL) nextRenameBatchLocked(start int) []*metaWALRecord {
	if start != 0 || len(w.queue) < 2 {
		return nil
	}
	first := w.queue[start]
	if w.recordInflightLocked(first) || !canBatchRenameRecord(first) {
		return nil
	}
	batch := make([]*metaWALRecord, 0, metaWALMaxRenameBatch)
	for i := start; i < len(w.queue) && len(batch) < metaWALMaxRenameBatch; i++ {
		rec := w.queue[i]
		if w.recordInflightLocked(rec) || !canBatchRenameRecord(rec) {
			break
		}
		batch = append(batch, rec)
	}
	if len(batch) < 2 {
		return nil
	}
	return batch
}

func canBatchRenameRecord(rec *metaWALRecord) bool {
	return rec != nil && rec.Op == "rename" &&
		rec.Parent != 0 && rec.NewParent != 0 &&
		rec.Name != "" && rec.NewName != "" &&
		rec.Parent == rec.NewParent &&
		(rec.Flags == 0 || rec.Flags == meta.RenameNoReplace)
}

func (w *metaLocalWAL) commitRenameBatch(batch []*metaWALRecord) {
	commitStart := time.Now()
	committed, err := w.applyRenameBatch(batch)
	if err == nil {
		for _, rec := range batch[:committed] {
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					committed = 0
					break
				}
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		metaWALCommitDuration.WithLabelValues("rename_batch", "error").Observe(time.Since(commitStart).Seconds())
	} else {
		metaWALCommitDuration.WithLabelValues("rename_batch", "ok").Observe(time.Since(commitStart).Seconds())
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if committed > len(batch) {
		committed = len(batch)
	}
	done := append([]*metaWALRecord(nil), batch[:committed]...)
	w.clearInflightLocked(batch)
	for _, rec := range done {
		w.removeQueueRecordLocked(rec)
	}
	if err != nil {
		w.lastErr = err
		if committed < len(batch) {
			w.setRetryLocked(batch[committed].Seq)
		}
		if committed == 0 {
			logger.Warnf("meta-local-wal: commit rename batch failed: %s; retrying", err)
		}
	} else {
		w.lastErr = nil
		for _, rec := range done {
			w.clearRetryLocked(rec.Seq)
		}
	}
	w.cond.Broadcast()
}

func (w *metaLocalWAL) applyRenameBatch(records []*metaWALRecord) (int, error) {
	committer, ok := w.m.(renameBatchMeta)
	if !ok {
		return w.applyRenameBatchSerial(records)
	}
	entries := make([]meta.RenameBatchEntry, len(records))
	for i, rec := range records {
		entries[i] = meta.RenameBatchEntry{
			Parent:    meta.Ino(rec.Parent),
			Name:      rec.Name,
			NewParent: meta.Ino(rec.NewParent),
			NewName:   rec.NewName,
			Flags:     rec.Flags,
		}
	}
	committed, st := committer.RenameBatch(meta.Background(), entries)
	if committed < 0 {
		committed = 0
	}
	if committed > len(records) {
		committed = len(records)
	}
	if st != 0 && committed < len(records) {
		if err := w.applyRemote(records[committed]); err != nil {
			return committed, err
		}
		return committed + 1, nil
	}
	if st != 0 {
		return committed, fmt.Errorf("rename batch committed=%d/%d: %s", committed, len(records), st)
	}
	return committed, nil
}

func (w *metaLocalWAL) applyRenameBatchSerial(records []*metaWALRecord) (int, error) {
	for i, rec := range records {
		if err := w.applyRemote(rec); err != nil {
			return i, err
		}
	}
	return len(records), nil
}

func (w *metaLocalWAL) commitUnlinkBatch(batch []*metaWALRecord) {
	commitStart := time.Now()
	committed, err := w.applyUnlinkBatch(batch)
	if err == nil {
		for _, rec := range batch[:committed] {
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					committed = 0
					break
				}
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		metaWALCommitDuration.WithLabelValues("unlink_batch", "error").Observe(time.Since(commitStart).Seconds())
	} else {
		metaWALCommitDuration.WithLabelValues("unlink_batch", "ok").Observe(time.Since(commitStart).Seconds())
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if committed > len(batch) {
		committed = len(batch)
	}
	done := append([]*metaWALRecord(nil), batch[:committed]...)
	w.clearInflightLocked(batch)
	for _, rec := range done {
		w.removeQueueRecordLocked(rec)
	}
	if err != nil {
		w.lastErr = err
		if committed < len(batch) {
			w.setRetryLocked(batch[committed].Seq)
		}
		if committed == 0 {
			logger.Warnf("meta-local-wal: commit unlink batch failed: %s; retrying", err)
		}
	} else {
		w.lastErr = nil
		for _, rec := range done {
			w.clearRetryLocked(rec.Seq)
		}
	}
	w.cond.Broadcast()
}

func (w *metaLocalWAL) applyUnlinkBatch(records []*metaWALRecord) (int, error) {
	if len(records) == 0 {
		return 0, nil
	}
	parent := meta.Ino(records[0].Parent)
	entries := make([]*meta.Entry, len(records))
	for i, rec := range records {
		if !canBatchUnlinkRecord(rec) || meta.Ino(rec.Parent) != parent {
			return i, fmt.Errorf("invalid unlink batch record at index %d", i)
		}
		entries[i] = &meta.Entry{
			Inode: meta.Ino(rec.Inode),
			Name:  []byte(rec.Name),
			Attr:  &meta.Attr{Typ: meta.TypeFile},
		}
	}
	if st := w.m.BatchUnlink(meta.Background(), parent, entries, nil, false); st == 0 {
		return len(records), nil
	} else if err := w.applyRemote(records[0]); err != nil {
		return 0, fmt.Errorf("unlink batch parent=%d count=%d: %s; fallback: %w", parent, len(records), st, err)
	}
	return 1, nil
}

func (w *metaLocalWAL) commitTinyFileTxn(batch []*metaWALRecord) {
	commitStart := time.Now()
	committed, err := w.applyTinyFileTxn(batch)
	if err == nil {
		for _, rec := range batch[:committed] {
			w.afterRemoteCommit(rec)
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					committed = 0
					break
				}
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		metaWALCommitDuration.WithLabelValues("tiny_file_txn", "error").Observe(time.Since(commitStart).Seconds())
	} else {
		metaWALCommitDuration.WithLabelValues("tiny_file_txn", "ok").Observe(time.Since(commitStart).Seconds())
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if committed > len(batch) {
		committed = len(batch)
	}
	done := append([]*metaWALRecord(nil), batch[:committed]...)
	w.clearInflightLocked(batch)
	if err != nil {
		w.lastErr = err
		if committed < len(batch) {
			w.setRetryLocked(batch[committed].Seq)
		}
		logger.Warnf("meta-local-wal: commit tiny-file txn failed: %s; retrying", err)
		w.cond.Broadcast()
		return
	}
	w.lastErr = nil
	for _, rec := range done {
		w.clearRetryLocked(rec.Seq)
		delete(w.tinyFileWaited, rec.Seq)
		w.removeQueueRecordLocked(rec)
		w.clearDirtyAttrAfterCommitLocked(rec)
	}
	w.cond.Broadcast()
}

func (w *metaLocalWAL) applyTinyFileTxn(records []*metaWALRecord) (int, error) {
	committer, ok := w.m.(tinyFileBatchMeta)
	if !ok {
		return w.applyTinyFileTxnSerial(records)
	}
	entries, ends, ok := tinyFileTxnEntries(records)
	if !ok || len(entries) == 0 {
		return w.applyTinyFileTxnSerial(records)
	}
	committed, st := committer.TinyFileBatch(meta.Background(), entries)
	if committed < 0 {
		committed = 0
	}
	if committed > len(entries) {
		committed = len(entries)
	}
	if st == 0 && committed == len(entries) {
		return len(records), nil
	}
	if committed > 0 {
		return ends[committed-1], nil
	}
	firstEnd := ends[0]
	if firstEnd <= 0 || firstEnd > len(records) {
		firstEnd = len(records)
	}
	serialCommitted, err := w.applyTinyFileTxnSerial(records[:firstEnd])
	if err != nil {
		return serialCommitted, err
	}
	return serialCommitted, nil
}

func (w *metaLocalWAL) applyTinyFileTxnSerial(records []*metaWALRecord) (int, error) {
	for i, rec := range records {
		if err := w.applyRemote(rec); err != nil {
			return i, err
		}
	}
	return len(records), nil
}

func tinyFileTxnEntry(records []*metaWALRecord) (meta.TinyFileBatchEntry, bool) {
	entries, _, ok := tinyFileTxnEntries(records)
	if !ok || len(entries) != 1 {
		return meta.TinyFileBatchEntry{}, false
	}
	return entries[0], true
}

func tinyFileTxnEntries(records []*metaWALRecord) ([]meta.TinyFileBatchEntry, []int, bool) {
	entries := make([]meta.TinyFileBatchEntry, 0, len(records)/2)
	ends := make([]int, 0, len(records)/2)
	for idx := 0; idx < len(records); {
		entry, next, ok := tinyFileTxnEntryAt(records, idx)
		if !ok {
			return nil, nil, false
		}
		entries = append(entries, entry)
		ends = append(ends, next)
		idx = next
	}
	return entries, ends, len(entries) > 0
}

func tinyFileTxnEntryAt(records []*metaWALRecord, start int) (meta.TinyFileBatchEntry, int, bool) {
	if start < 0 || start >= len(records) {
		return meta.TinyFileBatchEntry{}, start, false
	}
	if canTinyFileTxnRecord(records[start]) {
		entry, ok := tinyFileTxnRecordEntry(records[start])
		return entry, start + 1, ok
	}
	end := start + 2
	if end > len(records) || !isTinyFileTxnBatch(records[start:end]) || records[start].Attr == nil || records[start+1].Slice == nil {
		return meta.TinyFileBatchEntry{}, start, false
	}
	if end < len(records) && canTinyFileTxnSetAttr(records[start], records[end]) {
		end++
	}
	records = records[start:end]
	if !isTinyFileTxnBatch(records) || records[0].Attr == nil || records[1].Slice == nil {
		return meta.TinyFileBatchEntry{}, start, false
	}
	mknodRec := records[0]
	writeRec := records[1]
	attr := *mknodRec.Attr
	newLen := uint64(writeRec.Indx)*meta.ChunkSize + uint64(writeRec.Off) + uint64(writeRec.Slice.Len)
	mtime := time.Unix(writeRec.MtimeUnix, int64(writeRec.MtimeNsec))
	if writeRec.MtimeUnix == 0 && writeRec.MtimeNsec == 0 {
		mtime = time.Now()
	}
	if newLen > attr.Length {
		attr.Length = newLen
	}
	attr.Mtime = mtime.Unix()
	attr.Mtimensec = uint32(mtime.Nanosecond())
	now := time.Now()
	attr.Ctime = now.Unix()
	attr.Ctimensec = uint32(now.Nanosecond())
	hasSetAttr := false
	set := uint16(0)
	if len(records) > 2 && canTinyFileTxnSetAttr(mknodRec, records[2]) {
		attr = *records[2].Attr
		if newLen > attr.Length {
			attr.Length = newLen
		}
		hasSetAttr = true
		set = records[2].Set
	}
	gids := append([]uint32(nil), mknodRec.Gids...)
	if len(gids) == 0 {
		gids = []uint32{mknodRec.Uid}
	}
	return meta.TinyFileBatchEntry{
		Mknod: meta.MknodReservedBatchEntry{
			Parent: meta.Ino(mknodRec.Parent),
			Name:   mknodRec.Name,
			Typ:    mknodRec.Typ,
			Mode:   mknodRec.Mode,
			Cumask: mknodRec.Cumask,
			Rdev:   mknodRec.Rdev,
			Path:   mknodRec.Path,
			Inode:  meta.Ino(mknodRec.Inode),
			Attr:   *mknodRec.Attr,
			Uid:    mknodRec.Uid,
			Gids:   gids,
		},
		Indx:       writeRec.Indx,
		Off:        writeRec.Off,
		Slice:      *writeRec.Slice,
		MtimeUnix:  writeRec.MtimeUnix,
		MtimeNsec:  writeRec.MtimeNsec,
		Payload:    append([]byte(nil), writeRec.Payload[:writeRec.Slice.Len]...),
		FinalAttr:  attr,
		Set:        set,
		HasSetAttr: hasSetAttr,
	}, end, true
}

func tinyFileTxnRecordEntry(rec *metaWALRecord) (meta.TinyFileBatchEntry, bool) {
	if !canTinyFileTxnRecord(rec) {
		return meta.TinyFileBatchEntry{}, false
	}
	attr := *rec.Attr
	newLen := uint64(rec.Indx)*meta.ChunkSize + uint64(rec.Off) + uint64(rec.Slice.Len)
	mtime := time.Unix(rec.MtimeUnix, int64(rec.MtimeNsec))
	if rec.MtimeUnix == 0 && rec.MtimeNsec == 0 {
		mtime = time.Now()
	}
	if newLen > attr.Length {
		attr.Length = newLen
	}
	attr.Mtime = mtime.Unix()
	attr.Mtimensec = uint32(mtime.Nanosecond())
	now := time.Now()
	attr.Ctime = now.Unix()
	attr.Ctimensec = uint32(now.Nanosecond())
	hasSetAttr := false
	set := uint16(0)
	if rec.FinalAttr != nil && rec.Set != 0 {
		attr = *rec.FinalAttr
		if newLen > attr.Length {
			attr.Length = newLen
		}
		hasSetAttr = true
		set = rec.Set
	}
	gids := append([]uint32(nil), rec.Gids...)
	if len(gids) == 0 {
		gids = []uint32{rec.Uid}
	}
	return meta.TinyFileBatchEntry{
		Mknod: meta.MknodReservedBatchEntry{
			Parent: meta.Ino(rec.Parent),
			Name:   rec.Name,
			Typ:    rec.Typ,
			Mode:   rec.Mode,
			Cumask: rec.Cumask,
			Rdev:   rec.Rdev,
			Path:   rec.Path,
			Inode:  meta.Ino(rec.Inode),
			Attr:   *rec.Attr,
			Uid:    rec.Uid,
			Gids:   gids,
		},
		Indx:       rec.Indx,
		Off:        rec.Off,
		Slice:      *rec.Slice,
		MtimeUnix:  rec.MtimeUnix,
		MtimeNsec:  rec.MtimeNsec,
		Payload:    append([]byte(nil), rec.Payload[:rec.Slice.Len]...),
		FinalAttr:  attr,
		Set:        set,
		HasSetAttr: hasSetAttr,
	}, true
}

func (w *metaLocalWAL) commitInlineWriteBatch(batch []*metaWALRecord) {
	commitStart := time.Now()
	committed, err := w.applyInlineWriteBatch(batch)
	if err == nil {
		for _, rec := range batch[:committed] {
			w.afterRemoteCommit(rec)
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					committed = 0
					break
				}
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		metaWALCommitDuration.WithLabelValues("write_inline_batch", "error").Observe(time.Since(commitStart).Seconds())
	} else {
		metaWALCommitDuration.WithLabelValues("write_inline_batch", "ok").Observe(time.Since(commitStart).Seconds())
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if committed > len(batch) {
		committed = len(batch)
	}
	done := append([]*metaWALRecord(nil), batch[:committed]...)
	w.clearInflightLocked(batch)
	for _, rec := range done {
		w.removeQueueRecordLocked(rec)
		w.clearDirtyAttrAfterCommitLocked(rec)
	}
	if err != nil {
		w.lastErr = err
		if committed < len(batch) {
			w.setRetryLocked(batch[committed].Seq)
		}
		if committed == 0 {
			logger.Warnf("meta-local-wal: commit write_inline batch failed: %s; retrying", err)
		}
	} else {
		w.lastErr = nil
		for _, rec := range done {
			w.clearRetryLocked(rec.Seq)
		}
	}
	w.cond.Broadcast()
}

func (w *metaLocalWAL) applyInlineWriteBatch(records []*metaWALRecord) (int, error) {
	committer, ok := w.m.(inlineWriteOnceBatchMeta)
	if !ok {
		return w.applyInlineWriteBatchSerial(records)
	}
	entries := make([]meta.InlineSliceWriteEntry, 0, len(records))
	for _, rec := range records {
		if !canBatchInlineWriteRecord(rec) {
			break
		}
		entries = append(entries, meta.InlineSliceWriteEntry{
			Inode:     meta.Ino(rec.Inode),
			Indx:      rec.Indx,
			Off:       rec.Off,
			Slice:     *rec.Slice,
			MtimeUnix: rec.MtimeUnix,
			MtimeNsec: rec.MtimeNsec,
			Payload:   append([]byte(nil), rec.Payload[:rec.Slice.Len]...),
		})
	}
	if len(entries) == 0 {
		return w.applyInlineWriteBatchSerial(records[:1])
	}
	committed, st := committer.WriteInlineSliceOnceBatch(meta.Background(), entries)
	if committed < 0 {
		committed = 0
	}
	if committed > len(entries) {
		committed = len(entries)
	}
	if st == 0 && committed == len(entries) {
		return committed, nil
	}
	if committed > 0 {
		return committed, nil
	}
	serialCommitted, err := w.applyInlineWriteBatchSerial(records[:1])
	if err != nil {
		return serialCommitted, err
	}
	return serialCommitted, nil
}

func (w *metaLocalWAL) applyInlineWriteBatchSerial(records []*metaWALRecord) (int, error) {
	for i, rec := range records {
		if err := w.applyRemote(rec); err != nil {
			return i, err
		}
	}
	return len(records), nil
}

func (w *metaLocalWAL) commitMknodBatch(batch []*metaWALRecord) {
	commitStart := time.Now()
	committed, err := w.applyMknodBatch(batch)
	if err == nil {
		for _, rec := range batch[:committed] {
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					committed = 0
					break
				}
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		metaWALCommitDuration.WithLabelValues("mknod_batch", "error").Observe(time.Since(commitStart).Seconds())
	} else {
		metaWALCommitDuration.WithLabelValues("mknod_batch", "ok").Observe(time.Since(commitStart).Seconds())
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if committed > len(batch) {
		committed = len(batch)
	}
	done := append([]*metaWALRecord(nil), batch[:committed]...)
	w.clearInflightLocked(batch)
	for _, rec := range done {
		w.removeQueueRecordLocked(rec)
	}
	if err != nil {
		w.lastErr = err
		if committed < len(batch) {
			w.setRetryLocked(batch[committed].Seq)
		}
		if committed == 0 {
			logger.Warnf("meta-local-wal: commit mknod batch failed: %s; retrying", err)
		}
	} else {
		w.lastErr = nil
		for _, rec := range done {
			w.clearRetryLocked(rec.Seq)
		}
	}
	w.cond.Broadcast()
}

func (w *metaLocalWAL) applyMknodBatch(records []*metaWALRecord) (int, error) {
	committer, ok := w.m.(mknodReservedBatchMeta)
	if !ok {
		return w.applyMknodBatchSerial(records)
	}
	entries := make([]meta.MknodReservedBatchEntry, len(records))
	for i, rec := range records {
		attr := *rec.Attr
		gids := append([]uint32(nil), rec.Gids...)
		if len(gids) == 0 {
			gids = []uint32{rec.Uid}
		}
		entries[i] = meta.MknodReservedBatchEntry{
			Parent: meta.Ino(rec.Parent),
			Name:   rec.Name,
			Typ:    rec.Typ,
			Mode:   rec.Mode,
			Cumask: rec.Cumask,
			Rdev:   rec.Rdev,
			Path:   rec.Path,
			Inode:  meta.Ino(rec.Inode),
			Attr:   attr,
			Uid:    rec.Uid,
			Gids:   gids,
		}
	}
	committed, st := committer.MknodReservedBatch(meta.Background(), entries)
	if committed < 0 {
		committed = 0
	}
	if committed > len(records) {
		committed = len(records)
	}
	if st != 0 && committed < len(records) {
		if err := w.applyRemote(records[committed]); err != nil {
			return committed, err
		}
		return committed + 1, nil
	}
	if st != 0 {
		return committed, fmt.Errorf("mknod batch committed=%d/%d: %s", committed, len(records), st)
	}
	return committed, nil
}

func (w *metaLocalWAL) applyMknodBatchSerial(records []*metaWALRecord) (int, error) {
	for i, rec := range records {
		if err := w.applyRemote(rec); err != nil {
			return i, err
		}
	}
	return len(records), nil
}

func (w *metaLocalWAL) commitSetAttrBatch(batch []*metaWALRecord) {
	commitStart := time.Now()
	committed, err := w.applySetAttrBatch(batch)
	if err == nil {
		for _, rec := range batch[:committed] {
			for _, seq := range rec.doneSequences() {
				if err = w.appendDone(seq); err != nil {
					committed = 0
					break
				}
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		metaWALCommitDuration.WithLabelValues("setattr_batch", "error").Observe(time.Since(commitStart).Seconds())
	} else {
		metaWALCommitDuration.WithLabelValues("setattr_batch", "ok").Observe(time.Since(commitStart).Seconds())
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if committed > len(batch) {
		committed = len(batch)
	}
	done := append([]*metaWALRecord(nil), batch[:committed]...)
	w.clearInflightLocked(batch)
	for _, rec := range done {
		w.removeQueueRecordLocked(rec)
	}
	for _, rec := range done {
		w.clearDirtyAttrAfterCommitLocked(rec)
	}
	if err != nil {
		w.lastErr = err
		if committed < len(batch) {
			w.setRetryLocked(batch[committed].Seq)
		}
		if committed == 0 {
			logger.Warnf("meta-local-wal: commit setattr batch failed: %s; retrying", err)
		}
	} else {
		w.lastErr = nil
		for _, rec := range done {
			w.clearRetryLocked(rec.Seq)
		}
	}
	w.cond.Broadcast()
}

func (w *metaLocalWAL) applySetAttrBatch(records []*metaWALRecord) (int, error) {
	committer, ok := w.m.(setAttrBatchMeta)
	if !ok {
		return w.applySetAttrBatchSerial(records)
	}
	entries := make([]meta.SetAttrBatchEntry, len(records))
	for i, rec := range records {
		attr := *rec.Attr
		entries[i] = meta.SetAttrBatchEntry{
			Inode: meta.Ino(rec.Inode),
			Set:   rec.Set,
			Attr:  attr,
		}
	}
	committed, st := committer.SetAttrBatch(meta.Background(), entries)
	if committed < 0 {
		committed = 0
	}
	if committed > len(records) {
		committed = len(records)
	}
	if st == syscall.ENOTSUP && committed < len(records) {
		if err := w.applyRemote(records[committed]); err != nil {
			return committed, err
		}
		return committed + 1, nil
	}
	if st != 0 && st != syscall.ENOENT {
		return committed, fmt.Errorf("setattr batch committed=%d/%d: %s", committed, len(records), st)
	}
	return committed, nil
}

func (w *metaLocalWAL) applySetAttrBatchSerial(records []*metaWALRecord) (int, error) {
	for i, rec := range records {
		if err := w.applyRemote(rec); err != nil {
			return i, err
		}
	}
	return len(records), nil
}

func (w *metaLocalWAL) afterRemoteCommit(rec *metaWALRecord) {
	if rec == nil || rec.Slice == nil || (rec.Op != "write_inline" && rec.Op != "tiny_file_txn") {
		return
	}
	w.mu.Lock()
	reader := w.pendingReader
	w.mu.Unlock()
	if reader != nil {
		reader.removeLocalPendingSlice(meta.Ino(rec.Inode), rec.Indx, rec.Slice.Id)
	}
}

func (w *metaLocalWAL) clearDirtyAttrAfterCommitLocked(rec *metaWALRecord) {
	if rec == nil || (rec.Op != "setattr" && rec.Op != "write_inline" && rec.Op != "tiny_file_txn") {
		return
	}
	inode := meta.Ino(rec.Inode)
	for _, pending := range w.queue {
		if pending != nil && (pending.Op == "setattr" || pending.Op == "write_inline" || pending.Op == "tiny_file_txn") && meta.Ino(pending.Inode) == inode {
			return
		}
	}
	delete(w.dirtyAttrs, inode)
}

func (w *metaLocalWAL) enqueueLocked(rec *metaWALRecord) {
	if w.coalesceSetAttrTailLocked(rec) {
		w.cond.Signal()
		return
	}
	i := sort.Search(len(w.queue), func(i int) bool {
		return w.queue[i].Seq > rec.Seq
	})
	w.queue = append(w.queue, nil)
	copy(w.queue[i+1:], w.queue[i:])
	w.queue[i] = rec
	w.cond.Signal()
}

func (w *metaLocalWAL) coalesceSetAttrTailLocked(rec *metaWALRecord) bool {
	if rec == nil || rec.Op != "setattr" || rec.Attr == nil || len(w.queue) == 0 {
		return false
	}
	tail := w.queue[len(w.queue)-1]
	if tail == nil || tail.Op != "setattr" || tail.Inode != rec.Inode || tail.Attr == nil {
		return false
	}
	if w.recordInflightLocked(tail) {
		return false
	}
	if len(tail.doneSeqs) == 0 {
		tail.doneSeqs = []uint64{tail.Seq}
	}
	tail.doneSeqs = append(tail.doneSeqs, rec.Seq)
	tail.Set |= rec.Set
	attr := *rec.Attr
	tail.Attr = &attr
	tail.RecordedAt = rec.RecordedAt
	return true
}

func (rec *metaWALRecord) doneSequences() []uint64 {
	if rec == nil {
		return nil
	}
	if len(rec.doneSeqs) > 0 {
		return uniqueWALSeqs(rec.doneSeqs)
	}
	if len(rec.Supersedes) > 0 {
		seqs := append([]uint64(nil), rec.Supersedes...)
		seqs = append(seqs, rec.Seq)
		return uniqueWALSeqs(seqs)
	}
	return []uint64{rec.Seq}
}

func uniqueWALSeqs(seqs []uint64) []uint64 {
	if len(seqs) < 2 {
		return append([]uint64(nil), seqs...)
	}
	out := make([]uint64, 0, len(seqs))
	seen := make(map[uint64]struct{}, len(seqs))
	for _, seq := range seqs {
		if seq == 0 {
			continue
		}
		if _, ok := seen[seq]; ok {
			continue
		}
		seen[seq] = struct{}{}
		out = append(out, seq)
	}
	return out
}

func (w *metaLocalWAL) recTouchesInode(rec *metaWALRecord, inode meta.Ino) bool {
	if rec == nil || inode == 0 {
		return false
	}
	switch rec.Op {
	case "mknod", "setattr", "link", "write_inline", "tiny_file_txn", "unlink", "rename":
		return meta.Ino(rec.Inode) == inode
	default:
		return false
	}
}

func (w *metaLocalWAL) hasPendingInodeLocked(inode meta.Ino) bool {
	for _, rec := range w.queue {
		if w.recTouchesInode(rec, inode) {
			return true
		}
	}
	return false
}

func (w *metaLocalWAL) CanTinyFileTxn(inode meta.Ino) bool {
	if w == nil || inode == 0 {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, rec := range w.queue {
		if canStartTinyFileTxn(rec) && meta.Ino(rec.Inode) == inode && !w.recordInflightLocked(rec) {
			return true
		}
	}
	return false
}

func (w *metaLocalWAL) FlushInode(inode meta.Ino) error {
	if w == nil || inode == 0 {
		return nil
	}
	w.mu.Lock()
	w.releaseTinyFileHoldLocked(inode)
	for w.hasPendingInodeLocked(inode) {
		w.cond.Wait()
	}
	w.mu.Unlock()
	return nil
}

// WaitForCreates waits until the remote metadata engine has observed the
// create transaction for each inode. Later inode operations intentionally do
// not participate: pack metadata only depends on the inode existing remotely.
func (w *metaLocalWAL) WaitForCreates(inodes []meta.Ino) error {
	if w == nil || len(inodes) == 0 {
		return nil
	}
	wanted := make(map[meta.Ino]struct{}, len(inodes))
	for _, inode := range inodes {
		if inode != 0 {
			wanted[inode] = struct{}{}
		}
	}
	if len(wanted) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	for w.hasPendingCreateLocked(wanted) {
		w.cond.Wait()
	}
	return nil
}

func (w *metaLocalWAL) hasPendingCreateLocked(wanted map[meta.Ino]struct{}) bool {
	for _, rec := range w.queue {
		if rec == nil || (rec.Op != "mknod" && rec.Op != "tiny_file_txn") {
			continue
		}
		if _, ok := wanted[meta.Ino(rec.Inode)]; ok {
			return true
		}
	}
	return false
}

func (w *metaLocalWAL) applyRemote(rec *metaWALRecord) error {
	ctx := meta.Background()
	switch rec.Op {
	case "mknod":
		if rec.Attr == nil {
			return fmt.Errorf("mknod %d/%s: missing attr", rec.Parent, rec.Name)
		}
		committer, ok := w.m.(reservedMknodMeta)
		if !ok {
			return fmt.Errorf("mknod %d/%s: reserved mknod unsupported", rec.Parent, rec.Name)
		}
		gids := rec.Gids
		if len(gids) == 0 {
			gids = []uint32{rec.Uid}
		}
		opCtx := meta.NewContext(0, rec.Uid, gids)
		attr := *rec.Attr
		st := committer.MknodReserved(opCtx, meta.Ino(rec.Parent), rec.Name, rec.Typ, rec.Mode, rec.Cumask, rec.Rdev, rec.Path, meta.Ino(rec.Inode), &attr)
		if st == syscall.EEXIST {
			var dst meta.Ino
			var dstAttr meta.Attr
			if w.m.Lookup(ctx, meta.Ino(rec.Parent), rec.Name, &dst, &dstAttr, false) == 0 && dst == meta.Ino(rec.Inode) {
				return nil
			}
		}
		if st != 0 {
			return fmt.Errorf("mknod %d/%s inode=%d typ=%d: %s", rec.Parent, rec.Name, rec.Inode, rec.Typ, st)
		}
	case "rename":
		var ino meta.Ino
		attr := &meta.Attr{}
		st := w.m.Rename(ctx, meta.Ino(rec.Parent), rec.Name, meta.Ino(rec.NewParent), rec.NewName, rec.Flags, &ino, attr)
		if st == syscall.ENOENT {
			var dst meta.Ino
			var dstAttr meta.Attr
			if w.m.Lookup(ctx, meta.Ino(rec.NewParent), rec.NewName, &dst, &dstAttr, false) == 0 && dst == meta.Ino(rec.Inode) {
				return nil
			}
		}
		if st != 0 {
			return fmt.Errorf("rename %d/%s -> %d/%s: %s", rec.Parent, rec.Name, rec.NewParent, rec.NewName, st)
		}
	case "unlink":
		st := w.m.Unlink(ctx, meta.Ino(rec.Parent), rec.Name)
		if st != 0 && st != syscall.ENOENT {
			return fmt.Errorf("unlink %d/%s: %s", rec.Parent, rec.Name, st)
		}
	case "link":
		attr := &meta.Attr{}
		st := w.m.Link(ctx, meta.Ino(rec.Inode), meta.Ino(rec.Parent), rec.Name, attr)
		if st == syscall.EEXIST || st == syscall.ENOENT {
			var dst meta.Ino
			var dstAttr meta.Attr
			if w.m.Lookup(ctx, meta.Ino(rec.Parent), rec.Name, &dst, &dstAttr, false) == 0 && dst == meta.Ino(rec.Inode) {
				return nil
			}
		}
		if st != 0 {
			return fmt.Errorf("link %d -> %d/%s: %s", rec.Inode, rec.Parent, rec.Name, st)
		}
	case "tiny_file_txn":
		if err := w.applyTinyFileTxnRecord(rec); err != nil {
			return err
		}
	case "setattr":
		if rec.Attr == nil {
			return fmt.Errorf("setattr %d: missing attr", rec.Inode)
		}
		attr := *rec.Attr
		st := w.m.SetAttr(ctx, meta.Ino(rec.Inode), rec.Set, 0, &attr)
		if st != 0 && st != syscall.ENOENT {
			return fmt.Errorf("setattr %d set=0x%X: %s", rec.Inode, rec.Set, st)
		}
	case "write_inline":
		if rec.Slice == nil {
			return fmt.Errorf("write_inline %d: missing slice", rec.Inode)
		}
		mtime := time.Unix(rec.MtimeUnix, int64(rec.MtimeNsec))
		if rec.MtimeUnix == 0 && rec.MtimeNsec == 0 {
			mtime = time.Now()
		}
		if len(rec.Payload) > 0 {
			if inlineOnce, ok := w.m.(meta.InlineSliceWriteOnce); ok {
				st := inlineOnce.WriteInlineSliceOnce(ctx, meta.Ino(rec.Inode), rec.Indx, rec.Off, *rec.Slice, mtime, rec.Payload)
				if st == 0 {
					return nil
				}
				if st == syscall.ENOENT && !w.knownInode(meta.Ino(rec.Inode)) {
					return nil
				}
				if st != syscall.ENOTSUP {
					return fmt.Errorf("write_inline %d:%d/%d slice=%d: %s", rec.Inode, rec.Indx, rec.Off, rec.Slice.Id, st)
				}
			}
			committed, err := w.sliceCommitted(ctx, meta.Ino(rec.Inode), rec.Indx, rec.Slice.Id)
			if err != nil {
				return err
			}
			if committed {
				return nil
			}
			inlineStore, ok := w.m.(meta.InlineSliceStore)
			if !ok {
				return fmt.Errorf("write_inline %d:%d/%d slice=%d: inline store unsupported", rec.Inode, rec.Indx, rec.Off, rec.Slice.Id)
			}
			if st := inlineStore.StoreInlineSlice(ctx, rec.Slice.Id, rec.Payload); st != 0 {
				return fmt.Errorf("write_inline %d:%d/%d store inline slice=%d: %s", rec.Inode, rec.Indx, rec.Off, rec.Slice.Id, st)
			}
		} else {
			committed, err := w.sliceCommitted(ctx, meta.Ino(rec.Inode), rec.Indx, rec.Slice.Id)
			if err != nil {
				return err
			}
			if committed {
				return nil
			}
		}
		st := w.m.Write(ctx, meta.Ino(rec.Inode), rec.Indx, rec.Off, *rec.Slice, mtime)
		if st == syscall.ENOENT && w.knownInode(meta.Ino(rec.Inode)) {
			return fmt.Errorf("write_inline %d:%d/%d slice=%d: %s", rec.Inode, rec.Indx, rec.Off, rec.Slice.Id, st)
		}
		if st != 0 && st != syscall.ENOENT {
			return fmt.Errorf("write_inline %d:%d/%d slice=%d: %s", rec.Inode, rec.Indx, rec.Off, rec.Slice.Id, st)
		}
	default:
		return fmt.Errorf("unknown op %q", rec.Op)
	}
	return nil
}

func (w *metaLocalWAL) applyTinyFileTxnRecord(rec *metaWALRecord) error {
	entry, ok := tinyFileTxnRecordEntry(rec)
	if !ok {
		return fmt.Errorf("invalid tiny_file_txn inode=%d parent=%d name=%q", rec.Inode, rec.Parent, rec.Name)
	}
	if committer, ok := w.m.(tinyFileBatchMeta); ok {
		committed, st := committer.TinyFileBatch(meta.Background(), []meta.TinyFileBatchEntry{entry})
		if st == 0 && committed == 1 {
			return nil
		}
		if st != syscall.ENOTSUP && st != 0 && committed == 0 {
			return fmt.Errorf("tiny_file_txn %d/%s inode=%d: %s", rec.Parent, rec.Name, rec.Inode, st)
		}
	}
	for _, serial := range tinyFileTxnSerialRecords(rec) {
		if err := w.applyRemote(serial); err != nil {
			return err
		}
	}
	return nil
}

func tinyFileTxnSerialRecords(rec *metaWALRecord) []*metaWALRecord {
	if !canTinyFileTxnRecord(rec) {
		return nil
	}
	mknodAttr := *rec.Attr
	mknod := &metaWALRecord{
		Op:         "mknod",
		Seq:        rec.Seq,
		Inode:      rec.Inode,
		Parent:     rec.Parent,
		Name:       rec.Name,
		Typ:        rec.Typ,
		Mode:       rec.Mode,
		Cumask:     rec.Cumask,
		Rdev:       rec.Rdev,
		Path:       rec.Path,
		Uid:        rec.Uid,
		Gids:       append([]uint32(nil), rec.Gids...),
		Attr:       &mknodAttr,
		RecordedAt: rec.RecordedAt,
	}
	slice := *rec.Slice
	write := &metaWALRecord{
		Op:         "write_inline",
		Seq:        rec.Seq,
		Inode:      rec.Inode,
		Indx:       rec.Indx,
		Off:        rec.Off,
		Slice:      &slice,
		Payload:    append([]byte(nil), rec.Payload[:rec.Slice.Len]...),
		MtimeUnix:  rec.MtimeUnix,
		MtimeNsec:  rec.MtimeNsec,
		RecordedAt: rec.RecordedAt,
	}
	out := []*metaWALRecord{mknod, write}
	if rec.FinalAttr != nil && rec.Set != 0 {
		finalAttr := *rec.FinalAttr
		out = append(out, &metaWALRecord{
			Op:         "setattr",
			Seq:        rec.Seq,
			Inode:      rec.Inode,
			Set:        rec.Set,
			Attr:       &finalAttr,
			RecordedAt: rec.RecordedAt,
		})
	}
	return out
}

func (w *metaLocalWAL) sliceCommitted(ctx meta.Context, inode meta.Ino, indx uint32, sliceID uint64) (bool, error) {
	var slices []meta.Slice
	st := w.m.Read(ctx, inode, indx, &slices)
	if st == syscall.ENOENT {
		return !w.knownInode(inode), nil
	}
	if st != 0 {
		return false, fmt.Errorf("read committed slices %d:%d: %s", inode, indx, st)
	}
	for _, s := range slices {
		if s.Id == sliceID {
			return true, nil
		}
	}
	return false, nil
}

func (w *metaLocalWAL) knownInode(inode meta.Ino) bool {
	if w == nil || inode == 0 {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.attrLocked(inode) != nil
}

func (w *metaLocalWAL) Close() error {
	if w == nil {
		return nil
	}
	if err := w.Flush(); err != nil {
		return err
	}
	w.stopSyncWorker()
	w.mu.Lock()
	w.closed = true
	w.cond.Broadcast()
	w.mu.Unlock()
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.fileMu.Lock()
	defer w.fileMu.Unlock()
	err := w.file.Close()
	if w.binFile != nil {
		if e := w.binFile.Close(); err == nil {
			err = e
		}
	}
	return err
}

func (w *metaLocalWAL) Flush() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	if len(w.tinyFileHolds) > 0 {
		metaWALTinyFileHoldsTotal.WithLabelValues("released").Add(float64(len(w.tinyFileHolds)))
		clear(w.tinyFileHolds)
		w.cond.Broadcast()
	}
	for len(w.queue) > 0 {
		w.cond.Wait()
	}
	err := w.lastErr
	w.mu.Unlock()
	if err != nil {
		return err
	}
	return w.syncRecords()
}

func (w *metaLocalWAL) SetLocalPendingSliceReader(reader DataReader) {
	if w == nil {
		return
	}
	pendingReader, _ := reader.(localPendingSliceReader)
	w.mu.Lock()
	w.pendingReader = pendingReader
	w.mu.Unlock()
}

func (w *metaLocalWAL) Lookup(parent meta.Ino, name string) (*meta.Entry, syscall.Errno, bool) {
	if w == nil {
		return nil, 0, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if entries, ok := w.entries[parent]; ok {
		if entry, ok := entries[name]; ok {
			if entry == nil {
				return nil, syscall.ENOENT, true
			}
			return copyMetaEntry(entry), 0, true
		}
	}
	if w.createdDirs[parent] {
		return nil, syscall.ENOENT, true
	}
	return nil, 0, false
}

func (w *metaLocalWAL) RecordEntry(parent meta.Ino, name string, entry *meta.Entry) {
	if w == nil || entry == nil || entry.Attr == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.recordEntryLocked(parent, name, entry)
	if entry.Attr.Typ == meta.TypeDirectory {
		w.knownDirs[entry.Inode] = true
		if _, ok := w.entries[entry.Inode]; !ok {
			w.entries[entry.Inode] = make(map[string]*meta.Entry)
		}
	}
}

func (w *metaLocalWAL) RecordCreatedDir(inode meta.Ino) {
	if w == nil || inode == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.knownDirs == nil {
		w.knownDirs = make(map[meta.Ino]bool)
	}
	if w.createdDirs == nil {
		w.createdDirs = make(map[meta.Ino]bool)
	}
	w.knownDirs[inode] = true
	w.createdDirs[inode] = true
	if w.entries == nil {
		w.entries = make(map[meta.Ino]map[string]*meta.Entry)
	}
	if _, ok := w.entries[inode]; !ok {
		w.entries[inode] = make(map[string]*meta.Entry)
	}
}

func (w *metaLocalWAL) RecordLookup(parent meta.Ino, name string, entry *meta.Entry, st syscall.Errno) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if st == 0 && entry != nil && entry.Attr != nil {
		w.recordEntryLocked(parent, name, entry)
		return
	}
	if st == syscall.ENOENT {
		w.recordDeleteLocked(parent, name)
	}
}

func (w *metaLocalWAL) RecordDelete(parent meta.Ino, name string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.recordDeleteLocked(parent, name)
}

func (w *metaLocalWAL) RecordAttr(inode meta.Ino, attr *meta.Attr) {
	if w == nil || attr == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	pn, ok := w.parents[inode]
	if !ok {
		return
	}
	entry, ok := w.entries[pn.parent][pn.name]
	if !ok || entry == nil {
		return
	}
	w.recordAttrLocked(inode, attr)
	delete(w.dirtyAttrs, inode)
	delete(w.attrVisibleUntil, inode)
	delete(w.openAttrUntil, inode)
}

func (w *metaLocalWAL) RecordRemoteAttr(inode meta.Ino, attr *meta.Attr) {
	if w == nil || attr == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.localAttrVisibleLocked(inode) {
		return
	}
	w.recordAttrLocked(inode, attr)
	w.recordRemoteAttrVisibilityLocked(inode, attr)
}

func (w *metaLocalWAL) RecordDirtyAttr(inode meta.Ino, attr *meta.Attr) {
	if w == nil || attr == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.recordAttrForInodeLocked(inode, attr)
}

func (w *metaLocalWAL) TryMknod(ctx meta.Context, parent meta.Ino, name string, typ uint8, mode uint16, cumask uint16, rdev uint32, path string, holdForTinyWrite bool, inode *meta.Ino, attr *meta.Attr) (syscall.Errno, bool) {
	if w == nil || ctx == nil || ctx.Uid() != 0 || parent == 0 || name == "" || path != "" || rdev != 0 {
		return 0, false
	}
	if typ != meta.TypeFile {
		return 0, false
	}
	committer, ok := w.m.(reservedMknodMeta)
	if !ok {
		return 0, false
	}

	now := time.Now()
	w.mu.Lock()
	parentAttr := w.attrLocked(parent)
	if parent == meta.RootInode && parentAttr == nil {
		parentAttr = &meta.Attr{Typ: meta.TypeDirectory, Mode: 0777, Nlink: 2, Full: true}
	}
	if parentAttr == nil || parentAttr.Typ != meta.TypeDirectory ||
		parentAttr.DefaultACL != 0 || parentAttr.AccessACL != 0 ||
		parentAttr.Mode&02000 != 0 || parentAttr.Flags&meta.FlagImmutable != 0 {
		w.mu.Unlock()
		return 0, false
	}
	dst, dstKnown := w.entryStateLocked(parent, name)
	dstKnownAbsent := dstKnown && dst == nil || w.createdDirs[parent]
	if dst != nil {
		w.mu.Unlock()
		return syscall.EEXIST, true
	}
	if !dstKnownAbsent {
		w.mu.Unlock()
		return 0, false
	}
	w.mu.Unlock()

	var reserved meta.Ino
	if st := committer.ReserveInode(ctx, &reserved); st != 0 {
		return 0, false
	}
	localAttr := &meta.Attr{
		Typ:       typ,
		Mode:      mode & 07777 &^ cumask,
		Uid:       ctx.Uid(),
		Gid:       ctx.Gid(),
		Parent:    parent,
		Full:      true,
		Atime:     now.Unix(),
		Atimensec: uint32(now.Nanosecond()),
		Mtime:     now.Unix(),
		Mtimensec: uint32(now.Nanosecond()),
		Ctime:     now.Unix(),
		Ctimensec: uint32(now.Nanosecond()),
		Tier:      parentAttr.Tier,
	}
	if parentAttr.Flags&meta.FlagSkipTrash != 0 {
		localAttr.Flags |= meta.FlagSkipTrash
	}
	localAttr.Nlink = 1
	gids := append([]uint32(nil), ctx.Gids()...)
	w.mu.Lock()
	seq := w.nextSeq
	w.nextSeq++
	w.mu.Unlock()
	rec := &metaWALRecord{
		Op:         "mknod",
		Seq:        seq,
		Inode:      uint64(reserved),
		Parent:     uint64(parent),
		Name:       name,
		Typ:        typ,
		Mode:       mode,
		Cumask:     cumask,
		Rdev:       rdev,
		Path:       path,
		Uid:        ctx.Uid(),
		Gids:       gids,
		Attr:       localAttr,
		RecordedAt: now.UnixNano(),
	}

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append mknod WAL: %s", err)
		return 0, false
	}

	entry := &meta.Entry{Inode: reserved, Attr: localAttr}
	w.mu.Lock()
	w.recordEntryLocked(parent, name, entry)
	if holdForTinyWrite {
		w.tinyFileHolds[reserved] = rec.Seq
		metaWALTinyFileHoldsTotal.WithLabelValues("held").Inc()
	}
	w.enqueueLocked(rec)
	w.mu.Unlock()

	if inode != nil {
		*inode = reserved
	}
	if attr != nil {
		*attr = *localAttr
	}
	return 0, true
}

func (w *metaLocalWAL) TryMkdir(ctx meta.Context, parent meta.Ino, name string, mode uint16, cumask uint16, inode *meta.Ino, attr *meta.Attr) (syscall.Errno, bool) {
	if w == nil || ctx == nil || ctx.Uid() != 0 || parent == 0 || name == "" {
		return 0, false
	}
	committer, ok := w.m.(reservedMknodMeta)
	if !ok {
		return 0, false
	}

	now := time.Now()
	w.mu.Lock()
	parentAttr := w.attrLocked(parent)
	if parent == meta.RootInode && parentAttr == nil {
		parentAttr = &meta.Attr{Typ: meta.TypeDirectory, Mode: 0777, Nlink: 2, Full: true}
	}
	if parentAttr == nil || parentAttr.Typ != meta.TypeDirectory ||
		parentAttr.DefaultACL != 0 || parentAttr.AccessACL != 0 ||
		parentAttr.Mode&02000 != 0 || parentAttr.Flags&meta.FlagImmutable != 0 {
		w.mu.Unlock()
		return 0, false
	}
	dst, dstKnown := w.entryStateLocked(parent, name)
	dstKnownAbsent := dstKnown && dst == nil || w.createdDirs[parent]
	if dst != nil {
		w.mu.Unlock()
		return syscall.EEXIST, true
	}
	if !dstKnownAbsent {
		w.mu.Unlock()
		return 0, false
	}
	w.mu.Unlock()

	var reserved meta.Ino
	if st := committer.ReserveInode(ctx, &reserved); st != 0 {
		return 0, false
	}
	localAttr := &meta.Attr{
		Typ:       meta.TypeDirectory,
		Mode:      mode & 07777 &^ cumask,
		Uid:       ctx.Uid(),
		Gid:       ctx.Gid(),
		Nlink:     2,
		Length:    4 << 10,
		Parent:    parent,
		Full:      true,
		Atime:     now.Unix(),
		Atimensec: uint32(now.Nanosecond()),
		Mtime:     now.Unix(),
		Mtimensec: uint32(now.Nanosecond()),
		Ctime:     now.Unix(),
		Ctimensec: uint32(now.Nanosecond()),
		Tier:      parentAttr.Tier,
	}
	if parentAttr.Flags&meta.FlagSkipTrash != 0 {
		localAttr.Flags |= meta.FlagSkipTrash
	}
	gids := append([]uint32(nil), ctx.Gids()...)
	w.mu.Lock()
	seq := w.nextSeq
	w.nextSeq++
	w.mu.Unlock()
	rec := &metaWALRecord{
		Op:         "mknod",
		Seq:        seq,
		Inode:      uint64(reserved),
		Parent:     uint64(parent),
		Name:       name,
		Typ:        meta.TypeDirectory,
		Mode:       mode,
		Cumask:     cumask,
		Uid:        ctx.Uid(),
		Gids:       gids,
		Attr:       localAttr,
		RecordedAt: now.UnixNano(),
	}

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append mkdir WAL: %s", err)
		return 0, false
	}

	entry := &meta.Entry{Inode: reserved, Attr: localAttr}
	w.mu.Lock()
	w.recordEntryLocked(parent, name, entry)
	w.knownDirs[reserved] = true
	w.createdDirs[reserved] = true
	if _, ok := w.entries[reserved]; !ok {
		w.entries[reserved] = make(map[string]*meta.Entry)
	}
	w.enqueueLocked(rec)
	w.mu.Unlock()

	if inode != nil {
		*inode = reserved
	}
	if attr != nil {
		*attr = *localAttr
	}
	return 0, true
}

func (w *metaLocalWAL) TrySetAttrNoop(inode meta.Ino, set uint16, attr *meta.Attr) (*meta.Attr, bool) {
	if w == nil || attr == nil {
		return nil, false
	}
	const fuseSetAttrHandleBit uint16 = 1 << 10
	const supported = meta.SetAttrMode | meta.SetAttrUID | meta.SetAttrGID | meta.SetAttrAtime | meta.SetAttrMtime | meta.SetAttrCtime | fuseSetAttrHandleBit
	if set&(meta.SetAttrSize|meta.SetAttrFlag|meta.SetAttrAtimeNow|meta.SetAttrMtimeNow|meta.SetAttrCtimeNow) != 0 || set&^supported != 0 {
		return nil, false
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	cur := w.attrLocked(inode)
	if cur == nil {
		return nil, false
	}
	checked := false
	if set&meta.SetAttrMode != 0 {
		checked = true
		if cur.Mode != attr.Mode {
			return nil, false
		}
	}
	if set&meta.SetAttrUID != 0 {
		checked = true
		if cur.Uid != attr.Uid {
			return nil, false
		}
	}
	if set&meta.SetAttrGID != 0 {
		checked = true
		if cur.Gid != attr.Gid {
			return nil, false
		}
	}
	if set&meta.SetAttrAtime != 0 {
		checked = true
		if attr.Atime < 0 || cur.Atime != attr.Atime || cur.Atimensec != attr.Atimensec {
			return nil, false
		}
	}
	if set&meta.SetAttrMtime != 0 {
		checked = true
		if attr.Mtime < 0 || cur.Mtime != attr.Mtime || cur.Mtimensec != attr.Mtimensec {
			return nil, false
		}
	}
	if !checked {
		return nil, false
	}
	cp := *cur
	return &cp, true
}

func (w *metaLocalWAL) TrySetAttr(inode meta.Ino, set uint16, attr *meta.Attr) (*meta.Attr, bool) {
	if w == nil || attr == nil {
		return nil, false
	}
	const supported = meta.SetAttrMode | meta.SetAttrUID | meta.SetAttrGID |
		meta.SetAttrAtime | meta.SetAttrMtime | meta.SetAttrCtime | meta.SetAttrAtimeNow |
		meta.SetAttrMtimeNow | metaWALFattrLockowner | metaWALFattrCtime
	if set&(meta.SetAttrSize|meta.SetAttrFlag) != 0 || set&^supported != 0 {
		return nil, false
	}

	w.mu.Lock()
	cur := w.attrLocked(inode)
	if cur == nil {
		w.mu.Unlock()
		return nil, false
	}
	if set&meta.SetAttrMode != 0 && (cur.AccessACL != 0 || cur.DefaultACL != 0) {
		w.mu.Unlock()
		return nil, false
	}
	updated := *cur
	remoteSet := set &^ (metaWALFattrLockowner | metaWALFattrCtime)
	now := time.Now()
	changed := false
	if set&meta.SetAttrMode != 0 {
		changed = changed || updated.Mode != attr.Mode
		updated.Mode = attr.Mode
	}
	if set&meta.SetAttrUID != 0 {
		changed = changed || updated.Uid != attr.Uid
		updated.Uid = attr.Uid
	}
	if set&meta.SetAttrGID != 0 {
		changed = changed || updated.Gid != attr.Gid
		updated.Gid = attr.Gid
	}
	if set&meta.SetAttrAtimeNow != 0 || (set&meta.SetAttrAtime != 0 && attr.Atime < 0) {
		changed = true
		updated.Atime = now.Unix()
		updated.Atimensec = uint32(now.Nanosecond())
		remoteSet = (remoteSet &^ meta.SetAttrAtimeNow) | meta.SetAttrAtime
	} else if set&meta.SetAttrAtime != 0 {
		changed = changed || updated.Atime != attr.Atime || updated.Atimensec != attr.Atimensec
		updated.Atime = attr.Atime
		updated.Atimensec = attr.Atimensec
	}
	if set&meta.SetAttrMtimeNow != 0 || (set&meta.SetAttrMtime != 0 && attr.Mtime < 0) {
		changed = true
		updated.Mtime = now.Unix()
		updated.Mtimensec = uint32(now.Nanosecond())
		remoteSet = (remoteSet &^ meta.SetAttrMtimeNow) | meta.SetAttrMtime
	} else if set&meta.SetAttrMtime != 0 {
		changed = changed || updated.Mtime != attr.Mtime || updated.Mtimensec != attr.Mtimensec
		updated.Mtime = attr.Mtime
		updated.Mtimensec = attr.Mtimensec
	}
	if !changed {
		w.mu.Unlock()
		return nil, false
	}
	updated.Ctime = now.Unix()
	updated.Ctimensec = uint32(now.Nanosecond())
	remoteSet |= meta.SetAttrCtime
	if w.detachedAttrs[inode] != nil && !w.detachedAttrOpen[inode] {
		w.recordAttrForInodeLocked(inode, &updated)
		w.mu.Unlock()
		out := updated
		return &out, true
	}
	remoteAttr := updated
	if txn, idx := w.buildTinyFileTxnSetAttrLocked(inode, remoteSet, &remoteAttr, now); txn != nil {
		if err := w.appendOperation(txn); err == nil {
			w.queue[idx] = txn
			w.recordAttrForInodeLocked(inode, &updated)
			if w.dirtyAttrs == nil {
				w.dirtyAttrs = make(map[meta.Ino]bool)
			}
			if w.attrVisibleUntil == nil {
				w.attrVisibleUntil = make(map[meta.Ino]time.Time)
			}
			w.dirtyAttrs[inode] = true
			w.attrVisibleUntil[inode] = now.Add(metaWALAttrStableWindow)
			w.cond.Signal()
			w.mu.Unlock()
			out := updated
			return &out, true
		} else {
			logger.Warnf("meta-local-wal: append tiny_file_txn setattr WAL: %s", err)
		}
	}
	rec := &metaWALRecord{
		Op:         "setattr",
		Seq:        w.nextSeq,
		Inode:      uint64(inode),
		Set:        remoteSet,
		Attr:       &remoteAttr,
		RecordedAt: now.UnixNano(),
	}
	w.nextSeq++
	w.mu.Unlock()

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append setattr WAL: %s", err)
		return nil, false
	}

	w.mu.Lock()
	w.recordAttrForInodeLocked(inode, &updated)
	if w.dirtyAttrs == nil {
		w.dirtyAttrs = make(map[meta.Ino]bool)
	}
	if w.attrVisibleUntil == nil {
		w.attrVisibleUntil = make(map[meta.Ino]time.Time)
	}
	w.dirtyAttrs[inode] = true
	w.attrVisibleUntil[inode] = now.Add(metaWALAttrStableWindow)
	w.enqueueLocked(rec)
	w.mu.Unlock()

	out := updated
	return &out, true
}

func (w *metaLocalWAL) buildTinyFileTxnSetAttrLocked(inode meta.Ino, set uint16, attr *meta.Attr, now time.Time) (*metaWALRecord, int) {
	if attr == nil {
		return nil, -1
	}
	for i, rec := range w.queue {
		if rec == nil || meta.Ino(rec.Inode) != inode || w.recordInflightLocked(rec) {
			continue
		}
		if !canTinyFileTxnRecordSetAttr(rec, set, attr) {
			continue
		}
		txn := cloneMetaWALRecord(rec)
		txn.Supersedes = txn.doneSequences()
		txn.Seq = w.nextSeq
		w.nextSeq++
		txn.Set = set
		finalAttr := *attr
		txn.FinalAttr = &finalAttr
		txn.RecordedAt = now.UnixNano()
		return txn, i
	}
	return nil, -1
}

func (w *metaLocalWAL) TryWriteInline(inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtime time.Time, payload []byte, reader DataReader, tinySafe bool) bool {
	if !tinySafe && (slice.Len < metaWALInlineMinAsyncLen || len(payload) < metaWALInlineMinAsyncLen) {
		return false
	}
	if w == nil || inode == 0 || slice.Id == 0 || slice.Len == 0 || len(payload) < int(slice.Len) || !meta.IsInlineSliceID(slice.Id) {
		return false
	}
	w.mu.Lock()
	pendingReader := w.pendingReader
	if pendingReader == nil && reader != nil {
		pendingReader, _ = reader.(localPendingSliceReader)
		w.pendingReader = pendingReader
	}
	w.mu.Unlock()
	if pendingReader == nil {
		return false
	}
	if mtime.IsZero() {
		mtime = time.Now()
	}

	now := time.Now()
	if tinySafe {
		if w.tryUpgradeTinyFileTxnWrite(inode, indx, off, slice, mtime, payload, now) {
			pendingReader.addLocalPendingSlice(inode, indx, off, slice, payload)
			w.PatchAttr(inode, uint64(indx)*meta.ChunkSize+uint64(off)+uint64(slice.Len), mtime)
			return true
		}
	}
	w.mu.Lock()
	rec := &metaWALRecord{
		Op:         "write_inline",
		Seq:        w.nextSeq,
		Inode:      uint64(inode),
		Indx:       indx,
		Off:        off,
		Slice:      &slice,
		Payload:    append([]byte(nil), payload[:slice.Len]...),
		MtimeUnix:  mtime.Unix(),
		MtimeNsec:  uint32(mtime.Nanosecond()),
		RecordedAt: now.UnixNano(),
	}
	w.nextSeq++
	w.mu.Unlock()

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append write_inline WAL: %s", err)
		return false
	}

	pendingReader.addLocalPendingSlice(inode, indx, off, slice, payload)
	w.PatchAttr(inode, uint64(indx)*meta.ChunkSize+uint64(off)+uint64(slice.Len), mtime)
	w.mu.Lock()
	w.enqueueLocked(rec)
	w.mu.Unlock()
	return true
}

func (w *metaLocalWAL) tryUpgradeTinyFileTxnWrite(inode meta.Ino, indx uint32, off uint32, slice meta.Slice, mtime time.Time, payload []byte, now time.Time) bool {
	if indx != 0 || off != 0 || slice.Off != 0 || slice.Len == 0 || len(payload) < int(slice.Len) || !meta.IsInlineSliceID(slice.Id) {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, rec := range w.queue {
		if rec == nil || meta.Ino(rec.Inode) != inode || w.recordInflightLocked(rec) || !canStartTinyFileTxn(rec) {
			continue
		}
		txn := buildTinyFileTxnRecord(rec, w.nextSeq, indx, off, slice, mtime, payload, nil, 0, now)
		w.nextSeq++
		if err := w.appendOperation(txn); err != nil {
			logger.Warnf("meta-local-wal: append tiny_file_txn write WAL: %s", err)
			return false
		}
		w.queue[i] = txn
		delete(w.tinyFileHolds, inode)
		metaWALTinyFileHoldsTotal.WithLabelValues("upgraded").Inc()
		w.cond.Signal()
		return true
	}
	return false
}

func (w *metaLocalWAL) ReleaseTinyFileHold(inode meta.Ino) {
	if w == nil || inode == 0 {
		return
	}
	w.mu.Lock()
	w.releaseTinyFileHoldLocked(inode)
	w.mu.Unlock()
}

func (w *metaLocalWAL) releaseTinyFileHoldLocked(inode meta.Ino) {
	if _, ok := w.tinyFileHolds[inode]; !ok {
		return
	}
	delete(w.tinyFileHolds, inode)
	metaWALTinyFileHoldsTotal.WithLabelValues("released").Inc()
	w.cond.Broadcast()
}

func buildTinyFileTxnRecord(mknod *metaWALRecord, seq uint64, indx uint32, off uint32, slice meta.Slice, mtime time.Time, payload []byte, finalAttr *meta.Attr, set uint16, now time.Time) *metaWALRecord {
	attr := *mknod.Attr
	txn := &metaWALRecord{
		Op:         "tiny_file_txn",
		Seq:        seq,
		Inode:      mknod.Inode,
		Parent:     mknod.Parent,
		Name:       mknod.Name,
		Typ:        mknod.Typ,
		Mode:       mknod.Mode,
		Cumask:     mknod.Cumask,
		Rdev:       mknod.Rdev,
		Path:       mknod.Path,
		Uid:        mknod.Uid,
		Gids:       append([]uint32(nil), mknod.Gids...),
		Attr:       &attr,
		Indx:       indx,
		Off:        off,
		Slice:      &slice,
		Payload:    append([]byte(nil), payload[:slice.Len]...),
		MtimeUnix:  mtime.Unix(),
		MtimeNsec:  uint32(mtime.Nanosecond()),
		Supersedes: mknod.doneSequences(),
		RecordedAt: now.UnixNano(),
	}
	if finalAttr != nil && set != 0 {
		cp := *finalAttr
		txn.FinalAttr = &cp
		txn.Set = set
	}
	return txn
}

func cloneMetaWALRecord(rec *metaWALRecord) *metaWALRecord {
	if rec == nil {
		return nil
	}
	cp := *rec
	if rec.Slice != nil {
		slice := *rec.Slice
		cp.Slice = &slice
	}
	if rec.Attr != nil {
		attr := *rec.Attr
		cp.Attr = &attr
	}
	if rec.FinalAttr != nil {
		attr := *rec.FinalAttr
		cp.FinalAttr = &attr
	}
	cp.Payload = append([]byte(nil), rec.Payload...)
	cp.Gids = append([]uint32(nil), rec.Gids...)
	cp.Supersedes = append([]uint64(nil), rec.Supersedes...)
	cp.doneSeqs = append([]uint64(nil), rec.doneSeqs...)
	return &cp
}

func (w *metaLocalWAL) GetAttr(inode meta.Ino) (*meta.Attr, bool) {
	if w == nil {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.localAttrVisibleLocked(inode) {
		return nil, false
	}
	attr := w.attrLocked(inode)
	if attr == nil {
		return nil, false
	}
	cp := *attr
	return &cp, true
}

func (w *metaLocalWAL) GetPendingAttr(inode meta.Ino) (*meta.Attr, bool) {
	if w == nil {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.hasPendingInodeLocked(inode) && !w.localAttrVisibleLocked(inode) {
		return nil, false
	}
	attr := w.attrLocked(inode)
	if attr == nil {
		return nil, false
	}
	cp := *attr
	return &cp, true
}

func (w *metaLocalWAL) GetOpenAttr(inode meta.Ino) (*meta.Attr, bool) {
	if w == nil {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.localAttrVisibleLocked(inode) {
		until, ok := w.openAttrUntil[inode]
		if !ok || time.Now().After(until) {
			delete(w.openAttrUntil, inode)
			return nil, false
		}
	}
	attr := w.attrLocked(inode)
	if attr == nil || attr.Typ != meta.TypeFile || !attr.Full {
		return nil, false
	}
	cp := *attr
	return &cp, true
}

func (w *metaLocalWAL) GetPendingCreateAttr(inode meta.Ino) (*meta.Attr, bool) {
	if w == nil || inode == 0 {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.hasPendingCreateLocked(map[meta.Ino]struct{}{inode: {}}) {
		return nil, false
	}
	attr := w.attrLocked(inode)
	if attr == nil || attr.Typ != meta.TypeFile || !attr.Full {
		return nil, false
	}
	cp := *attr
	return &cp, true
}

func (w *metaLocalWAL) localAttrVisibleLocked(inode meta.Ino) bool {
	if w.dirtyAttrs[inode] {
		return true
	}
	until, ok := w.attrVisibleUntil[inode]
	if !ok {
		return false
	}
	if time.Now().Before(until) {
		return true
	}
	delete(w.attrVisibleUntil, inode)
	return false
}

func (w *metaLocalWAL) PatchAttr(inode meta.Ino, length uint64, mtime time.Time) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	pn, ok := w.parents[inode]
	if !ok {
		return false
	}
	entry, ok := w.entries[pn.parent][pn.name]
	if !ok || entry == nil || entry.Attr == nil {
		return false
	}
	cp := *entry.Attr
	cp.Length = length
	if !mtime.IsZero() {
		cp.Mtime = mtime.Unix()
		cp.Mtimensec = uint32(mtime.Nanosecond())
	}
	w.recordAttrForInodeLocked(inode, &cp)
	if w.attrVisibleUntil == nil {
		w.attrVisibleUntil = make(map[meta.Ino]time.Time)
	}
	w.attrVisibleUntil[inode] = time.Now().Add(metaWALAttrStableWindow)
	return true
}

func (w *metaLocalWAL) HasTombstone(parent meta.Ino, name string) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if entries, ok := w.entries[parent]; ok {
		entry, ok := entries[name]
		return ok && entry == nil
	}
	return false
}

func (w *metaLocalWAL) ParentName(inode meta.Ino) (meta.Ino, string, bool) {
	if w == nil {
		return 0, "", false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	pn, ok := w.parents[inode]
	return pn.parent, pn.name, ok
}

func (w *metaLocalWAL) TryRename(parent meta.Ino, name string, newparent meta.Ino, newname string, flags uint32, inode *meta.Ino, attr *meta.Attr) (syscall.Errno, bool) {
	if w == nil || parent != newparent || (flags != 0 && flags != meta.RenameNoReplace) || name == newname {
		return 0, false
	}

	w.mu.Lock()
	src, srcKnown := w.entryStateLocked(parent, name)
	dst, dstKnown := w.entryStateLocked(newparent, newname)
	dstKnownAbsent := (dstKnown && dst == nil) || w.knownDirs[newparent]
	if !srcKnown || src == nil || src.Attr == nil || src.Attr.Typ != meta.TypeFile {
		w.mu.Unlock()
		return 0, false
	}
	if dst != nil && flags&meta.RenameNoReplace != 0 {
		w.mu.Unlock()
		return syscall.EEXIST, true
	}
	if dst != nil || !dstKnownAbsent {
		w.mu.Unlock()
		return 0, false
	}
	rec := &metaWALRecord{
		Op:         "rename",
		Seq:        w.nextSeq,
		Inode:      uint64(src.Inode),
		Parent:     uint64(parent),
		Name:       name,
		NewParent:  uint64(newparent),
		NewName:    newname,
		Flags:      flags,
		RecordedAt: time.Now().UnixNano(),
	}
	w.nextSeq++
	w.mu.Unlock()

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append rename WAL: %s", err)
		return 0, false
	}

	w.mu.Lock()
	w.recordDeleteLocked(parent, name)
	w.recordEntryLocked(newparent, newname, src)
	w.enqueueLocked(rec)
	w.mu.Unlock()

	if inode != nil {
		*inode = src.Inode
	}
	if attr != nil && src.Attr != nil {
		*attr = *src.Attr
	}
	return 0, true
}

func (w *metaLocalWAL) TryUnlink(parent meta.Ino, name string, keepOpenAttr bool, attr *meta.Attr) (syscall.Errno, bool) {
	if w == nil {
		return 0, false
	}

	w.mu.Lock()
	src := w.entryLocked(parent, name)
	if src == nil || src.Attr == nil || src.Attr.Typ != meta.TypeFile {
		w.mu.Unlock()
		return 0, false
	}
	unlinkedAttr := *src.Attr
	if unlinkedAttr.Nlink > 0 {
		unlinkedAttr.Nlink--
	}
	now := time.Now()
	rec := &metaWALRecord{
		Op:         "unlink",
		Seq:        w.nextSeq,
		Inode:      uint64(src.Inode),
		Parent:     uint64(parent),
		Name:       name,
		RecordedAt: now.UnixNano(),
	}
	w.nextSeq++
	w.mu.Unlock()

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append unlink WAL: %s", err)
		return 0, false
	}

	w.mu.Lock()
	w.recordDeleteLocked(parent, name)
	if unlinkedAttr.Nlink == 0 {
		if w.detachedAttrs == nil {
			w.detachedAttrs = make(map[meta.Ino]*meta.Attr)
		}
		openAttr := unlinkedAttr
		w.detachedAttrs[src.Inode] = &openAttr
		if w.detachedAttrOpen == nil {
			w.detachedAttrOpen = make(map[meta.Ino]bool)
		}
		if w.detachedAttrUntil == nil {
			w.detachedAttrUntil = make(map[meta.Ino]time.Time)
		}
		w.detachedAttrOpen[src.Inode] = keepOpenAttr
		if keepOpenAttr {
			delete(w.detachedAttrUntil, src.Inode)
		} else {
			w.detachedAttrUntil[src.Inode] = now.Add(metaWALDetachedAttrTTL)
		}
	}
	if unlinkedAttr.Nlink > 0 {
		w.recordAttrForInodeLocked(src.Inode, &unlinkedAttr)
	}
	w.enqueueLocked(rec)
	w.mu.Unlock()

	if attr != nil {
		*attr = *src.Attr
		attr.Nlink = unlinkedAttr.Nlink
	}
	return 0, true
}

func (w *metaLocalWAL) ReleaseDetachedAttr(inode meta.Ino) {
	if w == nil || inode == 0 {
		return
	}
	w.mu.Lock()
	if w.detachedAttrs[inode] != nil {
		w.detachedAttrOpen[inode] = false
		w.detachedAttrUntil[inode] = time.Now().Add(metaWALDetachedAttrTTL)
	}
	w.mu.Unlock()
}

func (w *metaLocalWAL) TryLink(inode meta.Ino, parent meta.Ino, name string, attr *meta.Attr) (syscall.Errno, bool) {
	if w == nil {
		return 0, false
	}

	w.mu.Lock()
	srcAttr := w.attrLocked(inode)
	parentAttr := w.attrLocked(parent)
	if parent == meta.RootInode && parentAttr == nil {
		parentAttr = &meta.Attr{Typ: meta.TypeDirectory, Mode: 0777, Nlink: 2, Full: true}
	}
	dst, dstKnown := w.entryStateLocked(parent, name)
	dstKnownAbsent := (dstKnown && dst == nil) || w.createdDirs[parent]
	if parentAttr == nil {
		w.mu.Unlock()
		metaWALLinkAdmissionTotal.WithLabelValues("parent_unknown").Inc()
		return 0, false
	}
	if parentAttr.Typ != meta.TypeDirectory || parentAttr.Flags&meta.FlagImmutable != 0 {
		w.mu.Unlock()
		metaWALLinkAdmissionTotal.WithLabelValues("parent_invalid").Inc()
		return 0, false
	}
	if srcAttr == nil {
		w.mu.Unlock()
		metaWALLinkAdmissionTotal.WithLabelValues("source_unknown").Inc()
		return 0, false
	}
	if srcAttr.Typ != meta.TypeFile || srcAttr.Flags&(meta.FlagAppend|meta.FlagImmutable) != 0 {
		w.mu.Unlock()
		metaWALLinkAdmissionTotal.WithLabelValues("source_invalid").Inc()
		return 0, false
	}
	if dst != nil {
		w.mu.Unlock()
		metaWALLinkAdmissionTotal.WithLabelValues("destination_exists").Inc()
		return syscall.EEXIST, true
	}
	if !dstKnownAbsent {
		w.mu.Unlock()
		metaWALLinkAdmissionTotal.WithLabelValues("destination_unknown").Inc()
		return 0, false
	}
	linkedAttr := *srcAttr
	linkedAttr.Nlink++
	now := time.Now()
	linkedAttr.Ctime = now.Unix()
	linkedAttr.Ctimensec = uint32(now.Nanosecond())
	rec := &metaWALRecord{
		Op:         "link",
		Seq:        w.nextSeq,
		Inode:      uint64(inode),
		Parent:     uint64(parent),
		Name:       name,
		RecordedAt: now.UnixNano(),
	}
	w.nextSeq++
	w.mu.Unlock()

	if err := w.appendOperation(rec); err != nil {
		logger.Warnf("meta-local-wal: append link WAL: %s", err)
		metaWALLinkAdmissionTotal.WithLabelValues("wal_append_error").Inc()
		return 0, false
	}

	w.mu.Lock()
	w.recordAttrForInodeLocked(inode, &linkedAttr)
	w.recordEntryLocked(parent, name, &meta.Entry{Inode: inode, Attr: &linkedAttr})
	w.enqueueLocked(rec)
	w.mu.Unlock()

	if attr != nil {
		*attr = linkedAttr
	}
	metaWALLinkAdmissionTotal.WithLabelValues("accepted").Inc()
	return 0, true
}

func (w *metaLocalWAL) ApplyReaddir(parent meta.Ino, entries []*meta.Entry, off int) []*meta.Entry {
	if w == nil {
		return entries
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.entries[parent]; !ok {
		w.entries[parent] = make(map[string]*meta.Entry)
	}
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry == nil || entry.Attr == nil {
			continue
		}
		name := string(entry.Name)
		seen[name] = struct{}{}
		if _, changed := w.entries[parent][name]; changed {
			continue
		}
		w.recordEntryLocked(parent, name, entry)
	}
	over, ok := w.entries[parent]
	if !ok || len(over) == 0 {
		return entries
	}
	out := entries[:0]
	for _, entry := range entries {
		name := string(entry.Name)
		if v, ok := over[name]; ok && v == nil {
			continue
		}
		if v, ok := over[name]; ok && v != nil {
			out = append(out, copyMetaEntry(v))
			continue
		}
		out = append(out, entry)
	}
	if off == 0 {
		names := make([]string, 0, len(over))
		for name, entry := range over {
			if entry == nil {
				continue
			}
			if _, ok := seen[name]; ok {
				continue
			}
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			out = append(out, copyMetaEntry(over[name]))
		}
	}
	return out
}

func (w *metaLocalWAL) HasPendingDirEntries(parent meta.Ino) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, rec := range w.queue {
		if metaWALRecordTouchesDir(rec, parent) {
			return true
		}
	}
	for _, rec := range w.inflight {
		if metaWALRecordTouchesDir(rec, parent) {
			return true
		}
	}
	return false
}

func metaWALRecordTouchesDir(rec *metaWALRecord, parent meta.Ino) bool {
	if rec == nil {
		return false
	}
	switch rec.Op {
	case "mknod", "tiny_file_txn", "unlink", "link":
		return meta.Ino(rec.Parent) == parent
	case "rename":
		return meta.Ino(rec.Parent) == parent || meta.Ino(rec.NewParent) == parent
	default:
		return false
	}
}

func (w *metaLocalWAL) entryLocked(parent meta.Ino, name string) *meta.Entry {
	entry, _ := w.entryStateLocked(parent, name)
	return entry
}

func (w *metaLocalWAL) entryStateLocked(parent meta.Ino, name string) (*meta.Entry, bool) {
	if entries, ok := w.entries[parent]; ok {
		if entry, ok := entries[name]; ok {
			return copyMetaEntry(entry), true
		}
	}
	return nil, false
}

func (w *metaLocalWAL) attrLocked(inode meta.Ino) *meta.Attr {
	pn, ok := w.parents[inode]
	if !ok {
		if until, expiring := w.detachedAttrUntil[inode]; expiring && time.Now().After(until) {
			delete(w.detachedAttrs, inode)
			delete(w.detachedAttrOpen, inode)
			delete(w.detachedAttrUntil, inode)
			return nil
		}
		return w.detachedAttrs[inode]
	}
	entries := w.entries[pn.parent]
	if entries == nil {
		return nil
	}
	entry := entries[pn.name]
	if entry == nil || entry.Attr == nil {
		return nil
	}
	return entry.Attr
}

func (w *metaLocalWAL) recordAttrLocked(inode meta.Ino, attr *meta.Attr) {
	w.recordAttrForInodeLocked(inode, attr)
}

func (w *metaLocalWAL) recordAttrForInodeLocked(inode meta.Ino, attr *meta.Attr) {
	if attr == nil {
		return
	}
	w.ensureAliasIndexLocked()
	cp := *attr
	for pn := range w.aliases[inode] {
		entry := w.entries[pn.parent][pn.name]
		if entry != nil && entry.Inode == inode && entry.Attr != nil {
			*entry.Attr = cp
		}
	}
	if detached := w.detachedAttrs[inode]; detached != nil {
		*detached = cp
	}
}

func (w *metaLocalWAL) recordEntryLocked(parent meta.Ino, name string, entry *meta.Entry) {
	if w.entries == nil {
		w.entries = make(map[meta.Ino]map[string]*meta.Entry)
	}
	w.ensureAliasIndexLocked()
	if _, ok := w.entries[parent]; !ok {
		w.entries[parent] = make(map[string]*meta.Entry)
	}
	cp := copyMetaEntry(entry)
	cp.Name = []byte(name)
	if cp.Attr != nil && w.localAttrVisibleLocked(cp.Inode) {
		if local := w.attrLocked(cp.Inode); local != nil {
			localAttr := *local
			cp.Attr = &localAttr
		}
	}
	pn := metaWALParentName{parent: parent, name: name}
	if old := w.entries[parent][name]; old != nil && old.Inode != cp.Inode {
		w.removeAliasLocked(old.Inode, pn)
	}
	w.entries[parent][name] = cp
	w.addAliasLocked(cp.Inode, pn)
	delete(w.detachedAttrs, cp.Inode)
	delete(w.detachedAttrOpen, cp.Inode)
	delete(w.detachedAttrUntil, cp.Inode)
	w.recordRemoteAttrVisibilityLocked(cp.Inode, cp.Attr)
}

func (w *metaLocalWAL) recordRemoteAttrVisibilityLocked(inode meta.Ino, attr *meta.Attr) {
	if attr == nil {
		return
	}
	switch attr.Typ {
	case meta.TypeDirectory:
		if w.attrVisibleUntil == nil {
			w.attrVisibleUntil = make(map[meta.Ino]time.Time)
		}
		w.attrVisibleUntil[inode] = time.Now().Add(metaWALRemoteDirAttrTTL)
	case meta.TypeFile:
		if w.openAttrUntil == nil {
			w.openAttrUntil = make(map[meta.Ino]time.Time)
		}
		w.openAttrUntil[inode] = time.Now().Add(metaWALRemoteFileOpenTTL)
	}
}

func (w *metaLocalWAL) recordDeleteLocked(parent meta.Ino, name string) {
	if w.entries == nil {
		w.entries = make(map[meta.Ino]map[string]*meta.Entry)
	}
	if _, ok := w.entries[parent]; !ok {
		w.entries[parent] = make(map[string]*meta.Entry)
	}
	w.ensureAliasIndexLocked()
	if entry := w.entries[parent][name]; entry != nil {
		w.removeAliasLocked(entry.Inode, metaWALParentName{parent: parent, name: name})
		if len(w.aliases[entry.Inode]) == 0 {
			delete(w.createdDirs, entry.Inode)
			delete(w.dirtyAttrs, entry.Inode)
			delete(w.attrVisibleUntil, entry.Inode)
			delete(w.openAttrUntil, entry.Inode)
		}
	}
	w.entries[parent][name] = nil
}

func (w *metaLocalWAL) ensureAliasIndexLocked() {
	if w.aliases != nil {
		return
	}
	w.aliases = make(map[meta.Ino]map[metaWALParentName]struct{})
	if w.parents == nil {
		w.parents = make(map[meta.Ino]metaWALParentName)
	}
	for parent, entries := range w.entries {
		for name, entry := range entries {
			if entry == nil || entry.Inode == 0 {
				continue
			}
			pn := metaWALParentName{parent: parent, name: name}
			aliases := w.aliases[entry.Inode]
			if aliases == nil {
				aliases = make(map[metaWALParentName]struct{})
				w.aliases[entry.Inode] = aliases
			}
			aliases[pn] = struct{}{}
			if _, ok := w.parents[entry.Inode]; !ok {
				w.parents[entry.Inode] = pn
			}
		}
	}
}

func (w *metaLocalWAL) addAliasLocked(inode meta.Ino, pn metaWALParentName) {
	if inode == 0 {
		return
	}
	w.ensureAliasIndexLocked()
	aliases := w.aliases[inode]
	if aliases == nil {
		aliases = make(map[metaWALParentName]struct{})
		w.aliases[inode] = aliases
	}
	aliases[pn] = struct{}{}
	w.parents[inode] = pn
}

func (w *metaLocalWAL) removeAliasLocked(inode meta.Ino, pn metaWALParentName) {
	w.ensureAliasIndexLocked()
	aliases := w.aliases[inode]
	delete(aliases, pn)
	if len(aliases) == 0 {
		delete(w.aliases, inode)
		delete(w.parents, inode)
		return
	}
	if primary, ok := w.parents[inode]; ok && primary == pn {
		for next := range aliases {
			w.parents[inode] = next
			break
		}
	}
}

func copyMetaEntry(entry *meta.Entry) *meta.Entry {
	if entry == nil {
		return nil
	}
	cp := *entry
	if entry.Name != nil {
		cp.Name = append([]byte(nil), entry.Name...)
	}
	if entry.Attr != nil {
		attr := *entry.Attr
		cp.Attr = &attr
	}
	return &cp
}
