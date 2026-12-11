//go:build !windows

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

package localexec

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	journalFileName        = "local-exec-v1.wal"
	journalMagic           = uint32(0x3145584c) // "LXE1" in little endian
	journalVersion         = uint16(1)
	journalHeader          = 24
	maxFramePayload        = 4 << 20
	journalCheckpointBytes = 64 << 20
)

type recordKind uint16

const (
	recordUpsert recordKind = iota + 1
	recordDelete
	recordLink
	recordEnsureDir
	recordDirMeta
	recordDone
	recordOpaqueDir
)

var errSourceChanged = errors.New("local-exec source changed while replicating")

var errUpperWatcherUnsupported = errors.New("upper watcher is unsupported")
var errIncrementalNeedsFullScan = errors.New("incremental scan requires full scan")

const recoveryScanInterval = 30 * time.Second

type upperWatcher interface {
	Close() error
}

type dirtyPath struct {
	path      string
	recursive bool
}

// Config describes a persistent local upper and an independent replication
// target. TargetDir must not be used as an active OverlayFS lower while the
// reconciler is running.
type Config struct {
	UpperDir     string
	TargetDir    string
	JournalDir   string
	ScanInterval time.Duration
	ExcludePaths []string
	OnError      func(error)
}

type record struct {
	Seq        uint64
	Kind       recordKind
	Path       string
	LinkTarget string
}

type fingerprint struct {
	Mode       uint32
	Size       int64
	MtimeNsec  int64
	CtimeNsec  int64
	Dev        uint64
	Ino        uint64
	Rdev       uint64
	Digest     uint32
	LinkTarget string
}

type snapshotEntry struct {
	path        string
	fingerprint fingerprint
	kind        recordKind
	linkTarget  string
	depth       int
}

type inodeKey struct {
	dev uint64
	ino uint64
}

// Replicator durably journals upper-tree changes and applies them to TargetDir
// through a single ordered worker. UpperDir remains the local authority across
// crashes; journal replay and a fresh scan converge the target after restart.
type Replicator struct {
	conf Config

	journalMu       sync.Mutex
	journal         *os.File
	checkpointAt    int64
	checkpointBytes int64

	scanMu   sync.Mutex
	mu       sync.Mutex
	next     uint64
	queue    []*record
	known    map[string]recordKind
	seen     map[string]fingerprint
	watcher  upperWatcher
	dirty    map[string]bool
	dirtyAll bool

	started        bool
	closing        bool
	inflight       bool
	draining       bool
	foregroundBusy bool
	lastActivity   time.Time
	lastErr        error

	wake                 chan struct{}
	changed              chan struct{}
	activity             chan struct{}
	stopScan             chan struct{}
	scanDone             chan struct{}
	stopWorker           chan struct{}
	workerDone           chan struct{}
	closeOnce            sync.Once
	reportMu             sync.Mutex
	reportLast           string
	reportAt             time.Time
	scanCount            atomic.Uint64
	incrementalScanCount atomic.Uint64
	snapshotCount        atomic.Uint64
}

// New opens and validates the journal. Corrupt complete frames fail closed;
// only an incomplete tail is truncated.
func New(conf Config) (*Replicator, error) {
	if conf.ScanInterval <= 0 {
		conf.ScanInterval = 250 * time.Millisecond
	}
	var err error
	if conf.UpperDir, err = cleanAbsDir(conf.UpperDir); err != nil {
		return nil, fmt.Errorf("upper dir: %w", err)
	}
	if conf.TargetDir, err = cleanAbsDir(conf.TargetDir); err != nil {
		return nil, fmt.Errorf("target dir: %w", err)
	}
	if conf.JournalDir, err = cleanAbsDir(conf.JournalDir); err != nil {
		return nil, fmt.Errorf("journal dir: %w", err)
	}
	if pathsOverlap(conf.UpperDir, conf.TargetDir) || pathsOverlap(conf.UpperDir, conf.JournalDir) || pathsOverlap(conf.TargetDir, conf.JournalDir) {
		return nil, errors.New("upper, target, and journal directories must not overlap")
	}
	for i, path := range conf.ExcludePaths {
		clean, err := cleanRelative(path)
		if err != nil {
			return nil, fmt.Errorf("exclude path %q: %w", path, err)
		}
		conf.ExcludePaths[i] = clean
	}
	if err := os.MkdirAll(conf.UpperDir, 0700); err != nil {
		return nil, fmt.Errorf("create upper dir: %w", err)
	}
	if err := os.MkdirAll(conf.TargetDir, 0700); err != nil {
		return nil, fmt.Errorf("create target dir: %w", err)
	}
	if err := os.MkdirAll(conf.JournalDir, 0700); err != nil {
		return nil, fmt.Errorf("create journal dir: %w", err)
	}

	path := filepath.Join(conf.JournalDir, journalFileName)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open journal: %w", err)
	}
	operations, done, known, maxSeq, validSize, err := readJournal(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Truncate(validSize); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("truncate journal tail: %w", err)
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("seek journal: %w", err)
	}
	if err := syncDirectory(conf.JournalDir); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("sync journal directory: %w", err)
	}

	r := &Replicator{
		conf:            conf,
		journal:         file,
		checkpointBytes: journalCheckpointBytes,
		next:            maxSeq + 1,
		known:           known,
		seen:            make(map[string]fingerprint),
		dirty:           make(map[string]bool),
		wake:            make(chan struct{}, 1),
		changed:         make(chan struct{}, 1),
		activity:        make(chan struct{}, 1),
		stopScan:        make(chan struct{}),
		scanDone:        make(chan struct{}),
		stopWorker:      make(chan struct{}),
		workerDone:      make(chan struct{}),
	}
	for _, rec := range operations {
		if !done[rec.Seq] {
			r.queue = append(r.queue, rec)
		}
	}
	return r, nil
}

func cleanAbsDir(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("path is empty")
	}
	return filepath.Abs(filepath.Clean(path))
}

func pathsOverlap(a, b string) bool {
	contains := func(parent, child string) bool {
		rel, err := filepath.Rel(parent, child)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
	}
	return contains(a, b) || contains(b, a)
}

func cleanRelative(path string) (string, error) {
	path = filepath.ToSlash(filepath.Clean(strings.TrimSpace(path)))
	path = strings.TrimPrefix(path, "./")
	if path == "" || path == "." || path == ".." || strings.HasPrefix(path, "../") || strings.HasPrefix(path, "/") {
		return "", errors.New("path must be a non-empty relative path")
	}
	return path, nil
}

// Start replays pending operations, records the current upper state, and starts
// event-coalesced scanning and ordered replication.
func (r *Replicator) Start() error {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return nil
	}
	if r.closing {
		r.mu.Unlock()
		return errors.New("replicator is closing")
	}
	r.started = true
	r.mu.Unlock()

	watcher, err := newUpperWatcher(r.conf.UpperDir, r.excluded, r.noteActivity)
	if err != nil && !errors.Is(err, errUpperWatcherUnsupported) {
		r.mu.Lock()
		r.started = false
		r.mu.Unlock()
		return fmt.Errorf("watch local-exec upper: %w", err)
	}
	r.watcher = watcher
	if err := r.Scan(); err != nil {
		if watcher != nil {
			_ = watcher.Close()
			r.watcher = nil
		}
		r.mu.Lock()
		r.started = false
		r.mu.Unlock()
		return err
	}
	go r.worker()
	go r.scanLoop()
	r.signalWake()
	return nil
}

func (r *Replicator) scanLoop() {
	defer close(r.scanDone)
	if r.watcher == nil {
		r.periodicScanLoop()
		return
	}

	recovery := time.NewTicker(recoveryScanInterval)
	defer recovery.Stop()
	var timer *time.Timer
	var timerC <-chan time.Time
	resetTimer := func(delay time.Duration) {
		if delay < time.Millisecond {
			delay = time.Millisecond
		}
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(delay)
		}
		timerC = timer.C
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		select {
		case <-r.activity:
			r.mu.Lock()
			remaining := r.conf.ScanInterval - time.Since(r.lastActivity)
			r.mu.Unlock()
			resetTimer(remaining)
		case <-timerC:
			timerC = nil
			r.mu.Lock()
			remaining := r.conf.ScanInterval - time.Since(r.lastActivity)
			r.mu.Unlock()
			if remaining > 0 {
				resetTimer(remaining)
				continue
			}
			r.scanAfterBurst()
		case <-recovery.C:
			r.mu.Lock()
			busy := r.foregroundBusy
			r.mu.Unlock()
			if !busy {
				r.runScan()
			}
		case <-r.stopScan:
			return
		}
	}
}

func (r *Replicator) periodicScanLoop() {
	ticker := time.NewTicker(r.conf.ScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.runScan()
		case <-r.stopScan:
			return
		}
	}
}

func (r *Replicator) noteActivity(path string, recursive bool) {
	r.mu.Lock()
	r.foregroundBusy = true
	r.lastActivity = time.Now()
	if path == "" {
		r.dirtyAll = true
	} else if path != "." {
		path = filepath.ToSlash(filepath.Clean(path))
		r.dirty[path] = r.dirty[path] || recursive
		if parent := filepath.ToSlash(filepath.Dir(path)); parent != "." {
			r.dirty[parent] = r.dirty[parent]
		}
	}
	r.mu.Unlock()
	select {
	case r.activity <- struct{}{}:
	default:
	}
}

func (r *Replicator) scanAfterBurst() {
	r.mu.Lock()
	startedAt := r.lastActivity
	dirtyAll := r.dirtyAll
	dirty := make(map[string]bool, len(r.dirty))
	for path, recursive := range r.dirty {
		dirty[path] = recursive
	}
	r.dirtyAll = false
	clear(r.dirty)
	r.mu.Unlock()
	if dirtyAll {
		r.runScan()
	} else if len(dirty) > 0 {
		if err := r.ScanDirty(dirty); err != nil {
			if errors.Is(err, errIncrementalNeedsFullScan) {
				r.runScan()
			} else {
				r.recordScanError(err)
			}
		}
	}
	r.mu.Lock()
	if !r.lastActivity.After(startedAt) {
		r.foregroundBusy = false
	}
	stillBusy := r.foregroundBusy
	r.mu.Unlock()
	if stillBusy {
		select {
		case r.activity <- struct{}{}:
		default:
		}
		return
	}
	r.signalWake()
}

func (r *Replicator) runScan() {
	if err := r.Scan(); err != nil {
		r.recordScanError(err)
	}
}

func (r *Replicator) recordScanError(err error) {
	r.mu.Lock()
	r.lastErr = err
	r.mu.Unlock()
	r.reportError(err)
	r.signalChanged()
}

// Scan appends one durable, ordered batch describing changes in UpperDir.
func (r *Replicator) Scan() error {
	r.scanMu.Lock()
	defer r.scanMu.Unlock()
	return r.scanLocked()
}

func (r *Replicator) scanLocked() error {
	r.scanCount.Add(1)

	r.mu.Lock()
	seen := cloneFingerprints(r.seen)
	known := cloneKnown(r.known)
	r.mu.Unlock()
	entries, current, err := r.scanUpper()
	if err != nil {
		return err
	}

	changes := make([]snapshotEntry, 0, len(entries))
	active := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if entry.kind != recordDelete {
			active[entry.path] = true
		}
		if previous, ok := seen[entry.path]; !ok || previous != entry.fingerprint {
			changes = append(changes, entry)
		}
	}
	for path := range known {
		if !active[path] {
			if _, represented := current[path]; !represented {
				changes = append(changes, snapshotEntry{path: path, kind: recordDelete, depth: pathDepth(path)})
			}
		}
	}
	for path := range seen {
		if _, exists := current[path]; !exists {
			changes = append(changes, snapshotEntry{path: path, kind: recordDelete, depth: pathDepth(path)})
		}
	}
	return r.journalChanges(changes, current)
}

// ScanDirty appends changes for paths reported by the upper-tree watcher. A
// periodic full Scan remains the recovery authority for dropped events.
func (r *Replicator) ScanDirty(dirty map[string]bool) error {
	r.scanMu.Lock()
	defer r.scanMu.Unlock()
	r.incrementalScanCount.Add(1)

	roots, err := r.normalizeDirtyPaths(dirty)
	if err != nil || len(roots) == 0 {
		return err
	}
	r.mu.Lock()
	seen := cloneFingerprints(r.seen)
	known := cloneKnown(r.known)
	r.mu.Unlock()

	current := cloneFingerprints(seen)
	entries := make(map[string]snapshotEntry)
	scanned := make(map[string]bool)
	hardlinks := make(map[inodeKey]string)
	aliases := make(map[inodeKey][]string)
	for path, fp := range seen {
		if !os.FileMode(fp.Mode).IsRegular() {
			continue
		}
		key := inodeKey{dev: fp.Dev, ino: fp.Ino}
		aliases[key] = append(aliases[key], path)
		if fp.LinkTarget == "" {
			hardlinks[key] = path
		}
	}

	keys := make([]inodeKey, 0)
	queuedKeys := make(map[inodeKey]bool)
	capture := func(path string, info os.FileInfo) error {
		scanned[path] = true
		entry, key, linked, err := r.snapshotPath(path, info, hardlinks)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		current[path] = entry.fingerprint
		entries[path] = entry
		if linked && !queuedKeys[key] {
			queuedKeys[key] = true
			keys = append(keys, key)
		}
		return nil
	}

	scopes := make([]dirtyPath, 0, len(roots))
	for _, root := range roots {
		scopes = append(scopes, root)
		removeSnapshotScope(current, root)
		if err := r.scanDirtyPath(root, capture); err != nil {
			return err
		}
	}

	// A write through any hardlink changes every alias without necessarily
	// producing an event for every directory entry. Expand only those inode
	// groups, using the previous snapshot as the alias index.
	for len(keys) > 0 {
		key := keys[0]
		keys = keys[1:]
		for _, path := range aliases[key] {
			if scanned[path] || r.excluded(path) {
				continue
			}
			scanned[path] = true
			scope := dirtyPath{path: path}
			scopes = append(scopes, scope)
			removeSnapshotScope(current, scope)
			info, err := os.Lstat(filepath.Join(r.conf.UpperDir, filepath.FromSlash(path)))
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return err
			}
			if err := capture(path, info); err != nil {
				return err
			}
		}
	}

	changes := make([]snapshotEntry, 0, len(entries))
	for path, entry := range entries {
		if previous, ok := seen[path]; !ok || previous != entry.fingerprint {
			changes = append(changes, entry)
		} else if entry.kind == recordDelete {
			if _, active := known[path]; active {
				changes = append(changes, entry)
			}
		}
	}
	scopeIndex := newDirtyScopeIndex(scopes)
	for path := range seen {
		if scopeIndex.includes(path) {
			if _, exists := current[path]; !exists {
				changes = append(changes, snapshotEntry{path: path, kind: recordDelete, depth: pathDepth(path)})
			}
		}
	}
	for path := range known {
		if scopeIndex.includes(path) {
			if _, exists := current[path]; !exists {
				changes = append(changes, snapshotEntry{path: path, kind: recordDelete, depth: pathDepth(path)})
			}
		}
	}
	return r.journalChanges(changes, current)
}

func (r *Replicator) normalizeDirtyPaths(dirty map[string]bool) ([]dirtyPath, error) {
	combined := make(map[string]bool, len(dirty))
	for path, recursive := range dirty {
		clean, err := cleanRelative(path)
		if err != nil {
			return nil, err
		}
		if r.excluded(clean) {
			continue
		}
		combined[clean] = combined[clean] || recursive
	}
	roots := make([]dirtyPath, 0, len(combined))
	for path, recursive := range combined {
		roots = append(roots, dirtyPath{path: path, recursive: recursive})
	}
	sort.Slice(roots, func(i, j int) bool {
		if roots[i].depth() != roots[j].depth() {
			return roots[i].depth() < roots[j].depth()
		}
		return roots[i].path < roots[j].path
	})
	selected := roots[:0]
	recursiveParents := make(map[string]bool)
	for _, root := range roots {
		covered := recursiveParents[root.path]
		for parent := filepath.ToSlash(filepath.Dir(root.path)); !covered && parent != "."; parent = filepath.ToSlash(filepath.Dir(parent)) {
			covered = recursiveParents[parent]
		}
		if !covered {
			selected = append(selected, root)
			if root.recursive {
				recursiveParents[root.path] = true
			}
		}
	}
	return selected, nil
}

func (path dirtyPath) depth() int {
	return pathDepth(path.path)
}

func pathInScope(path string, scope dirtyPath) bool {
	return path == scope.path || scope.recursive && strings.HasPrefix(path, scope.path+"/")
}

type dirtyScopeIndex struct {
	exact     map[string]bool
	recursive map[string]bool
}

func newDirtyScopeIndex(scopes []dirtyPath) dirtyScopeIndex {
	index := dirtyScopeIndex{
		exact:     make(map[string]bool, len(scopes)),
		recursive: make(map[string]bool),
	}
	for _, scope := range scopes {
		index.exact[scope.path] = true
		if scope.recursive {
			index.recursive[scope.path] = true
		}
	}
	return index
}

func (index dirtyScopeIndex) includes(path string) bool {
	if index.exact[path] {
		return true
	}
	for parent := filepath.ToSlash(filepath.Dir(path)); parent != "."; parent = filepath.ToSlash(filepath.Dir(parent)) {
		if index.recursive[parent] {
			return true
		}
	}
	return false
}

func removeSnapshotScope(snapshot map[string]fingerprint, scope dirtyPath) {
	delete(snapshot, scope.path)
	if !scope.recursive {
		return
	}
	prefix := scope.path + "/"
	for path := range snapshot {
		if strings.HasPrefix(path, prefix) {
			delete(snapshot, path)
		}
	}
}

func (r *Replicator) scanDirtyPath(root dirtyPath, capture func(string, os.FileInfo) error) error {
	path := filepath.Join(r.conf.UpperDir, filepath.FromSlash(root.path))
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !root.recursive || !info.IsDir() {
		return capture(root.path, info)
	}
	return filepath.WalkDir(path, func(path string, dirEntry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		rel, err := filepath.Rel(r.conf.UpperDir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if r.excluded(rel) {
			if dirEntry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := os.Lstat(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		return capture(rel, info)
	})
}

func (r *Replicator) journalChanges(changes []snapshotEntry, current map[string]fingerprint) error {
	changes = deduplicateChanges(changes)
	orderChanges(changes)

	records := make([]*record, 0, len(changes)*2)
	dirMeta := make([]*record, 0)
	for _, change := range changes {
		if change.kind == recordEnsureDir || change.kind == recordOpaqueDir {
			records = append(records, &record{Kind: recordEnsureDir, Path: change.path})
			if change.kind == recordOpaqueDir {
				records = append(records, &record{Kind: recordOpaqueDir, Path: change.path})
			}
			dirMeta = append(dirMeta, &record{Kind: recordDirMeta, Path: change.path})
			continue
		}
		if change.kind != recordDelete {
			records = append(records, &record{Kind: change.kind, Path: change.path, LinkTarget: change.linkTarget})
		}
	}
	for i := len(dirMeta) - 1; i >= 0; i-- {
		records = append(records, dirMeta[i])
	}
	for _, change := range changes {
		if change.kind == recordDelete {
			records = append(records, &record{Kind: recordDelete, Path: change.path})
		}
	}
	if err := r.appendOperations(records); err != nil {
		return err
	}

	r.mu.Lock()
	r.seen = current
	for _, rec := range records {
		r.updateKnownLocked(rec)
	}
	r.mu.Unlock()
	return nil
}

func (r *Replicator) scanUpper() ([]snapshotEntry, map[string]fingerprint, error) {
	entries := make([]snapshotEntry, 0)
	current := make(map[string]fingerprint)
	hardlinks := make(map[inodeKey]string)
	err := filepath.WalkDir(r.conf.UpperDir, func(path string, dirEntry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == r.conf.UpperDir {
			return nil
		}
		rel, err := filepath.Rel(r.conf.UpperDir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if r.excluded(rel) {
			if dirEntry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := os.Lstat(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		entry, _, _, err := r.snapshotPath(rel, info, hardlinks)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		current[rel] = entry.fingerprint
		entries = append(entries, entry)
		return nil
	})
	return entries, current, err
}

func (r *Replicator) snapshotPath(path string, info os.FileInfo, hardlinks map[inodeKey]string) (snapshotEntry, inodeKey, bool, error) {
	r.snapshotCount.Add(1)
	absolute := filepath.Join(r.conf.UpperDir, filepath.FromSlash(path))
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return snapshotEntry{}, inodeKey{}, false, fmt.Errorf("lstat %s returned unsupported stat type", absolute)
	}
	fp := fingerprint{
		Mode:      uint32(info.Mode()),
		Size:      info.Size(),
		MtimeNsec: info.ModTime().UnixNano(),
		CtimeNsec: statChangeTime(stat),
		Dev:       uint64(stat.Dev),
		Ino:       stat.Ino,
		Rdev:      uint64(stat.Rdev),
	}
	entry := snapshotEntry{path: path, fingerprint: fp, kind: recordUpsert, depth: pathDepth(path)}
	var key inodeKey
	linked := false
	if isWhiteout(info, stat) {
		entry.kind = recordDelete
	} else if info.IsDir() {
		if redirect, err := OverlayRedirect(absolute); err != nil {
			return snapshotEntry{}, inodeKey{}, false, err
		} else if redirect != "" {
			return snapshotEntry{}, inodeKey{}, false, fmt.Errorf("overlay redirect directory %q is not supported", path)
		}
		opaque, err := OverlayOpaque(absolute)
		if err != nil {
			return snapshotEntry{}, inodeKey{}, false, err
		}
		if opaque {
			entry.kind = recordOpaqueDir
		} else {
			entry.kind = recordEnsureDir
		}
	} else if info.Mode()&os.ModeSymlink != 0 {
		target, err := os.Readlink(absolute)
		if err != nil {
			return snapshotEntry{}, inodeKey{}, false, err
		}
		entry.fingerprint.LinkTarget = target
	} else if info.Mode().IsRegular() && stat.Nlink > 1 {
		key = inodeKey{dev: uint64(stat.Dev), ino: stat.Ino}
		linked = true
		first := hardlinks[key]
		if first != "" && first != path && !r.sameUpperInode(first, key) {
			delete(hardlinks, key)
			first = ""
		}
		if first == "" {
			hardlinks[key] = path
		} else if first != path {
			entry.kind = recordLink
			entry.linkTarget = first
			entry.fingerprint.LinkTarget = first
		}
	}
	if info.Mode().IsRegular() && info.Size() <= 64<<10 {
		digest, err := checksumSmallFile(absolute)
		if err != nil {
			return snapshotEntry{}, inodeKey{}, false, err
		}
		entry.fingerprint.Digest = digest
	}
	return entry, key, linked, nil
}

func (r *Replicator) sameUpperInode(path string, key inodeKey) bool {
	info, err := os.Lstat(filepath.Join(r.conf.UpperDir, filepath.FromSlash(path)))
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && uint64(stat.Dev) == key.dev && stat.Ino == key.ino
}

func checksumSmallFile(path string) (uint32, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = file.Close() }()
	hash := crc32.NewIEEE()
	if _, err := io.Copy(hash, file); err != nil {
		return 0, err
	}
	return hash.Sum32(), nil
}

func (r *Replicator) excluded(path string) bool {
	for _, excluded := range r.conf.ExcludePaths {
		if path == excluded || strings.HasPrefix(path, excluded+"/") {
			return true
		}
	}
	return false
}

func isWhiteout(info os.FileInfo, stat *syscall.Stat_t) bool {
	return info.Mode()&os.ModeCharDevice != 0 && stat.Rdev == 0
}

func pathDepth(path string) int {
	return strings.Count(path, "/") + 1
}

func deduplicateChanges(changes []snapshotEntry) []snapshotEntry {
	byPath := make(map[string]snapshotEntry, len(changes))
	for _, change := range changes {
		previous, exists := byPath[change.path]
		if !exists || previous.kind != recordDelete || change.kind != recordDelete {
			byPath[change.path] = change
		}
	}
	out := make([]snapshotEntry, 0, len(byPath))
	for _, change := range byPath {
		out = append(out, change)
	}
	return out
}

func orderChanges(changes []snapshotEntry) {
	category := func(entry snapshotEntry) int {
		switch entry.kind {
		case recordEnsureDir, recordOpaqueDir:
			return 0
		case recordUpsert:
			return 1
		case recordLink:
			return 2
		default:
			return 3
		}
	}
	sort.Slice(changes, func(i, j int) bool {
		ci, cj := category(changes[i]), category(changes[j])
		if ci != cj {
			return ci < cj
		}
		if ci == 3 && changes[i].depth != changes[j].depth {
			return changes[i].depth > changes[j].depth
		}
		if changes[i].depth != changes[j].depth {
			if ci == 1 || ci == 2 {
				return changes[i].depth > changes[j].depth
			}
			return changes[i].depth < changes[j].depth
		}
		return changes[i].path < changes[j].path
	})
}

func cloneFingerprints(input map[string]fingerprint) map[string]fingerprint {
	out := make(map[string]fingerprint, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func cloneKnown(input map[string]recordKind) map[string]recordKind {
	out := make(map[string]recordKind, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func (r *Replicator) appendOperations(records []*record) error {
	if len(records) == 0 {
		return nil
	}
	r.mu.Lock()
	for _, rec := range records {
		rec.Seq = r.next
		r.next++
	}
	r.mu.Unlock()

	var batch bytes.Buffer
	for _, rec := range records {
		frame, err := encodeFrame(rec)
		if err != nil {
			return err
		}
		batch.Write(frame)
	}
	r.journalMu.Lock()
	_, err := r.journal.Write(batch.Bytes())
	if err == nil {
		err = r.journal.Sync()
	}
	r.journalMu.Unlock()
	if err != nil {
		return fmt.Errorf("append local-exec journal: %w", err)
	}

	r.mu.Lock()
	r.queue = append(r.queue, records...)
	r.mu.Unlock()
	r.signalWake()
	r.signalChanged()
	return nil
}

func (r *Replicator) worker() {
	defer close(r.workerDone)
	for {
		rec := r.nextRecord()
		if rec == nil {
			select {
			case <-r.wake:
				continue
			case <-r.stopWorker:
				return
			}
		}
		err := r.apply(rec)
		if err != nil {
			r.mu.Lock()
			r.inflight = false
			r.lastErr = err
			r.mu.Unlock()
			r.reportError(err)
			r.signalChanged()
			select {
			case <-time.After(25 * time.Millisecond):
				r.signalWake()
			case <-r.stopWorker:
				return
			}
			continue
		}
		if err := r.appendDone(rec.Seq); err != nil {
			r.mu.Lock()
			r.inflight = false
			r.lastErr = err
			r.mu.Unlock()
			r.reportError(err)
			r.signalChanged()
			select {
			case <-time.After(25 * time.Millisecond):
				r.signalWake()
			case <-r.stopWorker:
				return
			}
			continue
		}
		r.mu.Lock()
		if len(r.queue) > 0 && r.queue[0].Seq == rec.Seq {
			r.queue = r.queue[1:]
		}
		r.inflight = false
		r.lastErr = nil
		drained := len(r.queue) == 0
		r.mu.Unlock()
		r.signalChanged()
		if drained {
			r.maybeCheckpointAfterDrain()
		}
	}
}

func (r *Replicator) maybeCheckpointAfterDrain() {
	// The worker checkpoint is opportunistic. Flush holds scanMu while it waits
	// for this worker to drain and performs its own checkpoint before returning.
	// Waiting here would deadlock the worker and Flush behind each other.
	if !r.scanMu.TryLock() {
		return
	}
	defer r.scanMu.Unlock()
	r.mu.Lock()
	idle := r.started && !r.closing && len(r.queue) == 0 && !r.inflight
	r.mu.Unlock()
	if !idle {
		return
	}
	if err := r.maybeCheckpointJournal(); err != nil {
		r.reportError(fmt.Errorf("checkpoint local-exec journal: %w", err))
	}
}

func (r *Replicator) nextRecord() *record {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inflight || len(r.queue) == 0 || (r.foregroundBusy && !r.draining) {
		return nil
	}
	r.inflight = true
	return r.queue[0]
}

func (r *Replicator) appendDone(seq uint64) error {
	frame, err := encodeFrame(&record{Seq: seq, Kind: recordDone})
	if err != nil {
		return err
	}
	r.journalMu.Lock()
	_, err = r.journal.Write(frame)
	r.journalMu.Unlock()
	if err != nil {
		return fmt.Errorf("append local-exec completion: %w", err)
	}
	return nil
}

func (r *Replicator) apply(rec *record) error {
	source := filepath.Join(r.conf.UpperDir, filepath.FromSlash(rec.Path))
	target := filepath.Join(r.conf.TargetDir, filepath.FromSlash(rec.Path))
	info, err := os.Lstat(source)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if rec.Kind == recordDelete {
		if err == nil {
			stat, _ := info.Sys().(*syscall.Stat_t)
			if stat == nil || !isWhiteout(info, stat) {
				return nil
			}
		}
		return removeTarget(target)
	}
	if os.IsNotExist(err) {
		return removeTarget(target)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("lstat %s returned unsupported stat type", source)
	}
	if isWhiteout(info, stat) {
		return removeTarget(target)
	}

	switch rec.Kind {
	case recordEnsureDir:
		return ensureTargetDir(target)
	case recordOpaqueDir:
		return r.applyOpaqueDir(source, target, info, stat)
	case recordDirMeta:
		if !info.IsDir() {
			return nil
		}
		if err := ensureTargetDir(target); err != nil {
			return err
		}
		return applyMetadata(source, target, info, stat, false)
	case recordLink:
		return r.applyLink(rec, source, target)
	case recordUpsert:
		return r.applyUpsert(rec, source, target, info, stat)
	default:
		return fmt.Errorf("unsupported local-exec record kind %d", rec.Kind)
	}
}

func (r *Replicator) applyOpaqueDir(source, target string, info os.FileInfo, stat *syscall.Stat_t) error {
	if !info.IsDir() {
		return fmt.Errorf("opaque overlay entry %s is not a directory", source)
	}
	if err := ensureTargetDir(target); err != nil {
		return err
	}
	sourceEntries, err := os.ReadDir(source)
	if err != nil {
		return err
	}
	wanted := make(map[string]struct{}, len(sourceEntries))
	for _, entry := range sourceEntries {
		childInfo, err := os.Lstat(filepath.Join(source, entry.Name()))
		if err != nil {
			return err
		}
		childStat, _ := childInfo.Sys().(*syscall.Stat_t)
		if childStat != nil && isWhiteout(childInfo, childStat) {
			continue
		}
		wanted[entry.Name()] = struct{}{}
	}
	targetEntries, err := os.ReadDir(target)
	if err != nil {
		return err
	}
	for _, entry := range targetEntries {
		if _, ok := wanted[entry.Name()]; ok {
			continue
		}
		if err := os.RemoveAll(filepath.Join(target, entry.Name())); err != nil {
			return err
		}
	}
	return applyMetadata(source, target, info, stat, false)
}

func removeTarget(target string) error {
	err := os.RemoveAll(target)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func ensureTargetDir(target string) error {
	if info, err := os.Lstat(target); err == nil && !info.IsDir() {
		if err := os.RemoveAll(target); err != nil {
			return err
		}
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	return os.MkdirAll(target, 0700)
}

func (r *Replicator) applyLink(rec *record, source, target string) error {
	linkTarget := filepath.Join(r.conf.TargetDir, filepath.FromSlash(rec.LinkTarget))
	if _, err := os.Stat(linkTarget); err != nil {
		if os.IsNotExist(err) {
			info, stat, statErr := lstatWithStat(source)
			if statErr != nil {
				return statErr
			}
			return r.copyRegular(rec, source, target, info, stat)
		}
		return err
	}
	if info, err := os.Lstat(target); err == nil {
		targetInfo, targetErr := os.Stat(target)
		linkInfo, linkErr := os.Stat(linkTarget)
		if targetErr == nil && linkErr == nil && os.SameFile(targetInfo, linkInfo) {
			return nil
		}
		if info.IsDir() {
			if err := os.RemoveAll(target); err != nil {
				return err
			}
		} else if err := os.Remove(target); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	return os.Link(linkTarget, target)
}

func lstatWithStat(path string) (os.FileInfo, *syscall.Stat_t, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, nil, fmt.Errorf("lstat %s returned unsupported stat type", path)
	}
	return info, stat, nil
}

func (r *Replicator) applyUpsert(rec *record, source, target string, info os.FileInfo, stat *syscall.Stat_t) error {
	if info.Mode().IsRegular() {
		return r.copyRegular(rec, source, target, info, stat)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return copySymlink(source, target, info, stat, rec.Seq)
	}
	if info.IsDir() {
		if err := ensureTargetDir(target); err != nil {
			return err
		}
		return applyMetadata(source, target, info, stat, false)
	}
	return copySpecial(source, target, info, stat)
}

func (r *Replicator) copyRegular(rec *record, source, target string, info os.FileInfo, stat *syscall.Stat_t) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() { _ = input.Close() }()
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(target), fmt.Sprintf(".%s.localexec-%d.tmp", filepath.Base(target), rec.Seq))
	output, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = output.Close()
		_ = os.Remove(tmp)
	}
	if _, err := io.Copy(output, input); err != nil {
		cleanup()
		return err
	}
	if err := output.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := output.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	after, afterStat, err := lstatWithStat(source)
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if regularChanged(info, stat, after, afterStat) {
		_ = os.Remove(tmp)
		return errSourceChanged
	}
	if err := applyMetadata(source, tmp, after, afterStat, false); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if targetInfo, err := os.Lstat(target); err == nil && targetInfo.IsDir() {
		if err := os.RemoveAll(target); err != nil {
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func regularChanged(before os.FileInfo, beforeStat *syscall.Stat_t, after os.FileInfo, afterStat *syscall.Stat_t) bool {
	return before.Size() != after.Size() || before.ModTime() != after.ModTime() || statChangeTime(beforeStat) != statChangeTime(afterStat) || beforeStat.Ino != afterStat.Ino || beforeStat.Dev != afterStat.Dev
}

func copySymlink(source, target string, info os.FileInfo, stat *syscall.Stat_t, seq uint64) error {
	value, err := os.Readlink(source)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(target), fmt.Sprintf(".%s.localexec-%d.link", filepath.Base(target), seq))
	_ = os.Remove(tmp)
	if err := os.Symlink(value, tmp); err != nil {
		return err
	}
	if err := applyMetadata(source, tmp, info, stat, true); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if targetInfo, err := os.Lstat(target); err == nil && targetInfo.IsDir() {
		if err := os.RemoveAll(target); err != nil {
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func copySpecial(source, target string, info os.FileInfo, stat *syscall.Stat_t) error {
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	if err := os.RemoveAll(target); err != nil {
		return err
	}
	mode := uint32(stat.Mode)
	if err := syscall.Mknod(target, mode, int(stat.Rdev)); err != nil {
		return err
	}
	return applyMetadata(source, target, info, stat, false)
}

func applyMetadata(source, target string, info os.FileInfo, stat *syscall.Stat_t, symlink bool) error {
	if err := os.Lchown(target, int(stat.Uid), int(stat.Gid)); err != nil && !errors.Is(err, syscall.EPERM) {
		return err
	}
	if !symlink {
		if err := os.Chmod(target, info.Mode()); err != nil {
			return err
		}
	}
	if err := SyncXattrs(source, target, symlink); err != nil {
		return err
	}
	if symlink {
		return nil
	}
	return os.Chtimes(target, info.ModTime(), info.ModTime())
}

func (r *Replicator) updateKnownLocked(rec *record) {
	switch rec.Kind {
	case recordDelete:
		delete(r.known, rec.Path)
		prefix := rec.Path + "/"
		for path := range r.known {
			if strings.HasPrefix(path, prefix) {
				delete(r.known, path)
			}
		}
	case recordUpsert, recordLink, recordEnsureDir, recordDirMeta, recordOpaqueDir:
		r.known[rec.Path] = rec.Kind
	}
}

// Flush records the latest upper state and waits for ordered replication.
func (r *Replicator) Flush(ctx context.Context) error {
	r.mu.Lock()
	started := r.started
	r.draining = true
	r.mu.Unlock()
	if !started {
		r.mu.Lock()
		r.draining = false
		r.mu.Unlock()
		return errors.New("replicator is not started")
	}
	defer func() {
		r.mu.Lock()
		r.draining = false
		r.mu.Unlock()
	}()
	r.scanMu.Lock()
	defer r.scanMu.Unlock()
	if err := r.scanLocked(); err != nil {
		return err
	}
	r.signalWake()
	for {
		r.mu.Lock()
		done := len(r.queue) == 0 && !r.inflight
		lastErr := r.lastErr
		r.mu.Unlock()
		if done {
			r.journalMu.Lock()
			err := r.journal.Sync()
			r.journalMu.Unlock()
			if err != nil {
				return err
			}
			if err := r.maybeCheckpointJournal(); err != nil {
				return err
			}
			return lastErr
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("flush local-exec journal: %w (last replication error: %v)", ctx.Err(), lastErr)
			}
			return ctx.Err()
		case <-r.changed:
		}
	}
}

// maybeCheckpointJournal compacts completed history while scanMu is held and
// the worker is idle. Completed snapshot records preserve known paths across a
// restart without replaying them against the target.
func (r *Replicator) maybeCheckpointJournal() error {
	r.journalMu.Lock()
	info, err := r.journal.Stat()
	checkpointAt := r.checkpointAt
	r.journalMu.Unlock()
	if err != nil {
		return fmt.Errorf("stat local-exec journal: %w", err)
	}
	if info.Size() < r.checkpointBytes || info.Size()-checkpointAt < r.checkpointBytes {
		return nil
	}
	return r.checkpointJournal()
}

func (r *Replicator) checkpointJournal() error {
	r.mu.Lock()
	if len(r.queue) != 0 || r.inflight {
		r.mu.Unlock()
		return errors.New("checkpoint local-exec journal with pending operations")
	}
	paths := make([]string, 0, len(r.known))
	for path := range r.known {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	records := make([]*record, 0, len(paths))
	for _, path := range paths {
		records = append(records, &record{Seq: r.next, Kind: r.known[path], Path: path})
		r.next++
	}
	r.mu.Unlock()

	var snapshot bytes.Buffer
	for _, rec := range records {
		frame, err := encodeFrame(rec)
		if err != nil {
			return fmt.Errorf("encode local-exec checkpoint: %w", err)
		}
		snapshot.Write(frame)
		frame, err = encodeFrame(&record{Seq: rec.Seq, Kind: recordDone})
		if err != nil {
			return fmt.Errorf("encode local-exec checkpoint completion: %w", err)
		}
		snapshot.Write(frame)
	}

	path := filepath.Join(r.conf.JournalDir, journalFileName)
	temporary := path + ".checkpoint.tmp"
	r.journalMu.Lock()
	defer r.journalMu.Unlock()
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("create local-exec checkpoint: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = file.Close()
			_ = os.Remove(temporary)
		}
	}()
	if _, err = file.Write(snapshot.Bytes()); err == nil {
		err = file.Sync()
	}
	if err != nil {
		return fmt.Errorf("write local-exec checkpoint: %w", err)
	}
	if err := os.Rename(temporary, path); err != nil {
		return fmt.Errorf("install local-exec checkpoint: %w", err)
	}
	committed = true
	old := r.journal
	r.journal = file
	r.checkpointAt = int64(snapshot.Len())
	closeErr := old.Close()
	if err := syncDirectory(r.conf.JournalDir); err != nil {
		return fmt.Errorf("sync local-exec checkpoint directory: %w", err)
	}
	if closeErr != nil {
		return fmt.Errorf("close old local-exec journal: %w", closeErr)
	}
	return nil
}

// Pending returns queued plus in-flight journal operations.
func (r *Replicator) Pending() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.queue)
}

// Close stops scanning, drains the journal, and closes the WAL.
func (r *Replicator) Close() error {
	var closeErr error
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closing = true
		started := r.started
		r.mu.Unlock()
		if started {
			close(r.stopScan)
			<-r.scanDone
			if r.watcher != nil {
				if err := r.watcher.Close(); closeErr == nil && err != nil {
					closeErr = err
				}
				r.watcher = nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			closeErr = r.Flush(ctx)
			cancel()
			close(r.stopWorker)
			r.signalWake()
			<-r.workerDone
		}
		r.journalMu.Lock()
		if err := r.journal.Sync(); closeErr == nil && err != nil {
			closeErr = err
		}
		if err := r.journal.Close(); closeErr == nil && err != nil {
			closeErr = err
		}
		r.journalMu.Unlock()
	})
	return closeErr
}

func (r *Replicator) signalWake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Replicator) signalChanged() {
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

func (r *Replicator) reportError(err error) {
	if err == nil || r.conf.OnError == nil {
		return
	}
	now := time.Now()
	message := err.Error()
	r.reportMu.Lock()
	if message == r.reportLast && now.Sub(r.reportAt) < 10*time.Second {
		r.reportMu.Unlock()
		return
	}
	r.reportLast = message
	r.reportAt = now
	r.reportMu.Unlock()
	r.conf.OnError(err)
}

func encodeFrame(rec *record) ([]byte, error) {
	var payload bytes.Buffer
	if rec.Kind != recordDone {
		if err := writeString(&payload, rec.Path); err != nil {
			return nil, err
		}
		if err := writeString(&payload, rec.LinkTarget); err != nil {
			return nil, err
		}
	}
	if payload.Len() > maxFramePayload {
		return nil, errors.New("local-exec journal record is too large")
	}
	frame := make([]byte, journalHeader+payload.Len())
	binary.LittleEndian.PutUint32(frame[0:4], journalMagic)
	binary.LittleEndian.PutUint16(frame[4:6], journalVersion)
	binary.LittleEndian.PutUint16(frame[6:8], uint16(rec.Kind))
	binary.LittleEndian.PutUint32(frame[8:12], uint32(payload.Len()))
	binary.LittleEndian.PutUint64(frame[16:24], rec.Seq)
	copy(frame[journalHeader:], payload.Bytes())
	binary.LittleEndian.PutUint32(frame[12:16], frameChecksum(frame[4:12], frame[16:24], payload.Bytes()))
	return frame, nil
}

func frameChecksum(parts ...[]byte) uint32 {
	hash := crc32.NewIEEE()
	for _, part := range parts {
		_, _ = hash.Write(part)
	}
	return hash.Sum32()
}

func writeString(buf *bytes.Buffer, value string) error {
	if len(value) > maxFramePayload {
		return errors.New("local-exec journal string is too large")
	}
	if err := binary.Write(buf, binary.LittleEndian, uint32(len(value))); err != nil {
		return err
	}
	_, err := buf.WriteString(value)
	return err
}

func readString(data []byte, offset *int) (string, error) {
	if *offset+4 > len(data) {
		return "", io.ErrUnexpectedEOF
	}
	length := int(binary.LittleEndian.Uint32(data[*offset : *offset+4]))
	*offset += 4
	if length < 0 || *offset+length > len(data) {
		return "", io.ErrUnexpectedEOF
	}
	value := string(data[*offset : *offset+length])
	*offset += length
	return value, nil
}

func readJournal(file *os.File) ([]*record, map[uint64]bool, map[string]recordKind, uint64, int64, error) {
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, nil, nil, 0, 0, fmt.Errorf("read local-exec journal: %w", err)
	}
	operations := make([]*record, 0)
	bySeq := make(map[uint64]*record)
	done := make(map[uint64]bool)
	known := make(map[string]recordKind)
	var maxSeq uint64
	offset := 0
	for {
		if len(data)-offset < journalHeader {
			break
		}
		start := offset
		magic := binary.LittleEndian.Uint32(data[offset : offset+4])
		version := binary.LittleEndian.Uint16(data[offset+4 : offset+6])
		kind := recordKind(binary.LittleEndian.Uint16(data[offset+6 : offset+8]))
		length := int(binary.LittleEndian.Uint32(data[offset+8 : offset+12]))
		checksum := binary.LittleEndian.Uint32(data[offset+12 : offset+16])
		seq := binary.LittleEndian.Uint64(data[offset+16 : offset+24])
		if magic != journalMagic || version != journalVersion || length < 0 || length > maxFramePayload {
			return nil, nil, nil, 0, 0, fmt.Errorf("corrupt local-exec journal frame at offset %d", start)
		}
		offset += journalHeader
		if len(data)-offset < length {
			offset = start
			break
		}
		payload := data[offset : offset+length]
		offset += length
		if frameChecksum(data[start+4:start+12], data[start+16:start+24], payload) != checksum {
			return nil, nil, nil, 0, 0, fmt.Errorf("local-exec journal checksum mismatch at offset %d", start)
		}
		if kind == recordDone {
			if length != 0 || bySeq[seq] == nil {
				return nil, nil, nil, 0, 0, fmt.Errorf("invalid local-exec completion record for seq %d", seq)
			}
			done[seq] = true
			continue
		}
		if kind < recordUpsert || kind > recordOpaqueDir || seq == 0 || bySeq[seq] != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("invalid local-exec operation kind=%d seq=%d", kind, seq)
		}
		payloadOffset := 0
		path, err := readString(payload, &payloadOffset)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("decode local-exec path: %w", err)
		}
		path, err = cleanRelative(path)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("decode local-exec path: %w", err)
		}
		linkTarget, err := readString(payload, &payloadOffset)
		if err != nil || payloadOffset != len(payload) {
			return nil, nil, nil, 0, 0, errors.New("decode local-exec link target")
		}
		if linkTarget != "" {
			linkTarget, err = cleanRelative(linkTarget)
			if err != nil {
				return nil, nil, nil, 0, 0, fmt.Errorf("decode local-exec link target: %w", err)
			}
		}
		rec := &record{Seq: seq, Kind: kind, Path: path, LinkTarget: linkTarget}
		operations = append(operations, rec)
		bySeq[seq] = rec
		if seq > maxSeq {
			maxSeq = seq
		}
		updateKnown(known, rec)
	}
	return operations, done, known, maxSeq, int64(offset), nil
}

func updateKnown(known map[string]recordKind, rec *record) {
	if rec.Kind == recordDelete {
		delete(known, rec.Path)
		prefix := rec.Path + "/"
		for path := range known {
			if strings.HasPrefix(path, prefix) {
				delete(known, path)
			}
		}
		return
	}
	known[rec.Path] = rec.Kind
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}
