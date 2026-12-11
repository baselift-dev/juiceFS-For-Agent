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

package chunk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	packWALFileName              = "wal.jsonl"
	packWALCheckpointBytes int64 = 64 << 20
	packWALCheckpointDone        = 4096
)

type packWALRecord struct {
	Op         string `json:"op"`
	SliceId    uint64 `json:"slice_id"`
	TierID     uint8  `json:"tier_id,omitempty"`
	Inode      uint64 `json:"inode,omitempty"`
	Indx       uint32 `json:"indx,omitempty"`
	Off        uint32 `json:"off,omitempty"`
	MtimeUnix  int64  `json:"mtime_unix,omitempty"`
	MtimeNsec  uint32 `json:"mtime_nsec,omitempty"`
	Payload    []byte `json:"payload,omitempty"`
	RecordedAt int64  `json:"recorded_at,omitempty"`
}

type packWAL struct {
	mu                  sync.Mutex
	f                   *os.File
	path                string
	live                map[uint64]packWALRecord
	size                int64
	doneSinceCheckpoint int
}

func openPackWAL(dir string) (*packWAL, []packWALRecord, error) {
	if dir == "" {
		return nil, nil, fmt.Errorf("empty pack WAL dir")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, nil, err
	}
	path := filepath.Join(dir, packWALFileName)
	live, validSize, err := readPackWALLiveWithSize(path)
	if err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, nil, err
	}
	if err := f.Truncate(validSize); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	liveBySlice := make(map[uint64]packWALRecord, len(live))
	for _, rec := range live {
		liveBySlice[rec.SliceId] = clonePackWALRecord(rec)
	}
	return &packWAL{f: f, path: path, live: liveBySlice, size: validSize}, live, nil
}

func clonePackWALRecord(rec packWALRecord) packWALRecord {
	rec.Payload = append([]byte(nil), rec.Payload...)
	return rec
}

func readPackWALLive(path string) ([]packWALRecord, error) {
	live, _, err := readPackWALLiveWithSize(path)
	return live, err
}

func readPackWALLiveWithSize(path string) ([]packWALRecord, int64, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}

	live := make(map[uint64]packWALRecord)
	var order []uint64
	validSize := 0
	for validSize < len(data) {
		relEnd := bytes.IndexByte(data[validSize:], '\n')
		if relEnd < 0 {
			break // an incomplete final record is safe to truncate
		}
		end := validSize + relEnd + 1
		line := bytes.TrimSpace(data[validSize : end-1])
		if len(line) == 0 {
			validSize = end
			continue
		}
		var rec packWALRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, 0, fmt.Errorf("malformed pack WAL record at offset %d: %w", validSize, err)
		}
		switch rec.Op {
		case "add":
			if rec.SliceId == 0 || rec.Inode == 0 || rec.MtimeUnix == 0 || len(rec.Payload) == 0 {
				return nil, 0, fmt.Errorf("invalid pack WAL add record at offset %d", validSize)
			}
			if _, ok := live[rec.SliceId]; !ok {
				order = append(order, rec.SliceId)
			}
			live[rec.SliceId] = rec
		case "done":
			if rec.SliceId == 0 {
				return nil, 0, fmt.Errorf("invalid pack WAL completion at offset %d", validSize)
			}
			delete(live, rec.SliceId)
		default:
			return nil, 0, fmt.Errorf("unknown pack WAL operation %q at offset %d", rec.Op, validSize)
		}
		validSize = end
	}

	out := make([]packWALRecord, 0, len(live))
	emitted := make(map[uint64]struct{}, len(live))
	for _, sid := range order {
		if _, ok := emitted[sid]; ok {
			continue
		}
		rec, ok := live[sid]
		if !ok {
			continue
		}
		out = append(out, rec)
		emitted[sid] = struct{}{}
	}
	return out, int64(validSize), nil
}

func (w *packWAL) AppendAdd(sliceId uint64, tierID uint8, payload []byte, owner SliceOwner) error {
	if w == nil {
		return nil
	}
	rec := packWALRecord{
		Op:         "add",
		SliceId:    sliceId,
		TierID:     tierID,
		Inode:      owner.Inode,
		Indx:       owner.Indx,
		Off:        owner.Off,
		MtimeUnix:  owner.MtimeUnix,
		MtimeNsec:  owner.MtimeNsec,
		Payload:    payload,
		RecordedAt: time.Now().UnixNano(),
	}
	return w.append(rec)
}

func (w *packWAL) AppendDone(sliceId uint64) error {
	if w == nil {
		return nil
	}
	return w.append(packWALRecord{Op: "done", SliceId: sliceId, RecordedAt: time.Now().UnixNano()})
}

func (w *packWAL) append(rec packWALRecord) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.f.Write(line); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.size += int64(len(line))
	if rec.Op == "add" {
		w.live[rec.SliceId] = clonePackWALRecord(rec)
	} else {
		delete(w.live, rec.SliceId)
		w.doneSinceCheckpoint++
	}
	if w.size >= packWALCheckpointBytes && w.doneSinceCheckpoint >= packWALCheckpointDone {
		return w.checkpointLocked()
	}
	return nil
}

func (w *packWAL) checkpoint() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.checkpointLocked()
}

func (w *packWAL) checkpointLocked() (err error) {
	start := time.Now()
	status := "ok"
	defer func() { observePackWALCheckpoint(status, time.Since(start)) }()

	tmpPath := fmt.Sprintf("%s.checkpoint-%d", w.path, os.Getpid())
	_ = os.Remove(tmpPath)
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		status = "error"
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	ids := make([]uint64, 0, len(w.live))
	for id := range w.live {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var size int64
	for _, id := range ids {
		line, marshalErr := json.Marshal(w.live[id])
		if marshalErr != nil {
			status = "error"
			return marshalErr
		}
		line = append(line, '\n')
		if _, err = tmp.Write(line); err != nil {
			status = "error"
			return err
		}
		size += int64(len(line))
	}
	if err = tmp.Sync(); err != nil {
		status = "error"
		return err
	}
	if err = os.Rename(tmpPath, w.path); err != nil {
		status = "error"
		return err
	}
	if err = syncWALDirectory(filepath.Dir(w.path)); err != nil {
		status = "error"
		// The rename already committed. Keep using the new inode even though
		// directory durability could not be confirmed.
	}
	if _, seekErr := tmp.Seek(0, io.SeekEnd); seekErr != nil {
		status = "error"
		return seekErr
	}
	old := w.f
	w.f = tmp
	w.size = size
	w.doneSinceCheckpoint = 0
	committed = true
	if closeErr := old.Close(); err == nil && closeErr != nil {
		err = closeErr
		status = "error"
	}
	return err
}

func syncWALDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (w *packWAL) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

func (ps *packerSet) replayLocalWAL(records []packWALRecord) error {
	if len(records) == 0 {
		return nil
	}
	checker, ok := ps.registry.(SliceCommitChecker)
	if !ok {
		observePackWALReplay("no_checker", len(records))
		return fmt.Errorf("pack local WAL has %d live records but registry cannot check committed slices", len(records))
	}
	ctx := context.Background()
	for _, rec := range records {
		committed, err := checker.SliceCommitted(ctx, rec.Inode, rec.Indx, rec.SliceId)
		if err != nil {
			observePackWALReplay("check_error", 1)
			return fmt.Errorf("check committed slice %d: %w", rec.SliceId, err)
		}
		if committed {
			if err := ps.wal.AppendDone(rec.SliceId); err != nil {
				observePackWALRecord("done", "error")
				return fmt.Errorf("complete already committed slice %d: %w", rec.SliceId, err)
			}
			observePackWALRecord("done", "ok")
			observePackWALReplay("already_committed", 1)
			continue
		}

		if _, err := ps.registry.LookupPackedSlice(ctx, rec.SliceId); err == nil {
			batch := []BatchWriteEntry{packWALBatchEntry(rec)}
			if err := ps.registry.WriteBatch(ctx, batch); err != nil {
				observePackWALReplay("writebatch_error", 1)
				return fmt.Errorf("commit registered slice %d: %w", rec.SliceId, err)
			}
			if err := ps.wal.AppendDone(rec.SliceId); err != nil {
				observePackWALRecord("done", "error")
				return fmt.Errorf("complete recovered slice %d: %w", rec.SliceId, err)
			}
			observePackWALRecord("done", "ok")
			observePackWALReplay("writebatch_ok", 1)
			continue
		} else if err != nil && !errors.Is(err, ErrPackedSliceNotFound) {
			observePackWALReplay("lookup_error", 1)
			return fmt.Errorf("look up packed slice %d: %w", rec.SliceId, err)
		}

		owner := SliceOwner{
			Inode:     rec.Inode,
			Indx:      rec.Indx,
			Off:       rec.Off,
			MtimeUnix: rec.MtimeUnix,
			MtimeNsec: rec.MtimeNsec,
		}
		if err := ps.addSliceWithOwner(rec.SliceId, rec.TierID, rec.Payload, owner, false); err != nil {
			observePackWALReplay("requeue_error", 1)
			return fmt.Errorf("requeue slice %d: %w", rec.SliceId, err)
		}
		observePackWALReplay("requeued", 1)
	}
	return nil
}

func packWALBatchEntry(rec packWALRecord) BatchWriteEntry {
	return BatchWriteEntry{
		Inode:     rec.Inode,
		Indx:      rec.Indx,
		Off:       rec.Off,
		SliceId:   rec.SliceId,
		SliceSize: uint32(len(rec.Payload)),
		SliceOff:  0,
		SliceLen:  uint32(len(rec.Payload)),
		MtimeUnix: rec.MtimeUnix,
		MtimeNsec: rec.MtimeNsec,
	}
}

func packWALPending(rec packWALRecord) *PendingSlice {
	payload := make([]byte, len(rec.Payload))
	copy(payload, rec.Payload)
	return &PendingSlice{
		Inode:   rec.Inode,
		Indx:    rec.Indx,
		Off:     rec.Off,
		SliceId: rec.SliceId,
		Size:    uint32(len(payload)),
		Payload: payload,
		AddedAt: time.Now(),
	}
}
