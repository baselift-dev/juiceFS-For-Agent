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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/pkg/xattr"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	root := t.TempDir()
	return Config{
		UpperDir:     filepath.Join(root, "upper"),
		TargetDir:    filepath.Join(root, "target"),
		JournalDir:   filepath.Join(root, "journal"),
		ScanInterval: time.Hour,
	}
}

func flushReplicator(t *testing.T, replicator *Replicator) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := replicator.Flush(ctx); err != nil {
		replicator.mu.Lock()
		pending := len(replicator.queue)
		inflight := replicator.inflight
		foregroundBusy := replicator.foregroundBusy
		draining := replicator.draining
		lastErr := replicator.lastErr
		var first *record
		if pending > 0 {
			copy := *replicator.queue[0]
			first = &copy
		}
		replicator.mu.Unlock()
		t.Fatalf("flush: %s (pending=%d inflight=%t foregroundBusy=%t draining=%t lastErr=%v first=%+v)",
			err, pending, inflight, foregroundBusy, draining, lastErr, first)
	}
}

func TestReplicatorConvergesCreateRenameDeleteAndHardlink(t *testing.T) {
	conf := testConfig(t)
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	dir := filepath.Join(conf.UpperDir, "tree")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(dir, "original")
	if err := os.WriteFile(original, []byte("one"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(original, filepath.Join(dir, "alias")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("original", filepath.Join(dir, "symbolic")); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)

	targetOriginal := filepath.Join(conf.TargetDir, "tree", "original")
	targetAlias := filepath.Join(conf.TargetDir, "tree", "alias")
	if got, err := os.ReadFile(targetOriginal); err != nil || string(got) != "one" {
		t.Fatalf("target original = %q, %v", got, err)
	}
	a, err := os.Stat(targetOriginal)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.Stat(targetAlias)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(a, b) {
		t.Fatal("replicated alias is not a hardlink")
	}
	if got, err := os.Readlink(filepath.Join(conf.TargetDir, "tree", "symbolic")); err != nil || got != "original" {
		t.Fatalf("target symlink = %q, %v", got, err)
	}

	renamed := filepath.Join(dir, "renamed")
	if err := os.Rename(original, renamed); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(renamed, []byte("two"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "symbolic")); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	if _, err := os.Lstat(targetOriginal); !os.IsNotExist(err) {
		t.Fatalf("old target still exists: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(conf.TargetDir, "tree", "symbolic")); !os.IsNotExist(err) {
		t.Fatalf("deleted symlink still exists: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(conf.TargetDir, "tree", "renamed")); err != nil || string(got) != "two" {
		t.Fatalf("renamed target = %q, %v", got, err)
	}
}

func TestReplicatorConvergesExtendedAttributes(t *testing.T) {
	conf := testConfig(t)
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	source := filepath.Join(conf.UpperDir, "file")
	if err := os.WriteFile(source, []byte("payload"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := xattr.Set(source, "user.localexec", []byte("first")); err != nil {
		if errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EPERM) {
			t.Skipf("user xattrs unavailable: %s", err)
		}
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	target := filepath.Join(conf.TargetDir, "file")
	if value, err := xattr.Get(target, "user.localexec"); err != nil || string(value) != "first" {
		t.Fatalf("target xattr = %q, %v", value, err)
	}

	if err := xattr.Set(source, "user.localexec-next", []byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := xattr.Remove(source, "user.localexec"); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	if _, err := xattr.Get(target, "user.localexec"); !errors.Is(err, xattr.ENOATTR) {
		t.Fatalf("removed xattr remains on target: %v", err)
	}
	if value, err := xattr.Get(target, "user.localexec-next"); err != nil || string(value) != "second" {
		t.Fatalf("replacement target xattr = %q, %v", value, err)
	}
}

func TestUnsupportedHostXattrPolicy(t *testing.T) {
	if !unsupportedHostXattr("security.selinux", syscall.ENOTSUP) {
		t.Fatal("unsupported SELinux label should be ignored")
	}
	if unsupportedHostXattr("security.selinux", syscall.EPERM) {
		t.Fatal("SELinux permission errors must remain fatal")
	}
	if unsupportedHostXattr("user.localexec", syscall.ENOTSUP) {
		t.Fatal("unsupported user xattrs must remain fatal")
	}
}

func TestReplicatorConvergesOpaqueDirectory(t *testing.T) {
	conf := testConfig(t)
	upperDir := filepath.Join(conf.UpperDir, "tree")
	targetDir := filepath.Join(conf.TargetDir, "tree")
	if err := os.MkdirAll(upperDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upperDir, "new"), []byte("new"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(targetDir, "old"), []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := xattr.Set(upperDir, "user.overlay.opaque", []byte("y")); err != nil {
		if errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EPERM) {
			t.Skipf("user xattrs unavailable: %s", err)
		}
		t.Fatal(err)
	}

	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	if err := replicator.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(targetDir, "old")); !os.IsNotExist(err) {
		t.Fatalf("opaque directory retained lower-only child: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(targetDir, "new")); err != nil || string(got) != "new" {
		t.Fatalf("opaque directory new child = %q, %v", got, err)
	}
}

func TestReplicatorReplaysIncompleteJournal(t *testing.T) {
	conf := testConfig(t)
	first, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(conf.UpperDir, "pending"), []byte("durable"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := first.Scan(); err != nil {
		t.Fatal(err)
	}
	if first.Pending() == 0 {
		t.Fatal("scan did not leave an incomplete operation")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if second.Pending() == 0 {
		t.Fatal("restart did not load incomplete operation")
	}
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, second)
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(conf.TargetDir, "pending"))
	if err != nil || string(got) != "durable" {
		t.Fatalf("replayed target = %q, %v", got, err)
	}
}

func TestReplicatorRecoversDeleteThatHappenedWhileStopped(t *testing.T) {
	conf := testConfig(t)
	first, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(conf.UpperDir, "removed-after-close")
	if err := os.WriteFile(path, []byte("value"), 0644); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, first)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	second, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, second)
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(conf.TargetDir, "removed-after-close")); !os.IsNotExist(err) {
		t.Fatalf("target was not deleted after restart: %v", err)
	}
}

func TestReplicatorTruncatesTornTailAndRejectsCorruption(t *testing.T) {
	conf := testConfig(t)
	first, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(conf.UpperDir, "file"), []byte("data"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := first.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(conf.JournalDir, journalFileName)
	file, err := os.OpenFile(journal, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{1, 2, 3, 4, 5}); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	second, err := New(conf)
	if err != nil {
		t.Fatalf("torn tail should be tolerated: %s", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(journal)
	if err != nil {
		t.Fatal(err)
	}
	data[journalHeader] ^= 0xff
	if err := os.WriteFile(journal, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(conf); err == nil {
		t.Fatal("checksum corruption was accepted")
	}
}

func TestReplicatorCheckpointPreservesKnownPaths(t *testing.T) {
	conf := testConfig(t)
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(conf.UpperDir, "stale-after-restart"), []byte("data"), 0644); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	replicator.scanMu.Lock()
	err = replicator.checkpointJournal()
	replicator.scanMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(conf.JournalDir, journalFileName)
	file, err := os.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	operations, done, known, _, _, err := readJournal(file)
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || !done[operations[0].Seq] || known["stale-after-restart"] == 0 {
		t.Fatalf("checkpoint did not preserve completed known state: operations=%v done=%v known=%v", operations, done, known)
	}
	if err := os.WriteFile(filepath.Join(conf.UpperDir, "appended-after-checkpoint"), []byte("more"), 0644); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	if err := replicator.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(conf.UpperDir, "stale-after-restart")); err != nil {
		t.Fatal(err)
	}

	restarted, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, restarted)
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(conf.TargetDir, "stale-after-restart")); !os.IsNotExist(err) {
		t.Fatalf("checkpoint lost deletion knowledge after restart: %v", err)
	}
}

func TestReplicatorWorkerCheckpointDoesNotWaitForScan(t *testing.T) {
	conf := testConfig(t)
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	replicator.scanMu.Lock()
	done := make(chan struct{})
	go func() {
		replicator.maybeCheckpointAfterDrain()
		close(done)
	}()
	select {
	case <-done:
		replicator.scanMu.Unlock()
	case <-time.After(time.Second):
		replicator.scanMu.Unlock()
		<-done
		t.Fatal("worker checkpoint blocked behind an active scan")
	}
}

func TestReplicatorCheckpointsOnlineAfterWorkerDrain(t *testing.T) {
	conf := testConfig(t)
	conf.ScanInterval = 10 * time.Millisecond
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	replicator.checkpointBytes = 1
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}

	first := filepath.Join(conf.UpperDir, "first")
	if err := os.WriteFile(first, []byte("one"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := replicator.Scan(); err != nil {
		t.Fatal(err)
	}
	checkpointSize := func() int64 {
		replicator.journalMu.Lock()
		defer replicator.journalMu.Unlock()
		return replicator.checkpointAt
	}
	waitForLocalExec(t, 10*time.Second, func() bool {
		data, err := os.ReadFile(filepath.Join(conf.TargetDir, "first"))
		return err == nil && string(data) == "one" && checkpointSize() > 0
	})
	firstCheckpoint := checkpointSize()

	second := filepath.Join(conf.UpperDir, "second")
	if err := os.WriteFile(second, []byte("two"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := replicator.Scan(); err != nil {
		t.Fatal(err)
	}
	waitForLocalExec(t, 10*time.Second, func() bool {
		data, err := os.ReadFile(filepath.Join(conf.TargetDir, "second"))
		return err == nil && string(data) == "two" && checkpointSize() > firstCheckpoint
	})
	if err := replicator.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(first); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, restarted)
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(conf.TargetDir, "first")); !os.IsNotExist(err) {
		t.Fatalf("online checkpoint lost deletion knowledge after restart: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(conf.TargetDir, "second")); err != nil || string(data) != "two" {
		t.Fatalf("append after online checkpoint was lost: %q, %v", data, err)
	}
}

func TestReplicatorExcludesReservedSubtrees(t *testing.T) {
	conf := testConfig(t)
	conf.ExcludePaths = []string{"reserved"}
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(conf.UpperDir, "reserved"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(conf.UpperDir, "reserved", "file"), []byte("hidden"), 0644); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	if err := replicator.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(conf.TargetDir, "reserved")); !os.IsNotExist(err) {
		t.Fatalf("excluded path reached target: %v", err)
	}
}

func TestReplicatorCoalescesInotifyBurst(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify is Linux-specific")
	}
	conf := testConfig(t)
	conf.ScanInterval = 50 * time.Millisecond
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	initialScans := replicator.scanCount.Load()
	initialIncrementalScans := replicator.incrementalScanCount.Load()
	time.Sleep(3 * conf.ScanInterval)
	if got := replicator.scanCount.Load(); got != initialScans {
		t.Fatalf("idle replicator scanned %d times, want %d", got, initialScans)
	}
	if got := replicator.incrementalScanCount.Load(); got != initialIncrementalScans {
		t.Fatalf("idle replicator incrementally scanned %d times, want %d", got, initialIncrementalScans)
	}
	for i := 0; i < 200; i++ {
		path := filepath.Join(conf.UpperDir, "burst", "nested", fmt.Sprintf("file-%03d", i))
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("value"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	waitForLocalExec(t, 5*time.Second, func() bool {
		data, err := os.ReadFile(filepath.Join(conf.TargetDir, "burst", "nested", "file-199"))
		return err == nil && string(data) == "value"
	})
	if scans := replicator.scanCount.Load() - initialScans; scans != 0 {
		t.Fatalf("burst required %d full scans, want none", scans)
	}
	if scans := replicator.incrementalScanCount.Load() - initialIncrementalScans; scans == 0 || scans > 3 {
		t.Fatalf("burst required %d incremental scans, want 1 to 3", scans)
	}
}

func TestReplicatorIncrementalScanSkipsUnrelatedTree(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify is Linux-specific")
	}
	conf := testConfig(t)
	conf.ScanInterval = 30 * time.Millisecond
	stable := filepath.Join(conf.UpperDir, "stable")
	if err := os.MkdirAll(stable, 0755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		path := filepath.Join(stable, fmt.Sprintf("file-%03d", i))
		if err := os.WriteFile(path, []byte("stable"), 0644); err != nil {
			t.Fatal(err)
		}
	}

	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	initialFullScans := replicator.scanCount.Load()
	initialIncrementalScans := replicator.incrementalScanCount.Load()
	initialSnapshots := replicator.snapshotCount.Load()
	changed := filepath.Join(conf.UpperDir, "changed")
	if err := os.WriteFile(changed, []byte("new"), 0644); err != nil {
		t.Fatal(err)
	}
	waitForLocalExec(t, 5*time.Second, func() bool {
		data, err := os.ReadFile(filepath.Join(conf.TargetDir, "changed"))
		return err == nil && string(data) == "new"
	})

	if got := replicator.scanCount.Load(); got != initialFullScans {
		t.Fatalf("single-file update triggered a full scan: got %d, want %d", got, initialFullScans)
	}
	if got := replicator.incrementalScanCount.Load(); got <= initialIncrementalScans {
		t.Fatal("single-file update did not trigger an incremental scan")
	}
	if scanned := replicator.snapshotCount.Load() - initialSnapshots; scanned > 3 {
		t.Fatalf("single-file update inspected %d entries, want at most 3", scanned)
	}
}

func TestReplicatorIncrementalHardlinkWriteUpdatesAllAliases(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify is Linux-specific")
	}
	conf := testConfig(t)
	conf.ScanInterval = 20 * time.Millisecond
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	original := filepath.Join(conf.UpperDir, "original")
	alias := filepath.Join(conf.UpperDir, "alias")
	if err := os.WriteFile(original, []byte("before"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(original, alias); err != nil {
		t.Fatal(err)
	}
	flushReplicator(t, replicator)
	initialFullScans := replicator.scanCount.Load()

	if err := os.WriteFile(alias, []byte("after!"), 0644); err != nil {
		t.Fatal(err)
	}
	waitForLocalExec(t, 5*time.Second, func() bool {
		targetOriginal := filepath.Join(conf.TargetDir, "original")
		targetAlias := filepath.Join(conf.TargetDir, "alias")
		originalData, err := os.ReadFile(targetOriginal)
		if err != nil || string(originalData) != "after!" {
			return false
		}
		aliasData, err := os.ReadFile(targetAlias)
		if err != nil || string(aliasData) != "after!" {
			return false
		}
		originalInfo, err := os.Stat(targetOriginal)
		if err != nil {
			return false
		}
		aliasInfo, err := os.Stat(targetAlias)
		return err == nil && os.SameFile(originalInfo, aliasInfo)
	})
	if got := replicator.scanCount.Load(); got != initialFullScans {
		t.Fatalf("hardlink write triggered a full scan: got %d, want %d", got, initialFullScans)
	}
}

func TestReplicatorWatchesDirectoryMovedIntoUpper(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify is Linux-specific")
	}
	conf := testConfig(t)
	conf.ScanInterval = 20 * time.Millisecond
	replicator, err := New(conf)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := replicator.Close(); err != nil {
			t.Errorf("close: %s", err)
		}
	}()

	outside := filepath.Join(filepath.Dir(conf.UpperDir), "outside")
	if err := os.MkdirAll(filepath.Join(outside, "child"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "child", "file"), []byte("moved"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(outside, filepath.Join(conf.UpperDir, "moved")); err != nil {
		t.Fatal(err)
	}
	waitForLocalExec(t, 5*time.Second, func() bool {
		data, err := os.ReadFile(filepath.Join(conf.TargetDir, "moved", "child", "file"))
		return err == nil && string(data) == "moved"
	})

	if err := os.WriteFile(filepath.Join(conf.UpperDir, "moved", "child", "later"), []byte("watched"), 0644); err != nil {
		t.Fatal(err)
	}
	waitForLocalExec(t, 5*time.Second, func() bool {
		data, err := os.ReadFile(filepath.Join(conf.TargetDir, "moved", "child", "later"))
		return err == nil && string(data) == "watched"
	})
}

func TestOrderChangesPublishesLeavesBeforeManifests(t *testing.T) {
	changes := []snapshotEntry{
		{path: "repo/.git/HEAD", kind: recordUpsert, depth: 3},
		{path: "repo/.git/objects/aa/object", kind: recordUpsert, depth: 5},
		{path: "repo/.git", kind: recordEnsureDir, depth: 2},
		{path: "repo", kind: recordEnsureDir, depth: 1},
		{path: "repo/deleted", kind: recordDelete, depth: 2},
	}
	orderChanges(changes)
	want := []string{"repo", "repo/.git", "repo/.git/objects/aa/object", "repo/.git/HEAD", "repo/deleted"}
	for i, path := range want {
		if changes[i].path != path {
			t.Fatalf("change[%d] = %q, want %q", i, changes[i].path, path)
		}
	}
}

func waitForLocalExec(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func TestWhiteoutDetection(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("mknod requires root")
	}
	path := filepath.Join(t.TempDir(), "whiteout")
	if err := syscall.Mknod(path, syscall.S_IFCHR, 0); err != nil {
		t.Skipf("mknod whiteout: %s", err)
	}
	info, stat, err := lstatWithStat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !isWhiteout(info, stat) {
		t.Fatal("character device 0/0 was not recognized as a whiteout")
	}
}
