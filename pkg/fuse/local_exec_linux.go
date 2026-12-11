//go:build linux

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

package fuse

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/localexec"
	"github.com/juicedata/juicefs/pkg/vfs"
)

const localExecBaseVersion = 1

type localExecBaseMarker struct {
	Version int    `json:"version"`
	Volume  string `json:"volume"`
	Subdir  string `json:"subdir"`
}

type linuxLocalExecSession struct {
	conf       *vfs.Config
	root       string
	base       string
	upper      string
	work       string
	target     string
	visible    string
	replicator *localexec.Replicator
	lease      *os.File

	monitorStop chan struct{}
	monitorDone chan struct{}
	unmounted   chan struct{}
	closeOnce   sync.Once
	closeErr    error
}

func startLocalExecMount(conf *vfs.Config) (localExecSession, error) {
	if conf == nil || conf.Meta == nil || !conf.LocalExec {
		return nil, errors.New("local-exec configuration is missing")
	}
	session := &linuxLocalExecSession{
		conf:        conf,
		root:        conf.LocalExecDir,
		base:        filepath.Join(conf.LocalExecDir, "base"),
		upper:       filepath.Join(conf.LocalExecDir, "upper"),
		work:        filepath.Join(conf.LocalExecDir, "work"),
		target:      conf.Meta.MountPoint,
		visible:     localExecVisibleMountpoint(conf),
		monitorStop: make(chan struct{}),
		monitorDone: make(chan struct{}),
		unmounted:   make(chan struct{}),
	}
	for _, dir := range []string{session.root, session.upper, session.work, filepath.Join(session.root, "journal")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, fmt.Errorf("create local-exec directory %s: %w", dir, err)
		}
	}
	if err := session.acquireLease(); err != nil {
		return nil, err
	}
	fail := func(err error) (localExecSession, error) {
		session.releaseLease()
		return nil, err
	}
	if err := session.clearDrainStatus(); err != nil {
		return fail(err)
	}
	if err := session.ensureBase(); err != nil {
		return fail(err)
	}
	if err := session.refreshBaseConfig(); err != nil {
		return fail(err)
	}
	replicator, err := localexec.New(localexec.Config{
		UpperDir:     session.upper,
		TargetDir:    session.target,
		JournalDir:   filepath.Join(session.root, "journal"),
		ScanInterval: conf.LocalExecSyncInterval,
		ExcludePaths: localExecReservedPaths(),
		OnError: func(err error) {
			logger.Warnf("local-exec replication: %s", err)
		},
	})
	if err != nil {
		return fail(fmt.Errorf("open local-exec reconciler: %w", err))
	}
	session.replicator = replicator
	if err := replicator.Start(); err != nil {
		_ = replicator.Close()
		return fail(fmt.Errorf("start local-exec reconciler: %w", err))
	}
	if err := session.mountOverlay(); err != nil {
		_ = replicator.Close()
		return fail(err)
	}
	go session.monitorMount()
	return session, nil
}

func (s *linuxLocalExecSession) acquireLease() error {
	file, err := os.Open(s.target)
	if err != nil {
		return fmt.Errorf("open local-exec root for writer lease: %w", err)
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = file.Close()
		return fmt.Errorf("acquire local-exec exclusive writer fence: %w", err)
	}
	s.lease = file
	return nil
}

func (s *linuxLocalExecSession) releaseLease() {
	if s.lease == nil {
		return
	}
	_ = unix.Flock(int(s.lease.Fd()), unix.LOCK_UN)
	_ = s.lease.Close()
	s.lease = nil
}

func (s *linuxLocalExecSession) clearDrainStatus() error {
	path := s.conf.LocalExecDrainStatus
	if path == "" {
		return errors.New("local-exec drain status path is missing")
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove stale local-exec drain status: %w", err)
	}
	return syncLocalExecDir(filepath.Dir(path))
}

func (s *linuxLocalExecSession) ensureBase() error {
	markerPath := filepath.Join(s.root, "base.json")
	expected := localExecBaseMarker{
		Version: localExecBaseVersion,
		Volume:  s.conf.Format.UUID,
		Subdir:  s.conf.Meta.Subdir,
	}
	data, err := os.ReadFile(markerPath)
	if err == nil {
		var marker localExecBaseMarker
		if err := json.Unmarshal(data, &marker); err != nil {
			return fmt.Errorf("decode local-exec base marker: %w", err)
		}
		if marker != expected {
			return fmt.Errorf("local-exec base belongs to volume/subdir %q/%q, not %q/%q", marker.Volume, marker.Subdir, expected.Volume, expected.Subdir)
		}
		if info, err := os.Stat(s.base); err != nil || !info.IsDir() {
			return errors.New("local-exec base marker exists but base directory is missing")
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return fmt.Errorf("read local-exec base marker: %w", err)
	}
	if _, err := os.Stat(s.base); err == nil {
		return errors.New("local-exec base exists without a committed marker; refusing ambiguous recovery")
	} else if !os.IsNotExist(err) {
		return err
	}

	temporary := filepath.Join(s.root, fmt.Sprintf("base.bootstrap-%d", os.Getpid()))
	if err := os.RemoveAll(temporary); err != nil {
		return err
	}
	if err := os.Mkdir(temporary, 0700); err != nil {
		return err
	}
	if err := materializeLocalExecBase(s.target, temporary, localExecMaterializeExcludedPaths()); err != nil {
		_ = os.RemoveAll(temporary)
		return fmt.Errorf("materialize local-exec base: %w", err)
	}
	if err := os.Rename(temporary, s.base); err != nil {
		_ = os.RemoveAll(temporary)
		return err
	}
	encoded, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	markerTmp := markerPath + ".tmp"
	file, err := os.OpenFile(markerTmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = file.Write(encoded); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(markerTmp)
		return err
	}
	if err := os.Rename(markerTmp, markerPath); err != nil {
		return err
	}
	return syncLocalExecDir(s.root)
}

func (s *linuxLocalExecSession) mountOverlay() error {
	if err := os.MkdirAll(s.visible, 0755); err != nil {
		return err
	}
	if mounted, _, err := mountedFilesystem(s.visible); err != nil {
		return err
	} else if mounted {
		return fmt.Errorf("local-exec visible path %s is already mounted", s.visible)
	}
	if strings.ContainsAny(s.base+s.upper+s.work, ",:") {
		return errors.New("local-exec paths containing ',' or ':' are not supported by OverlayFS")
	}
	options := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s,index=off,redirect_dir=off,metacopy=off", s.base, s.upper, s.work)
	if err := unix.Mount("overlay", s.visible, "overlay", 0, options); err != nil {
		return fmt.Errorf("mount local-exec OverlayFS at %s: %w", s.visible, err)
	}
	return nil
}

func (s *linuxLocalExecSession) refreshBaseConfig() error {
	data, err := os.ReadFile(filepath.Join(s.target, ".config"))
	if err != nil {
		return fmt.Errorf("read current JuiceFS mount config: %w", err)
	}
	target := filepath.Join(s.base, ".config")
	temporary := target + ".tmp"
	if err := os.WriteFile(temporary, data, 0400); err != nil {
		return err
	}
	file, err := os.Open(temporary)
	if err != nil {
		return err
	}
	err = file.Sync()
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, target); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	return syncLocalExecDir(s.base)
}

func (s *linuxLocalExecSession) monitorMount() {
	defer close(s.monitorDone)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			mounted, fsType, err := mountedFilesystem(s.visible)
			if err == nil && (!mounted || fsType != "overlay") {
				close(s.unmounted)
				return
			}
		case <-s.monitorStop:
			return
		}
	}
}

func (s *linuxLocalExecSession) Unmounted() <-chan struct{} {
	return s.unmounted
}

func (s *linuxLocalExecSession) Close() error {
	s.closeOnce.Do(func() {
		mounted, fsType, err := mountedFilesystem(s.visible)
		if err == nil && mounted && fsType == "overlay" {
			if err := unix.Unmount(s.visible, 0); err != nil {
				s.closeErr = fmt.Errorf("unmount local-exec overlay: %w", err)
			}
		}
		close(s.monitorStop)
		<-s.monitorDone
		if err := s.replicator.Close(); s.closeErr == nil && err != nil {
			s.closeErr = err
		}
		s.releaseLease()
	})
	return s.closeErr
}

func mountedFilesystem(path string) (bool, string, error) {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return false, "", err
	}
	defer func() { _ = file.Close() }()
	path = filepath.Clean(path)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 10 {
			continue
		}
		separator := -1
		for i, field := range fields {
			if field == "-" {
				separator = i
				break
			}
		}
		if separator < 0 || separator+1 >= len(fields) {
			continue
		}
		mountpoint, err := unescapeMountInfo(fields[4])
		if err != nil {
			return false, "", err
		}
		if filepath.Clean(mountpoint) == path {
			return true, fields[separator+1], nil
		}
	}
	return false, "", scanner.Err()
}

func unescapeMountInfo(value string) (string, error) {
	var output strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] != '\\' {
			output.WriteByte(value[i])
			continue
		}
		if i+3 >= len(value) {
			return "", errors.New("invalid mountinfo escape")
		}
		octal := value[i+1 : i+4]
		decoded, err := strconv.ParseUint(octal, 8, 8)
		if err != nil {
			return "", err
		}
		output.WriteByte(byte(decoded))
		i += 3
	}
	return output.String(), nil
}

func materializeLocalExecBase(source, destination string, excluded []string) error {
	type inodeKey struct{ dev, ino uint64 }
	hardlinks := make(map[inodeKey]string)
	directories := make([]struct {
		source string
		path   string
		info   os.FileInfo
		stat   *syscall.Stat_t
	}, 0)
	excludedPath := func(path string) bool {
		for _, item := range excluded {
			if path == item || strings.HasPrefix(path, item+"/") {
				return true
			}
		}
		return false
	}
	err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == source {
			return nil
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if excludedPath(rel) {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return fmt.Errorf("unsupported stat type for %s", path)
		}
		target := filepath.Join(destination, filepath.FromSlash(rel))
		if info.IsDir() {
			if err := os.MkdirAll(target, 0700); err != nil {
				return err
			}
			directories = append(directories, struct {
				source string
				path   string
				info   os.FileInfo
				stat   *syscall.Stat_t
			}{path, target, info, stat})
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return err
		}
		if info.Mode().IsRegular() && stat.Nlink > 1 {
			key := inodeKey{uint64(stat.Dev), stat.Ino}
			if first, exists := hardlinks[key]; exists {
				return os.Link(first, target)
			}
			hardlinks[key] = target
		}
		switch {
		case info.Mode().IsRegular():
			if err := copyLocalExecFile(path, target, info, stat); err != nil {
				return err
			}
		case info.Mode()&os.ModeSymlink != 0:
			value, err := os.Readlink(path)
			if err != nil {
				return err
			}
			if err := os.Symlink(value, target); err != nil {
				return err
			}
			if err := os.Lchown(target, int(stat.Uid), int(stat.Gid)); err != nil && !errors.Is(err, syscall.EPERM) {
				return err
			}
			if err := localexec.SyncXattrs(path, target, true); err != nil {
				return err
			}
		default:
			if err := syscall.Mknod(target, uint32(stat.Mode), int(stat.Rdev)); err != nil {
				return err
			}
			if err := applyLocalExecMetadata(path, target, info, stat, false); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i := len(directories) - 1; i >= 0; i-- {
		if err := applyLocalExecMetadata(directories[i].source, directories[i].path, directories[i].info, directories[i].stat, false); err != nil {
			return err
		}
		if err := syncLocalExecDir(directories[i].path); err != nil {
			return err
		}
	}
	return syncLocalExecDir(destination)
}

func copyLocalExecFile(source, target string, info os.FileInfo, stat *syscall.Stat_t) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() { _ = input.Close() }()
	output, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = io.Copy(output, input); err == nil {
		err = output.Sync()
	}
	closeErr := output.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return applyLocalExecMetadata(source, target, info, stat, false)
}

func applyLocalExecMetadata(source, target string, info os.FileInfo, stat *syscall.Stat_t, symlink bool) error {
	if err := os.Lchown(target, int(stat.Uid), int(stat.Gid)); err != nil && !errors.Is(err, syscall.EPERM) {
		return err
	}
	if !symlink {
		if err := os.Chmod(target, info.Mode()); err != nil {
			return err
		}
	}
	if err := localexec.SyncXattrs(source, target, symlink); err != nil {
		return err
	}
	if symlink {
		return nil
	}
	return os.Chtimes(target, info.ModTime(), info.ModTime())
}

func syncLocalExecDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}
