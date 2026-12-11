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

package localexec

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

const upperWatchMask = unix.IN_ATTRIB | unix.IN_CLOSE_WRITE | unix.IN_CREATE |
	unix.IN_DELETE | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF |
	unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_ONLYDIR

type inotifyUpperWatcher struct {
	fd       int
	root     string
	excluded func(string) bool
	onChange func(string, bool)

	mu        sync.Mutex
	dirs      map[int]string
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func newUpperWatcher(root string, excluded func(string) bool, onChange func(string, bool)) (upperWatcher, error) {
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return nil, err
	}
	watcher := &inotifyUpperWatcher{
		fd:       fd,
		root:     root,
		excluded: excluded,
		onChange: onChange,
		dirs:     make(map[int]string),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	if err := watcher.addTree(root); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	go watcher.readLoop()
	return watcher, nil
}

func (w *inotifyUpperWatcher) addTree(root string) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if !entry.IsDir() {
			return nil
		}
		if path != w.root {
			rel, err := filepath.Rel(w.root, path)
			if err != nil {
				return err
			}
			if w.excluded(filepath.ToSlash(rel)) {
				return filepath.SkipDir
			}
		}
		wd, err := unix.InotifyAddWatch(w.fd, path, upperWatchMask)
		if err != nil {
			if errors.Is(err, unix.ENOENT) {
				return nil
			}
			return err
		}
		w.mu.Lock()
		w.dirs[wd] = path
		w.mu.Unlock()
		return nil
	})
}

func (w *inotifyUpperWatcher) readLoop() {
	defer close(w.done)
	buffer := make([]byte, 256<<10)
	for {
		poll := []unix.PollFd{{Fd: int32(w.fd), Events: unix.POLLIN}}
		_, err := unix.Poll(poll, 100)
		if err != nil && !errors.Is(err, unix.EINTR) {
			return
		}
		select {
		case <-w.stop:
			return
		default:
		}
		if len(poll) == 0 || poll[0].Revents&unix.POLLIN == 0 {
			continue
		}
		n, err := unix.Read(w.fd, buffer)
		if err != nil {
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
				continue
			}
			return
		}
		for offset := 0; offset+unix.SizeofInotifyEvent <= n; {
			event := (*unix.InotifyEvent)(unsafe.Pointer(&buffer[offset]))
			size := unix.SizeofInotifyEvent + int(event.Len)
			if size <= 0 || offset+size > n {
				break
			}
			w.handleEvent(event, buffer[offset+unix.SizeofInotifyEvent:offset+size])
			offset += size
		}
	}
}

func (w *inotifyUpperWatcher) handleEvent(event *unix.InotifyEvent, rawName []byte) {
	if event.Mask&unix.IN_Q_OVERFLOW != 0 {
		w.onChange("", true)
		return
	}
	w.mu.Lock()
	dir := w.dirs[int(event.Wd)]
	if event.Mask&unix.IN_IGNORED != 0 {
		delete(w.dirs, int(event.Wd))
	}
	w.mu.Unlock()
	if dir == "" {
		return
	}
	name := string(bytes.TrimRight(rawName, "\x00"))
	path := dir
	if name != "" {
		path = filepath.Join(dir, name)
	}
	rel, err := filepath.Rel(w.root, path)
	if err != nil || rel == ".." || filepath.IsAbs(rel) {
		return
	}
	rel = filepath.ToSlash(rel)
	if rel != "." && w.excluded(rel) {
		return
	}
	directoryChange := event.Mask&unix.IN_ISDIR != 0 &&
		event.Mask&(unix.IN_CREATE|unix.IN_DELETE|unix.IN_DELETE_SELF|unix.IN_MOVE_SELF|unix.IN_MOVED_FROM|unix.IN_MOVED_TO) != 0
	if event.Mask&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0 && event.Mask&unix.IN_ISDIR != 0 {
		if err := w.addTree(path); err != nil {
			w.onChange("", true)
			return
		}
	}
	if rel == "." && directoryChange {
		w.onChange("", true)
		return
	}
	w.onChange(rel, directoryChange)
}

func (w *inotifyUpperWatcher) Close() error {
	w.closeOnce.Do(func() {
		close(w.stop)
		w.closeErr = unix.Close(w.fd)
		<-w.done
		if errors.Is(w.closeErr, unix.EBADF) {
			w.closeErr = nil
		}
	})
	return w.closeErr
}
