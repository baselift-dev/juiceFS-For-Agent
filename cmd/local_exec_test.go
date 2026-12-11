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

package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"
)

func TestConfigureLocalExecUsesMountScopedPersistentRoot(t *testing.T) {
	base := t.TempDir()
	visible := filepath.Join(base, "visible")
	cache := filepath.Join(base, "cache", "volume-uuid")
	conf := &vfs.Config{
		Meta:                  &meta.Config{MountPoint: visible, Subdir: "workspace"},
		Chunk:                 &chunk.Config{CacheDir: cache},
		LocalExec:             true,
		LocalExecSyncInterval: 250 * time.Millisecond,
		MetaLocalWAL:          true,
	}

	if err := configureLocalExec(conf); err != nil {
		t.Fatalf("configureLocalExec: %s", err)
	}
	if conf.LocalExecMountpoint != visible || conf.Mountpoint != visible {
		t.Fatalf("visible mountpoint = %q/%q, want %q", conf.LocalExecMountpoint, conf.Mountpoint, visible)
	}
	if got, want := conf.Meta.MountPoint, filepath.Join(conf.LocalExecDir, "target"); got != want {
		t.Fatalf("hidden target = %q, want %q", got, want)
	}
	if got, want := conf.LocalExecDrainStatus, filepath.Join(conf.LocalExecDir, "drain.json"); got != want {
		t.Fatalf("drain status = %q, want %q", got, want)
	}
	if conf.MetaLocalWAL {
		t.Fatal("nested metadata WAL was not disabled for the hidden target")
	}
	wantRootParent := filepath.Join(filepath.Dir(cache), ".juicefs-local-exec", filepath.Base(cache))
	if got := filepath.Dir(conf.LocalExecDir); got != wantRootParent {
		t.Fatalf("local-exec root parent = %q, want %q", got, wantRootParent)
	}
}

func TestWaitLocalExecDrainValidatesStatus(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	statusPath := filepath.Join(root, "drain.json")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	conf := &vfs.Config{
		Meta:                 &meta.Config{MountPoint: target},
		LocalExec:            true,
		LocalExecDrainStatus: statusPath,
	}
	if err := writeLocalExecDrainStatus(statusPath, nil); err != nil {
		t.Fatal(err)
	}
	if err := waitLocalExecDrain(conf, time.Second); err != nil {
		t.Fatalf("complete drain: %s", err)
	}
	if err := writeLocalExecDrainStatus(statusPath, errors.New("flush failed")); err != nil {
		t.Fatal(err)
	}
	if err := waitLocalExecDrain(conf, time.Second); err == nil || !strings.Contains(err.Error(), "flush failed") {
		t.Fatalf("failed drain error = %v", err)
	}
	if err := os.Remove(statusPath); err != nil {
		t.Fatal(err)
	}
	if err := waitLocalExecDrain(conf, time.Second); err == nil || !strings.Contains(err.Error(), "drain status") {
		t.Fatalf("missing drain status error = %v", err)
	}
}

func TestConfigureLocalExecRejectsUnsafeConfiguration(t *testing.T) {
	base := t.TempDir()
	tests := []struct {
		name string
		conf *vfs.Config
	}{
		{
			name: "memory cache",
			conf: &vfs.Config{
				Meta:                  &meta.Config{MountPoint: filepath.Join(base, "memory-visible")},
				Chunk:                 &chunk.Config{CacheDir: "memory"},
				LocalExec:             true,
				LocalExecSyncInterval: time.Second,
			},
		},
		{
			name: "read only",
			conf: &vfs.Config{
				Meta:                  &meta.Config{MountPoint: filepath.Join(base, "ro-visible"), ReadOnly: true},
				Chunk:                 &chunk.Config{CacheDir: filepath.Join(base, "ro-cache")},
				LocalExec:             true,
				LocalExecSyncInterval: time.Second,
			},
		},
		{
			name: "overlapping root",
			conf: &vfs.Config{
				Meta:                  &meta.Config{MountPoint: filepath.Join(base, "overlap")},
				Chunk:                 &chunk.Config{CacheDir: filepath.Join(base, "cache")},
				LocalExec:             true,
				LocalExecDir:          filepath.Join(base, "overlap", "state"),
				LocalExecSyncInterval: time.Second,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := configureLocalExec(test.conf); err == nil {
				t.Fatal("configureLocalExec succeeded, want error")
			}
		})
	}
}
