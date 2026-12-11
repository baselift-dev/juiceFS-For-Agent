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
	"os"
	"path/filepath"
	"testing"

	"github.com/juicedata/juicefs/pkg/vfs"
	"golang.org/x/sys/unix"
)

func TestMaterializeLocalExecBase(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	target := filepath.Join(root, "target")
	if err := os.MkdirAll(filepath.Join(source, "dir"), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(source, "excluded"), 0755); err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(source, "dir", "file")
	if err := os.WriteFile(original, []byte("payload"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(original, filepath.Join(source, "dir", "alias")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("file", filepath.Join(source, "dir", "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "excluded", "file"), []byte("skip"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	if err := materializeLocalExecBase(source, target, []string{"excluded"}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(target, "dir", "file"))
	if err != nil || string(got) != "payload" {
		t.Fatalf("materialized file = %q, %v", got, err)
	}
	a, err := os.Stat(filepath.Join(target, "dir", "file"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.Stat(filepath.Join(target, "dir", "alias"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(a, b) {
		t.Fatal("materialized hardlink identity was lost")
	}
	if got, err := os.Readlink(filepath.Join(target, "dir", "link")); err != nil || got != "file" {
		t.Fatalf("materialized symlink = %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(target, "excluded")); !os.IsNotExist(err) {
		t.Fatalf("excluded subtree was copied: %v", err)
	}
}

func TestLocalExecDrainStatusIsClearedBeforeMount(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "drain.json")
	session := &linuxLocalExecSession{conf: &vfs.Config{LocalExecDrainStatus: path}}
	if err := os.WriteFile(path, []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := session.clearDrainStatus(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("drain status was not cleared: %v", err)
	}
}

func TestLocalExecLeaseFencesRootDirectory(t *testing.T) {
	target := t.TempDir()
	shared, err := os.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	if err := unix.Flock(int(shared.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	session := &linuxLocalExecSession{target: target}
	if err := session.acquireLease(); err == nil {
		session.releaseLease()
		t.Fatal("local-exec acquired an exclusive fence while a shared writer fence was held")
	}
	if err := unix.Flock(int(shared.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := session.acquireLease(); err != nil {
		t.Fatalf("acquire exclusive fence: %s", err)
	}
	session.releaseLease()
}

func TestUnescapeMountInfo(t *testing.T) {
	got, err := unescapeMountInfo(`/path\040with\011escapes\134tail`)
	if err != nil {
		t.Fatal(err)
	}
	if want := "/path with\tescapes\\tail"; got != want {
		t.Fatalf("unescapeMountInfo = %q, want %q", got, want)
	}
	if _, err := unescapeMountInfo(`/bad\0`); err == nil {
		t.Fatal("invalid mountinfo escape was accepted")
	}
}
