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
	"bytes"
	"fmt"
	"path"
	"syscall"
	"testing"
	"time"
)

func newInlineTestMeta(t *testing.T, driver, name string, init bool) Meta {
	t.Helper()

	var (
		m   Meta
		err error
	)
	switch driver {
	case "memkv":
		m, err = newKVMeta(driver, fmt.Sprintf("jfs-inline-%s-%d", name, time.Now().UnixNano()), testConfig())
	case "sqlite3":
		m, err = newSQLMeta(driver, path.Join(t.TempDir(), name+".db"), testConfig())
	default:
		t.Fatalf("unsupported driver %s", driver)
	}
	if err != nil {
		t.Fatalf("new meta %s: %s", driver, err)
	}
	if err := m.Reset(); err != nil {
		t.Fatalf("reset meta %s: %s", driver, err)
	}
	t.Cleanup(func() { _ = m.Shutdown() })
	if !init {
		return m
	}

	format := &Format{
		Name:      "inline",
		UUID:      "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
		Storage:   "file",
		BlockSize: 4096,
		Capacity:  1 << 30,
		Inodes:    1 << 24,
	}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("init: %s", err)
	}
	if err := m.NewSession(true); err != nil {
		t.Fatalf("session: %s", err)
	}
	t.Cleanup(func() { _ = m.CloseSession() })
	return m
}

func TestInlineSliceStoreBackends(t *testing.T) {
	for _, driver := range []string{"memkv", "sqlite3"} {
		t.Run(driver, func(t *testing.T) {
			m := newInlineTestMeta(t, driver, "store", true)
			store := m.(InlineSliceStore)
			ctx := Background()
			id := InlineSliceIDBit | 77
			payload := []byte("inline payload")

			if st := store.StoreInlineSlice(ctx, id, payload); st != 0 {
				t.Fatalf("store: %s", st)
			}
			var got []byte
			if st := store.ReadInlineSlice(ctx, id, &got); st != 0 {
				t.Fatalf("read: %s", st)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("payload mismatch: %q != %q", got, payload)
			}
			if st := store.DeleteInlineSlice(ctx, id); st != 0 {
				t.Fatalf("delete: %s", st)
			}
			if st := store.ReadInlineSlice(ctx, id, &got); st != syscall.ENOENT {
				t.Fatalf("read after delete: %s", st)
			}
		})
	}
}

func TestInlineSliceJSONDumpLoad(t *testing.T) {
	for _, driver := range []string{"memkv", "sqlite3"} {
		for _, fast := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fast=%v", driver, fast), func(t *testing.T) {
				ctx := Background()
				src := newInlineTestMeta(t, driver, "dump-src", true)
				srcStore := src.(InlineSliceStore)
				ino := mkTestFile(t, src, "tiny")
				payload := []byte("tiny inline payload")
				id := InlineSliceIDBit | 12345
				if st := srcStore.StoreInlineSlice(ctx, id, payload); st != 0 {
					t.Fatalf("store inline: %s", st)
				}
				if st := src.Write(ctx, ino, 0, 0, Slice{Id: id, Size: uint32(len(payload)), Len: uint32(len(payload))}, time.Now()); st != 0 {
					t.Fatalf("write inline slice: %s", st)
				}

				var dump bytes.Buffer
				if err := src.DumpMeta(&dump, RootInode, 1, true, fast, true); err != nil {
					t.Fatalf("dump: %s", err)
				}
				if !bytes.Contains(dump.Bytes(), []byte(`"inline"`)) {
					t.Fatalf("dump does not contain inline payload: %s", dump.String())
				}

				dst := newInlineTestMeta(t, driver, "dump-dst", false)
				if err := dst.LoadMeta(bytes.NewReader(dump.Bytes())); err != nil {
					t.Fatalf("load: %s", err)
				}
				if _, err := dst.Load(true); err != nil {
					t.Fatalf("load setting: %s", err)
				}

				var slices []Slice
				if st := dst.Read(ctx, ino, 0, &slices); st != 0 {
					t.Fatalf("read restored chunk: %s", st)
				}
				if len(slices) != 1 || slices[0].Id != id {
					t.Fatalf("restored slices: %+v", slices)
				}
				dstStore := dst.(InlineSliceStore)
				var restored []byte
				if st := dstStore.ReadInlineSlice(ctx, id, &restored); st != 0 {
					t.Fatalf("read restored inline: %s", st)
				}
				if !bytes.Equal(restored, payload) {
					t.Fatalf("restored payload mismatch: %q != %q", restored, payload)
				}

				var next uint64
				if st := dst.NewSlice(ctx, &next); st != 0 {
					t.Fatalf("new slice after load: %s", st)
				}
				if IsInlineSliceID(next) || next > 100 {
					t.Fatalf("nextChunk was polluted by inline id: %d", next)
				}
			})
		}
	}
}

func TestInlineSliceBinaryDumpLoad(t *testing.T) {
	for _, driver := range []string{"memkv", "sqlite3"} {
		t.Run(driver, func(t *testing.T) {
			ctx := Background()
			src := newInlineTestMeta(t, driver, "bin-src", true)
			srcStore := src.(InlineSliceStore)
			ino := mkTestFile(t, src, "tiny-bin")
			payload := []byte("tiny binary inline payload")
			id := InlineSliceIDBit | 23456
			if st := srcStore.StoreInlineSlice(ctx, id, payload); st != 0 {
				t.Fatalf("store inline: %s", st)
			}
			if st := src.Write(ctx, ino, 0, 0, Slice{Id: id, Size: uint32(len(payload)), Len: uint32(len(payload))}, time.Now()); st != 0 {
				t.Fatalf("write inline slice: %s", st)
			}

			var dump bytes.Buffer
			if err := src.DumpMetaV2(ctx, &dump, &DumpOption{KeepSecret: true, Threads: 1}); err != nil {
				t.Fatalf("dump v2: %s", err)
			}

			dst := newInlineTestMeta(t, driver, "bin-dst", false)
			if err := dst.LoadMetaV2(ctx, bytes.NewReader(dump.Bytes()), &LoadOption{Threads: 2}); err != nil {
				t.Fatalf("load v2: %s", err)
			}
			if _, err := dst.Load(true); err != nil {
				t.Fatalf("load setting: %s", err)
			}

			var slices []Slice
			if st := dst.Read(ctx, ino, 0, &slices); st != 0 {
				t.Fatalf("read restored chunk: %s", st)
			}
			if len(slices) != 1 || slices[0].Id != id {
				t.Fatalf("restored slices: %+v", slices)
			}
			var restored []byte
			if st := dst.(InlineSliceStore).ReadInlineSlice(ctx, id, &restored); st != 0 {
				t.Fatalf("read restored inline: %s", st)
			}
			if !bytes.Equal(restored, payload) {
				t.Fatalf("restored payload mismatch: %q != %q", restored, payload)
			}

			var next uint64
			if st := dst.NewSlice(ctx, &next); st != 0 {
				t.Fatalf("new slice after load: %s", st)
			}
			if IsInlineSliceID(next) || next > 100 {
				t.Fatalf("nextChunk was polluted by inline id: %d", next)
			}
		})
	}
}
