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
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
)

func TestMetaPackAdapterWaitsForOwnerCreate(t *testing.T) {
	w := &metaLocalWAL{
		queue: []*metaWALRecord{
			{Op: "mknod", Seq: 1, Inode: 7},
			{Op: "setattr", Seq: 2, Inode: 8},
		},
	}
	w.cond = sync.NewCond(&w.mu)

	barrierReached := make(chan []meta.Ino, 1)
	barrierErr := errors.New("barrier complete")
	registry := NewMetaPackAdapterWithCreateBarrier(nil, func(inodes []meta.Ino) error {
		barrierReached <- append([]meta.Ino(nil), inodes...)
		if err := w.WaitForCreates(inodes); err != nil {
			return err
		}
		return barrierErr
	})

	done := make(chan error, 1)
	go func() {
		done <- registry.WriteBatch(context.Background(), []chunk.BatchWriteEntry{
			{Inode: 7, SliceId: 101},
			{Inode: 7, SliceId: 102},
		})
	}()

	select {
	case inodes := <-barrierReached:
		if len(inodes) != 1 || inodes[0] != 7 {
			t.Fatalf("barrier inodes = %v, want [7]", inodes)
		}
	case <-time.After(time.Second):
		t.Fatal("pack write did not reach create barrier")
	}
	select {
	case err := <-done:
		t.Fatalf("pack write passed pending create: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	w.mu.Lock()
	w.queue = w.queue[1:]
	w.cond.Broadcast()
	w.mu.Unlock()

	select {
	case err := <-done:
		if !errors.Is(err, barrierErr) {
			t.Fatalf("WriteBatch error = %v, want %v", err, barrierErr)
		}
	case <-time.After(time.Second):
		t.Fatal("unrelated setattr blocked owner create barrier")
	}
}

func TestMetaLocalWALWaitForCreatesIncludesTinyFileTransaction(t *testing.T) {
	w := &metaLocalWAL{queue: []*metaWALRecord{{Op: "tiny_file_txn", Seq: 1, Inode: 9}}}
	w.cond = sync.NewCond(&w.mu)

	done := make(chan error, 1)
	go func() { done <- w.WaitForCreates([]meta.Ino{9}) }()
	select {
	case err := <-done:
		t.Fatalf("barrier passed pending tiny-file transaction: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	w.mu.Lock()
	w.queue = nil
	w.cond.Broadcast()
	w.mu.Unlock()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WaitForCreates: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("tiny-file create barrier did not finish")
	}
}
