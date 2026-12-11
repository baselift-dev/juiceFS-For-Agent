/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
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
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleFlight(t *testing.T) {
	g := NewController()
	var cache sync.Map
	var calls atomic.Int64
	var piggyback atomic.Int64
	const (
		keys      = 100
		followers = 16
	)
	errCh := make(chan error, keys*(followers+2))

	for i := 0; i < keys; i++ {
		key := strconv.Itoa(i)
		started := make(chan struct{})
		release := make(chan struct{})
		var wg sync.WaitGroup
		execute := func() {
			defer wg.Done()
			page, err := g.Execute(key, func() (*Page, error) {
				calls.Add(1)
				close(started)
				<-release
				page := NewOffPage(100)
				clear(page.Data)
				copy(page.Data, key)
				return page, nil
			})
			if err != nil {
				errCh <- err
				return
			}
			expected := make([]byte, 100)
			copy(expected, key)
			if !bytes.Equal(page.Data, expected) {
				errCh <- fmt.Errorf("got %x, want %x, key: %s", page.Data, expected, key)
			}
			cache.LoadOrStore(key, page)
			page.Release()
		}

		wg.Add(1)
		go execute()
		<-started
		wg.Add(followers)
		for j := 0; j < followers; j++ {
			go execute()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			page, err := g.TryPiggyback(key)
			if err != nil {
				errCh <- err
				return
			}
			if page != nil {
				expected := make([]byte, 100)
				copy(expected, key)
				if !bytes.Equal(page.Data, expected) {
					errCh <- fmt.Errorf("got %x, want %x, key: %s", page.Data, expected, key)
				}
				page.Release()
				piggyback.Add(1)
			} else {
				errCh <- fmt.Errorf("failed to piggyback key %s", key)
			}
		}()

		deadline := time.Now().Add(5 * time.Second)
		for {
			g.Lock()
			req := g.rs[key]
			dups := 0
			if req != nil {
				dups = req.dups
			}
			g.Unlock()
			if dups == followers+1 {
				break
			}
			if time.Now().After(deadline) {
				close(release)
				wg.Wait()
				t.Fatalf("waiting for followers of key %s: got %d, want %d", key, dups, followers+1)
			}
			runtime.Gosched()
		}
		close(release)
		wg.Wait()
	}
	close(errCh)

	for err := range errCh {
		t.Fatalf("Test failed: %v", err)
	}

	if got := calls.Load(); got != keys {
		t.Fatalf("singleflight calls = %d, want %d", got, keys)
	}
	if got := piggyback.Load(); got != keys {
		t.Fatalf("piggyback calls = %d, want %d", got, keys)
	}

	// verify the ref
	cache.Range(func(key any, value any) bool {
		if value.(*Page).refs != 0 {
			t.Fatalf("refs of page is not 0, got: %d, key: %s", value.(*Page).refs, key)
		}
		return true
	})
}
