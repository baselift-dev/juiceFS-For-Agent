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
	"testing"

	"github.com/juicedata/juicefs/pkg/chunk"
)

func TestConfigurePackedSliceModeAlwaysEnablesVolumeReads(t *testing.T) {
	var readOnly chunk.Config
	configurePackedSliceMode(&readOnly, true, false)
	if !readOnly.PackSmallFiles || !readOnly.PackReadOnly {
		t.Fatalf("read-only packed mode = enabled:%v readOnly:%v", readOnly.PackSmallFiles, readOnly.PackReadOnly)
	}

	var writer chunk.Config
	configurePackedSliceMode(&writer, true, true)
	if !writer.PackSmallFiles || writer.PackReadOnly {
		t.Fatalf("writer packed mode = enabled:%v readOnly:%v", writer.PackSmallFiles, writer.PackReadOnly)
	}

	var legacy chunk.Config
	configurePackedSliceMode(&legacy, false, true)
	if legacy.PackSmallFiles || legacy.PackReadOnly {
		t.Fatalf("legacy mode = enabled:%v readOnly:%v", legacy.PackSmallFiles, legacy.PackReadOnly)
	}
}
