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

import "github.com/juicedata/juicefs/pkg/vfs"

type localExecSession interface {
	Unmounted() <-chan struct{}
	Close() error
}

func localExecReservedPaths() []string {
	return []string{
		".accesslog",
		".config",
		".control",
		".jfs.config",
		".jfs-local-exec.lock",
		".jfs.trash",
		".trash",
		".stats",
	}
}

func localExecMaterializeExcludedPaths() []string {
	return []string{
		".accesslog",
		".control",
		".jfs.config",
		".jfs-local-exec.lock",
		".jfs.trash",
		".trash",
		".stats",
	}
}

func localExecVisibleMountpoint(conf *vfs.Config) string {
	if conf != nil && conf.LocalExecMountpoint != "" {
		return conf.LocalExecMountpoint
	}
	if conf != nil && conf.Meta != nil {
		return conf.Meta.MountPoint
	}
	return ""
}
