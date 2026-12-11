#!/usr/bin/env bash
#
# JuiceFS, Copyright 2026 Juicedata, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cache_root="${JFS_GO_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/juicefs-go}"
go_image="${JFS_GO_IMAGE:-golang:1.25}"
mkdir -p "$cache_root/modcache" "$cache_root/buildcache"

docker run --rm \
  --network host \
  -v "$repo_root:/src" \
  -v "$cache_root/modcache:/go/pkg/mod" \
  -v "$cache_root/buildcache:/root/.cache/go-build" \
  -w /src \
  -e GOFLAGS=-buildvcs=false \
  "$go_image" \
  "$@"
