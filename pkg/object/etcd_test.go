//go:build !noetcd
// +build !noetcd

/*
 * JuiceFS, Copyright 2022 Juicedata, Inc.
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

package object

import (
	"net/url"
	"path/filepath"
	"testing"
)

func TestBuildEtcdTLSConfig(t *testing.T) {
	u := &url.URL{RawQuery: "server-name=etcd.internal"}
	config, err := buildTlsConfig(u)
	if err != nil {
		t.Fatal(err)
	}
	if config == nil || config.ServerName != "etcd.internal" {
		t.Fatalf("unexpected TLS config: %+v", config)
	}

	u.RawQuery = "cacert=" + url.QueryEscape(filepath.Join(t.TempDir(), "missing-ca.pem"))
	if _, err = buildTlsConfig(u); err == nil {
		t.Fatal("missing CA file should be rejected")
	}
}
