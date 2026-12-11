//go:build !windows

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
	"errors"
	"strings"
	"syscall"

	"github.com/pkg/xattr"
)

func overlayControlXattr(name string) bool {
	return strings.HasPrefix(name, "trusted.overlay.") || strings.HasPrefix(name, "user.overlay.")
}

func unsupportedHostXattr(name string, err error) bool {
	return name == "security.selinux" && errors.Is(err, syscall.ENOTSUP)
}

// SyncXattrs makes target's non-OverlayFS xattrs match source. POSIX ACLs are
// represented by system.posix_acl_* xattrs and are copied by the same path.
func SyncXattrs(source, target string, symlink bool) error {
	list := xattr.List
	get := xattr.Get
	set := xattr.Set
	remove := xattr.Remove
	if symlink {
		list = xattr.LList
		get = xattr.LGet
		set = xattr.LSet
		remove = xattr.LRemove
	}
	sourceNames, err := list(source)
	if err != nil {
		if errors.Is(err, syscall.ENOTSUP) {
			return nil
		}
		return err
	}
	wanted := make(map[string]struct{}, len(sourceNames))
	for _, name := range sourceNames {
		if overlayControlXattr(name) {
			continue
		}
		value, err := get(source, name)
		if err != nil {
			return err
		}
		if err := set(target, name, value); err != nil {
			if unsupportedHostXattr(name, err) {
				continue
			}
			return err
		}
		wanted[name] = struct{}{}
	}
	targetNames, err := list(target)
	if err != nil {
		if errors.Is(err, syscall.ENOTSUP) {
			return nil
		}
		return err
	}
	for _, name := range targetNames {
		if overlayControlXattr(name) {
			continue
		}
		if _, ok := wanted[name]; ok {
			continue
		}
		if err := remove(target, name); err != nil && !errors.Is(err, xattr.ENOATTR) {
			return err
		}
	}
	return nil
}

func OverlayOpaque(path string) (bool, error) {
	for _, name := range []string{"trusted.overlay.opaque", "user.overlay.opaque"} {
		value, err := xattr.LGet(path, name)
		if err == nil {
			return string(value) == "y" || string(value) == "x", nil
		}
		if !errors.Is(err, xattr.ENOATTR) && !errors.Is(err, syscall.ENOTSUP) && !errors.Is(err, syscall.EPERM) {
			return false, err
		}
	}
	return false, nil
}

func OverlayRedirect(path string) (string, error) {
	for _, name := range []string{"trusted.overlay.redirect", "user.overlay.redirect"} {
		value, err := xattr.LGet(path, name)
		if err == nil {
			return string(value), nil
		}
		if !errors.Is(err, xattr.ENOATTR) && !errors.Is(err, syscall.ENOTSUP) && !errors.Is(err, syscall.EPERM) {
			return "", err
		}
	}
	return "", nil
}
