/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */

package cmd

// Mount profile presets (RFC-3 Phase C follow-up).
//
// A "mount profile" is a preset bundle of --mount flags that turns on a
// consistent set of RFC-3 optimizations for one workload class. The
// canonical example is `--profile=workload-optimized` for pods that mount
// juicefs, run npm/pip/tar, and exit. See applyMountProfile below for
// the exact expansion and profiles map for the actual presets.
//
// This file is intentionally separate from cmd/profile.go (which is the
// unrelated `juicefs profile` operation-log stats command).

import (
	"fmt"

	"github.com/urfave/cli/v2"
)

// applyMountProfile expands the --profile=<name> shortcut into a
// concrete set of mount flags. Called from mount() before any other
// flag is read.
//
// Semantics:
//  1. If --profile is empty, do nothing.
//  2. Otherwise look up the preset, and for each flag it wants to set,
//     set it ONLY IF the user hasn't set that flag explicitly. This
//     lets `--profile=workload-optimized --pack-max-wait=1s` produce "the
//     preset, but with a longer wait".
//  3. Unknown profile names are a hard error.
//
// The profile bundles are intentionally small and workload-driven, not
// a "kitchen sink" of every tuning knob. Adding a new profile should
// come with a short rationale in code and a benchmark that shows it
// actually helps.
func applyMountProfile(c *cli.Context) error {
	name := c.String("profile")
	if name == "" {
		return nil
	}

	preset, ok := mountProfiles[name]
	if !ok {
		return fmt.Errorf("unknown --profile=%q; known: %v", name, knownMountProfiles())
	}

	for flag, want := range preset {
		if c.IsSet(flag) {
			// User already set it — do not clobber.
			continue
		}
		if err := c.Set(flag, want); err != nil {
			return fmt.Errorf("--profile=%s: failed to set %s=%s: %w", name, flag, want, err)
		}
	}
	logger.Infof("--profile=%s expanded to: %v", name, preset)
	return nil
}

// knownMountProfiles is a small helper for error messages.
func knownMountProfiles() []string {
	names := make([]string, 0, len(mountProfiles))
	for k := range mountProfiles {
		names = append(names, k)
	}
	return names
}

// mountProfiles is the preset table. Keys are the profile names users
// pass to --profile; values are flag-name → flag-value maps that mimic
// exactly what the user would have typed on the command line.
//
// Rationale for each preset lives inline next to the map literal — if
// you change a value, update the rationale.
var mountProfiles = map[string]map[string]string{
	// "workload-optimized": the small-file-heavy workload that motivated
	// RFC-3. Typical scenario: a Kubernetes pod that starts, mounts
	// juicefs, runs `npm install` / `pip install` / `tar xzf` / a
	// build, produces artefacts, and exits. Optimises for close→read
	// latency and metadata throughput. The persistent local upper and
	// binary journal close the original defer-meta-write crash window,
	// but remote visibility remains asynchronous until replication drains.
	// The profile is therefore limited to single-writer workspaces.
	//
	// Full-window medians from the final 24h ARM64 EKS/gp3 soak:
	//   npm:            1.003x EBS
	//   pip:            1.005x EBS
	//   immediate-read: 0.993x EBS
	//   git:            1.160x EBS
	//   tar:            1.200x EBS
	"workload-optimized": {
		// Kernel FUSE writeback cache: coalesce many small writes on
		// the same fd into 1 MiB fuse requests (RFC-3 Phase A).
		"writeback-cache": "true",

		// Client-side writeback: file close returns as soon as data
		// lands in local stage; background workers upload to S3.
		// Required for --pack-small.
		"writeback": "true",

		// Small-file packing (RFC-2): coalesce many <256 KiB files
		// into 4 MiB packed objects. Cuts PUT count 100-1000x on the
		// npm-install-shape workload.
		"pack-small":       "true",
		"pack-threshold":   "256K",
		"pack-max-wait":    "20ms",
		"pack-max-entries": "64",
		// Phase C follow-up: flush the pack as soon as buffered
		// payload passes 128 KiB. Combined with the 20 ms max-wait
		// above this bounds tar/git close→read latency without waiting
		// for sparse tiny-file streams to accumulate a full pack.
		"pack-min-payload": "128K",

		// Phase C: batch chunk-list writes into one pipelined
		// WriteBatch per pack. Safe because the pending-slice index
		// (chunk.PendingSliceReader) serves reads from memory until
		// the batch lands.
		"pack-defer-meta-write": "true",

		// Phase 2: close the process-crash window introduced by
		// pack-defer-meta-write. The WAL lives under cache-dir/volume
		// UUID and replays before the mount starts serving requests.
		"pack-local-wal": "true",

		// Metadata-WAL fallback for deployments that explicitly disable
		// local-exec while retaining the rest of the profile. It covers
		// create, inline write, setattr, link, rename, and unlink with
		// dependency-aware background commit. When local-exec is enabled,
		// it owns foreground acknowledgement and the hidden target disables
		// this nested WAL.
		"meta-local-wal": "true",
		"meta-wal-sync":  "async",

		// The visible workspace is a kernel OverlayFS backed by a
		// persistent local upper. JuiceFS remains mounted at a hidden
		// lower path and receives coalesced, ordered background commits.
		// This removes FUSE request round trips for the whole workspace;
		// it is deliberately a mount-wide single-writer policy rather
		// than a .git or package-manager path exception.
		"local-exec":               "true",
		"local-exec-sync-interval": "250ms",

		// Phase 2: now that deferred-owner fsck repair exists, the
		// workload-optimized profile can skip legacy per-slice objects and
		// avoid double-writing small files. This is the main write-path
		// step toward EBS-like small-file throughput.
		"pack-skip-legacy-write": "true",

		// Phase 2: inline package-manager metadata and git index/lock files
		// directly in metadata. The 16 KiB bound keeps the payload small
		// while avoiding a pack flush before git can rename index.lock.
		"tiny-inline-threshold": "16K",

		// Reasonable cache budget for a pod-local NVMe disk. Users
		// with a bigger disk will override this.
		"cache-size": "5120",

		// Kernel metadata caches (Phase 3 tuning). Safe on
		// single-writer workload-optimized pods: each pod owns its
		// directory tree, so cross-mount attr/entry staleness (up to
		// the TTL) cannot be observed. npm-shape workloads issue
		// thousands of repeat lookups/getattrs plus a large burst of
		// ENOENT probes before create; these TTLs let the kernel
		// dcache absorb ~50% of lookup traffic (EKS: 4366 -> 2213
		// lookups per npm install) and cut setattr's WATCH retries.
		//
		// NOTE --open-cache interacts with pack-defer-meta-write: it
		// makes baseMeta.Read serve chunk lists from the openfile
		// cache, which is only coherent because Meta.WriteBatch
		// invalidates it via postWriteBatch (see
		// pkg/meta/write_batch.go). That invariant is pinned by
		// TestWriteBatch_InvalidatesOpenfileCache; if you relax it,
		// drop open-cache from this preset.
		"attr-cache":           "5",
		"entry-cache":          "5",
		"dir-entry-cache":      "5",
		"negative-entry-cache": "3",
		"open-cache":           "5",
		"readdir-cache":        "true",

		// Keep parent directory mtime coalesced across metadata bursts.
		// The Redis create fast path intentionally bails out when the
		// parent mtime is old enough to require an update; the default
		// 100ms window is too short for git/tar extraction bursts and
		// pushes file creates back through the full transaction path.
		// Single-writer workload-optimizedes can tolerate this parent-dir
		// mtime freshness tradeoff in exchange for keeping create in
		// the one-roundtrip Lua path.
		"skip-dir-mtime": "10s",
	},
}
