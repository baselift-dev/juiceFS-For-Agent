/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 * Licensed under the Apache License, Version 2.0.
 */

package cmd

import (
	"flag"
	"testing"

	"github.com/urfave/cli/v2"
)

// makeMountProfileCtx builds a minimal cli.Context suitable for
// applyMountProfile tests. It registers exactly the flags the preset
// expects to touch, plus --profile itself.
func makeMountProfileCtx(t *testing.T, args []string) *cli.Context {
	t.Helper()
	app := cli.NewApp()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	// Mirror the string type each real flag uses so c.Set() succeeds.
	fs.String("profile", "", "")
	fs.Bool("writeback-cache", false, "")
	fs.Bool("writeback", false, "")
	fs.Bool("pack-small", false, "")
	fs.String("pack-threshold", "256K", "")
	fs.String("pack-max-wait", "10s", "")
	fs.Int("pack-max-entries", 128, "")
	fs.String("pack-min-payload", "0", "")
	fs.Bool("pack-defer-meta-write", false, "")
	fs.Bool("pack-local-wal", false, "")
	fs.Bool("meta-local-wal", false, "")
	fs.String("meta-wal-sync", "durable", "")
	fs.Bool("local-exec", false, "")
	fs.String("local-exec-sync-interval", "250ms", "")
	fs.Bool("pack-skip-legacy-write", false, "")
	fs.String("tiny-inline-threshold", "0", "")
	fs.String("cache-size", "102400", "")
	fs.String("attr-cache", "1", "")
	fs.String("entry-cache", "1", "")
	fs.String("dir-entry-cache", "1", "")
	fs.String("negative-entry-cache", "0", "")
	fs.String("open-cache", "0", "")
	fs.String("skip-dir-mtime", "100ms", "")
	fs.Bool("readdir-cache", false, "")
	if err := fs.Parse(args); err != nil {
		t.Fatalf("parse: %s", err)
	}
	return cli.NewContext(app, fs, nil)
}

func TestApplyMountProfile_AgentSandbox_ExpandsAll(t *testing.T) {
	ctx := makeMountProfileCtx(t, []string{"--profile=workload-optimized"})
	if err := applyMountProfile(ctx); err != nil {
		t.Fatalf("applyMountProfile: %s", err)
	}
	want := map[string]string{
		"writeback-cache":          "true",
		"writeback":                "true",
		"pack-small":               "true",
		"pack-threshold":           "256K",
		"pack-max-wait":            "20ms",
		"pack-min-payload":         "128K",
		"pack-defer-meta-write":    "true",
		"pack-local-wal":           "true",
		"meta-local-wal":           "true",
		"meta-wal-sync":            "async",
		"local-exec":               "true",
		"local-exec-sync-interval": "250ms",
		"pack-skip-legacy-write":   "true",
		"tiny-inline-threshold":    "16K",
		"cache-size":               "5120",
		"attr-cache":               "5",
		"entry-cache":              "5",
		"dir-entry-cache":          "5",
		"negative-entry-cache":     "3",
		"open-cache":               "5",
		"readdir-cache":            "true",
		"skip-dir-mtime":           "10s",
	}
	for flagName, expected := range want {
		var got string
		// Bool flags stringify as "true"/"false".
		switch flagName {
		case "writeback-cache", "writeback", "pack-small", "pack-defer-meta-write", "pack-local-wal", "meta-local-wal", "local-exec", "pack-skip-legacy-write", "readdir-cache":
			if ctx.Bool(flagName) {
				got = "true"
			} else {
				got = "false"
			}
		default:
			got = ctx.String(flagName)
		}
		if got != expected {
			t.Errorf("--profile=workload-optimized: %s want %q, got %q", flagName, expected, got)
		}
	}
}

func TestApplyMountProfile_UserOverrideIsHonoured(t *testing.T) {
	// User asks for the preset but with a longer pack-max-wait.
	ctx := makeMountProfileCtx(t, []string{
		"--profile=workload-optimized",
		"--pack-max-wait=1s",
		"--meta-wal-sync=durable",
	})
	if err := applyMountProfile(ctx); err != nil {
		t.Fatalf("applyMountProfile: %s", err)
	}
	if got := ctx.String("pack-max-wait"); got != "1s" {
		t.Errorf("user-set --pack-max-wait: want 1s, got %q", got)
	}
	if got := ctx.String("meta-wal-sync"); got != "durable" {
		t.Errorf("user-set --meta-wal-sync: want durable, got %q", got)
	}
	// The rest of the preset should still be in place.
	if !ctx.Bool("writeback-cache") {
		t.Errorf("writeback-cache should be set by preset")
	}
}

func TestApplyMountProfile_Empty(t *testing.T) {
	ctx := makeMountProfileCtx(t, []string{})
	if err := applyMountProfile(ctx); err != nil {
		t.Fatalf("applyMountProfile: %s", err)
	}
	if ctx.Bool("writeback-cache") {
		t.Errorf("no --profile: writeback-cache should stay false")
	}
	if ctx.Bool("pack-small") {
		t.Errorf("no --profile: pack-small should stay false")
	}
}

func TestApplyMountProfile_UnknownProfile(t *testing.T) {
	ctx := makeMountProfileCtx(t, []string{"--profile=does-not-exist"})
	err := applyMountProfile(ctx)
	if err == nil {
		t.Fatalf("want error for unknown profile, got nil")
	}
}
