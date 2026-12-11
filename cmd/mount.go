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

package cmd

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/urfave/cli/v2"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/metric"
	"github.com/juicedata/juicefs/pkg/usage"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/juicedata/juicefs/pkg/vfs"
)

func cmdMount() *cli.Command {
	return &cli.Command{
		Name:      "mount",
		Action:    mount,
		Category:  "SERVICE",
		Usage:     "Mount a volume",
		ArgsUsage: "META-URL MOUNTPOINT",
		Description: `
Mount the target volume at the mount point.

Examples:
# Mount in foreground
$ juicefs mount redis://localhost /mnt/jfs

# Mount in background with password protected Redis
$ juicefs mount redis://:mypassword@localhost /mnt/jfs -d
# A safer alternative
$ META_PASSWORD=mypassword juicefs mount redis://localhost /mnt/jfs -d

# Mount with a sub-directory as root
$ juicefs mount redis://localhost /mnt/jfs --subdir /dir/in/jfs

# Enable "writeback" mode, which improves performance at the risk of losing objects
$ juicefs mount redis://localhost /mnt/jfs -d --writeback

# Enable "read-only" mode
$ juicefs mount redis://localhost /mnt/jfs -d --read-only

# Disable metadata backup
$ juicefs mount redis://localhost /mnt/jfs --backup-meta 0`,
		Flags: expandFlags(mountFlags(), clientFlags(1.0), shareInfoFlags()),
	}
}

func exposeMetrics(c *cli.Context, registerer prometheus.Registerer, registry *prometheus.Registry) string {
	var ip, port string
	// default set
	ip, port, err := net.SplitHostPort(c.String("metrics"))
	if err != nil {
		logger.Fatalf("metrics format error %q: %v", c.String("metrics"), err)
	}
	go metric.UpdateMetrics(registerer)
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(
		registry,
		promhttp.HandlerOpts{
			// Opt into OpenMetrics to support exemplars.
			EnableOpenMetrics: true,
		},
	))
	registerer.MustRegister(collectors.NewBuildInfoCollector())

	// If not set metrics addr,the port will be auto set
	if !c.IsSet("metrics") {
		// If only set consul, ip will auto set
		if c.IsSet("consul") {
			ip, err = utils.GetLocalIp(c.String("consul"))
			if err != nil {
				logger.Errorf("Get local ip failed: %v", err)
				return ""
			}
		}
	}

	ln, err := net.Listen("tcp", net.JoinHostPort(ip, port))
	if err != nil {
		// Don't try other ports on metrics set but listen failed
		if c.IsSet("metrics") {
			logger.Errorf("listen on %q:%q failed: %v", ip, port, err)
			return ""
		}
		// Listen port on 0 will auto listen on a free port
		ln, err = net.Listen("tcp", net.JoinHostPort(ip, "0"))
		if err != nil {
			logger.Errorf("Listen failed: %v", err)
			return ""
		}
	}

	go func() {
		if err := http.Serve(ln, mux); err != nil {
			logger.Errorf("Serve for metrics: %s", err)
		}
	}()

	metricsAddr := ln.Addr().String()
	logger.Infof("Prometheus metrics listening on %q", metricsAddr)
	return metricsAddr
}

func wrapRegister(c *cli.Context, mp, name string) (prometheus.Registerer, *prometheus.Registry) {
	commonLabels := prometheus.Labels{"mp": mp, "vol_name": name, "juicefs_version": version.Version()}
	if h, err := os.Hostname(); err == nil {
		commonLabels["instance"] = h
	} else {
		logger.Warnf("cannot get hostname: %s", err)
	}
	if c.IsSet("custom-labels") {
		for _, kv := range strings.Split(c.String("custom-labels"), ";") {
			splited := strings.Split(kv, ":")
			if len(splited) != 2 {
				logger.Fatalf("invalid label format: %q", kv)
			}
			if utils.StringContains([]string{"mp", "vol_name", "instance"}, splited[0]) {
				logger.Warnf("overriding reserved label: %q", splited[0])
			}
			commonLabels[splited[0]] = splited[1]
		}
	}
	registry := prometheus.NewRegistry() // replace default so only JuiceFS metrics are exposed
	registerer := prometheus.WrapRegistererWithPrefix("juicefs_",
		prometheus.WrapRegistererWith(commonLabels, registry))

	registerer.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registerer.MustRegister(collectors.NewGoCollector())
	return registerer, registry
}

func updateFormat(c *cli.Context) func(*meta.Format) {
	return func(format *meta.Format) {
		if c.IsSet("bucket") {
			format.Bucket = c.String("bucket")
		}
		if c.IsSet("storage") {
			format.Storage = c.String("storage")
		}
		or := func(x, y string) string {
			if x != "" {
				return x
			}
			return y
		}
		t := c.String("tag")
		if !object.ValidateTag(t) {
			logger.Warnf("Invalid tag format: %s", t)
			t = ""
		}
		format.Tiers[0] = object.Tier{
			ID:  0,
			Sc:  or(c.String("storage-class"), format.Tiers[0].Sc),
			Tag: or(t, format.Tiers[0].Tag),
		}
		if c.IsSet("upload-limit") {
			format.UploadLimit = utils.ParseMbps(c, "upload-limit")
		}
		if c.IsSet("download-limit") {
			format.DownloadLimit = utils.ParseMbps(c, "download-limit")
		}
	}
}

func relPathToAbs(ss []string) []string {
	for i, d := range ss {
		if strings.HasPrefix(d, "/") {
			continue
		} else if strings.HasPrefix(d, "~/") {
			if h, err := os.UserHomeDir(); err == nil {
				ss[i] = filepath.Join(h, d[1:])
			} else {
				logger.Fatalf("Expand user home dir of %q: %s", d, err)
			}
		} else {
			if ad, err := filepath.Abs(d); err == nil {
				ss[i] = ad
			} else {
				logger.Fatalf("Find absolute path of %q: %s", d, err)
			}
		}
	}
	return ss
}

func cacheDirPathToAbs(c *cli.Context) {
	if runtime.GOOS != "windows" {
		if cd := c.String("cache-dir"); cd != "memory" {
			ds := utils.SplitDir(cd)
			ds = relPathToAbs(ds)
			for i, a := range os.Args {
				if a == cd || a == "--cache-dir="+cd {
					os.Args[i] = a[:len(a)-len(cd)] + strings.Join(ds, string(os.PathListSeparator))
				}
			}
		}
	}

	if rpAcLog := c.String("access-log"); rpAcLog != "" {
		ap, err := filepath.Abs(rpAcLog)
		if err == nil && ap != rpAcLog {
			for i, a := range os.Args {
				if a == rpAcLog || a == "--access-log="+rpAcLog {
					os.Args[i] = a[:len(a)-len(rpAcLog)] + ap
					break
				}
			}
		}
	}
}

func daemonRun(c *cli.Context, addr string, vfsConf *vfs.Config) {
	cacheDirPathToAbs(c)
	_ = expandPathForEmbedded(addr)
	// The default log to syslog is only in daemon mode.
	utils.InitLoggers(!c.Bool("no-syslog"))
	err := makeDaemon(c, vfsConf)
	if err != nil {
		logger.Fatalf("Failed to make daemon: %s", err)
	}
	if runtime.GOOS == "linux" {
		log.SetOutput(os.Stderr)
	}
}

func expandPathForEmbedded(addr string) string {
	embeddedSchemes := []string{"sqlite3://", "badger://"}
	for _, es := range embeddedSchemes {
		if strings.HasPrefix(addr, es) {
			path := addr[len(es):]
			absPath, err := filepath.Abs(path)
			if err == nil && absPath != path {
				for i, a := range os.Args {
					if a == addr {
						expanded := es + absPath
						os.Args[i] = expanded
						return expanded
					}
				}
			}
		}
	}
	return addr
}

func getVfsConf(c *cli.Context, metaConf *meta.Config, format *meta.Format, chunkConf *chunk.Config) *vfs.Config {
	cfg := &vfs.Config{
		Meta:   metaConf,
		Format: *format,
		Security: &vfs.SecurityConfig{
			EnableCap:     c.Bool("enable-cap"),
			EnableSELinux: c.Bool("enable-selinux"),
		},
		Version:         version.Version(),
		Chunk:           chunkConf,
		BackupMeta:      utils.Duration(c.String("backup-meta")),
		BackupSkipTrash: c.Bool("backup-skip-trash"),
		Port:            &vfs.Port{DebugAgent: debugAgent, PyroscopeAddr: c.String("pyroscope")},
		PrefixInternal:  c.Bool("prefix-internal"),
		MetaLocalWAL:    c.Bool("meta-local-wal"),
		MetaWALDir:      c.String("meta-wal-dir"),
		MetaWALSync:     c.String("meta-wal-sync"),
		LocalExec:       c.Bool("local-exec"),
		LocalExecDir:    c.String("local-exec-dir"),
		LocalExecSyncInterval: utils.Duration(
			c.String("local-exec-sync-interval"),
		),
		Pid:          os.Getpid(),
		PPid:         os.Getppid(),
		UMask:        0xFFFF,
		HideInternal: c.Bool("hide-internal"),
		Mountpoint:   metaConf.MountPoint,
	}

	if c.IsSet("umask") {
		umask, err := strconv.ParseUint(c.String("umask"), 8, 16)
		if err != nil {
			logger.Fatalf("invalid umask %q: %s", c.String("umask"), err)
		}
		cfg.UMask = uint16(umask)
	}

	skip_check := os.Getenv("SKIP_BACKUP_META_CHECK") == "true"
	if !skip_check && cfg.BackupMeta > 0 && cfg.BackupMeta < time.Minute*5 {
		logger.Fatalf("backup-meta should not be less than 5 minutes: %s", cfg.BackupMeta)
	}
	return cfg
}

func configureLocalExec(conf *vfs.Config) error {
	if conf == nil || !conf.LocalExec {
		return nil
	}
	if runtime.GOOS != "linux" {
		return fmt.Errorf("--local-exec is supported only on Linux")
	}
	if conf.Meta == nil || conf.Chunk == nil {
		return fmt.Errorf("--local-exec requires mount metadata and chunk configuration")
	}
	if conf.Meta.ReadOnly {
		return fmt.Errorf("--local-exec does not support read-only mounts")
	}
	if conf.LocalExecSyncInterval <= 0 {
		return fmt.Errorf("--local-exec-sync-interval must be greater than zero")
	}

	visible, err := filepath.Abs(conf.Meta.MountPoint)
	if err != nil {
		return fmt.Errorf("resolve local-exec mountpoint: %w", err)
	}
	root := strings.TrimSpace(conf.LocalExecDir)
	if root == "" {
		if conf.Chunk.CacheDir == "" || conf.Chunk.CacheDir == "memory" {
			return fmt.Errorf("--local-exec requires an on-disk --cache-dir or explicit --local-exec-dir")
		}
		cacheRoot := strings.Split(conf.Chunk.CacheDir, string(os.PathListSeparator))[0]
		mountID := sha256.Sum256([]byte(visible + "\x00" + conf.Meta.Subdir))
		root = filepath.Join(filepath.Dir(cacheRoot), ".juicefs-local-exec", filepath.Base(cacheRoot), fmt.Sprintf("%x", mountID[:8]))
	} else {
		root, err = filepath.Abs(root)
		if err != nil {
			return fmt.Errorf("resolve local-exec directory: %w", err)
		}
	}
	if pathsOverlap(root, visible) {
		return fmt.Errorf("--local-exec-dir %q must not overlap mountpoint %q", root, visible)
	}

	conf.Mountpoint = visible
	conf.LocalExecMountpoint = visible
	conf.LocalExecDir = root
	conf.LocalExecDrainStatus = filepath.Join(root, "drain.json")
	conf.Meta.MountPoint = filepath.Join(root, "target")
	if conf.MetaLocalWAL {
		logger.Infof("--local-exec owns foreground acknowledgement; disabling nested --meta-local-wal on the hidden replication target")
		conf.MetaLocalWAL = false
	}
	return nil
}

func pathsOverlap(a, b string) bool {
	contains := func(parent, child string) bool {
		rel, err := filepath.Rel(parent, child)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
	}
	return contains(a, b) || contains(b, a)
}

func registerMetaMsg(m meta.Meta, store chunk.ChunkStore, chunkConf *chunk.Config) {
	m.OnMsg(meta.DeleteSlice, func(args ...interface{}) error {
		return store.Remove(args[0].(uint64), int(args[1].(uint32)))
	})
	m.OnMsg(meta.CompactChunk, func(args ...interface{}) error {
		return vfs.Compact(*chunkConf, store, args[0].([]meta.Slice), args[1].(uint64), args[2].(uint8))
	})
}

func readConfig(mp string) ([]byte, error) {
	contents, err := os.ReadFile(filepath.Join(mp, ".jfs.config"))
	if os.IsNotExist(err) {
		contents, err = os.ReadFile(filepath.Join(mp, ".config"))
	}
	return contents, err
}

func getMetaConf(c *cli.Context, mp string, readOnly bool) *meta.Config {
	conf := meta.DefaultConf()
	conf.Retries = c.Int("io-retries")
	conf.MaxDeletes = c.Int("max-deletes")
	conf.SkipDirNlink = c.Int("skip-dir-nlink")
	conf.ReadOnly = readOnly
	conf.NoBGJob = c.Bool("no-bgjob")
	conf.OpenCache = utils.Duration(c.String("open-cache"))
	conf.OpenCacheLimit = c.Uint64("open-cache-limit")
	conf.Heartbeat = utils.Duration(c.String("heartbeat"))
	conf.MountPoint = mp
	conf.Subdir = c.String("subdir")
	conf.SkipDirMtime = utils.Duration(c.String("skip-dir-mtime"))
	conf.Sid, _ = strconv.ParseUint(os.Getenv("_JFS_META_SID"), 10, 64)
	conf.SortDir = c.Bool("sort-dir")
	conf.FastStatfs = c.Bool("fast-statfs")

	atimeMode := c.String("atime-mode")
	if atimeMode != meta.RelAtime && atimeMode != meta.StrictAtime && atimeMode != meta.NoAtime {
		logger.Warnf("unknown atime-mode %q, changed to %q", atimeMode, meta.NoAtime)
		atimeMode = meta.NoAtime
	}
	conf.AtimeMode = atimeMode

	// Parse network interfaces
	if ifaces := c.String("network-interfaces"); ifaces != "" {
		conf.NetworkInterfaces = strings.Split(ifaces, ",")
		// Trim whitespace from each interface name
		for i := range conf.NetworkInterfaces {
			conf.NetworkInterfaces[i] = strings.TrimSpace(conf.NetworkInterfaces[i])
		}
	}

	return conf
}

func getChunkConf(c *cli.Context, format *meta.Format) *chunk.Config {
	cm, err := strconv.ParseUint(c.String("cache-mode"), 8, 32)
	if err != nil {
		logger.Warnf("Invalid cache-mode %q, using default value 0600", c.String("cache-mode"))
		cm = 0600
	}
	chunkConf := &chunk.Config{
		BlockSize:  format.BlockSize * 1024,
		Compress:   format.Compression,
		HashPrefix: format.HashPrefix,

		GetTimeout:             utils.Duration(c.String("get-timeout")),
		PutTimeout:             utils.Duration(c.String("put-timeout")),
		MaxUpload:              c.Int("max-uploads"),
		MaxDownload:            c.Int("max-downloads"),
		MaxStageWrite:          c.Int("max-stage-write"),
		MaxRetries:             c.Int("io-retries"),
		Writeback:              c.Bool("writeback"),
		WritebackThresholdSize: int(utils.ParseBytes(c, "writeback-threshold-size", 'B')),
		Prefetch:               c.Int("prefetch"),
		BufferSize:             utils.ParseBytes(c, "buffer-size", 'M'),
		UploadLimit:            utils.ParseMbps(c, "upload-limit") * 1e6 / 8,
		DownloadLimit:          utils.ParseMbps(c, "download-limit") * 1e6 / 8,
		UploadDelay:            utils.Duration(c.String("upload-delay")),
		UploadHours:            c.String("upload-hours"),

		CacheDir:          c.String("cache-dir"),
		CacheSize:         utils.ParseBytes(c, "cache-size", 'M'),
		CacheItems:        c.Int64("cache-items"),
		FreeSpace:         float32(c.Float64("free-space-ratio")),
		CacheMode:         os.FileMode(cm),
		CacheFullBlock:    !c.Bool("cache-partial-only"),
		CacheLargeWrite:   c.Bool("cache-large-write"),
		CacheChecksum:     c.String("verify-cache-checksum"),
		CacheEviction:     c.String("cache-eviction"),
		CacheScanInterval: utils.Duration(c.String("cache-scan-interval")),
		CacheExpire:       utils.Duration(c.String("cache-expire")),
		OSCache:           os.Getenv("JFS_DROP_OSCACHE") == "",
		AutoCreate:        true,
	}
	if c.IsSet("max-readahead") {
		chunkConf.Readahead = int(utils.ParseBytes(c, "max-readahead", 'M'))
	} else {
		chunkConf.Readahead = 8 * chunkConf.BlockSize
	}

	if chunkConf.UploadLimit == 0 {
		chunkConf.UploadLimit = format.UploadLimit * 1e6 / 8
	}
	if chunkConf.DownloadLimit == 0 {
		chunkConf.DownloadLimit = format.DownloadLimit * 1e6 / 8
	}

	// A volume that contains packed-only slices must enable the pack lookup
	// path on every client. --pack-small controls whether this mount creates
	// new packs; it is not a safe opt-out from reading existing packs.
	packWrites := c.Bool("pack-small") && format.PackSmallFiles
	configurePackedSliceMode(chunkConf, format.PackSmallFiles, packWrites)
	if packWrites {
		chunkConf.PackThreshold = int(utils.ParseBytes(c, "pack-threshold", 'B'))
		if s := utils.ParseBytes(c, "pack-size", 'B'); s > 0 {
			chunkConf.PackSize = int(s)
		}
		chunkConf.PackMaxWait = utils.Duration(c.String("pack-max-wait"))
		chunkConf.PackMaxEntries = c.Int("pack-max-entries")
		// Phase C follow-up: latency-oriented early-flush threshold.
		// Only meaningful together with --pack-small.
		if s := utils.ParseBytes(c, "pack-min-payload", 'B'); s > 0 {
			chunkConf.PackMinPayload = int(s)
		}
		// Phase 4a: opt-in to the "no double write" mode. Only takes
		// effect when packing itself is on, which we already required
		// above. See chunk.Config.PackSkipLegacyWrite for the exact
		// durability semantics.
		chunkConf.PackSkipLegacyWrite = c.Bool("pack-skip-legacy-write")
		// Phase C: opt-in to batched per-pack WriteBatch instead of
		// N serial m.Write txns. Same "requires --pack-small" rule
		// as PackSkipLegacyWrite; enforced together below.
		chunkConf.PackDeferMetaWrite = c.Bool("pack-defer-meta-write")
		chunkConf.PackLocalWAL = c.Bool("pack-local-wal")
		chunkConf.PackWALDir = c.String("pack-wal-dir")
	} else if c.Bool("pack-small") && !format.PackSmallFiles {
		logger.Warnf("--pack-small was set but the volume's Format has PackSmallFiles=false; " +
			"run `juicefs format --enable-packing` first. Packing stays disabled.")
	} else if c.Bool("pack-skip-legacy-write") && !c.Bool("pack-small") {
		logger.Warnf("--pack-skip-legacy-write requires --pack-small; ignoring.")
	} else if c.Bool("pack-defer-meta-write") && !c.Bool("pack-small") {
		logger.Warnf("--pack-defer-meta-write requires --pack-small; ignoring.")
	} else if c.Bool("pack-local-wal") && !c.Bool("pack-small") {
		logger.Warnf("--pack-local-wal requires --pack-small; ignoring.")
	}
	if s := utils.ParseBytes(c, "tiny-inline-threshold", 'B'); s > 0 {
		chunkConf.TinyInlineThreshold = int(s)
	}

	chunkConf.SelfCheck(format.UUID)
	return chunkConf
}

func configurePackedSliceMode(conf *chunk.Config, volumeEnabled, writeEnabled bool) {
	if conf == nil || !volumeEnabled {
		return
	}
	conf.PackSmallFiles = true
	conf.PackReadOnly = !writeEnabled
}

func initBackgroundTasks(c *cli.Context, vfsConf *vfs.Config, metaConf *meta.Config, m meta.Meta, blob object.ObjectStorage, registerer prometheus.Registerer, registry *prometheus.Registry) {
	metricsAddr := exposeMetrics(c, registerer, registry)
	m.InitMetrics(registerer)
	if !metaConf.NoBGJob {
		m.InitSharedMetrics(registerer)
	}
	vfs.InitMetrics(registerer)
	vfsConf.Port.PrometheusAgent = metricsAddr
	if c.IsSet("consul") {
		metadata := make(map[string]string)
		metadata["mountPoint"] = vfsConf.Mountpoint
		metric.RegisterToConsul(c.String("consul"), metricsAddr, metadata)
		vfsConf.Port.ConsulAddr = c.String("consul")
	}
	if !metaConf.ReadOnly && !metaConf.NoBGJob && vfsConf.BackupMeta > 0 {
		registerer.MustRegister(vfs.LastBackupTimeG)
		registerer.MustRegister(vfs.LastBackupDurationG)
		go vfs.Backup(m, blob, vfsConf.BackupMeta, vfsConf.BackupSkipTrash)
	} else {
		logger.Warnf("Metadata backup is disabled")
	}
	if !c.Bool("no-usage-report") {
		go usage.ReportUsage(m, version.Version())
	}
}

type storageHolder struct {
	object.ObjectStorage
	fmt meta.Format
}

func (h *storageHolder) Shutdown() {
	object.Shutdown(h.ObjectStorage)
}

func NewReloadableStorage(format *meta.Format, cli meta.Meta, patch func(*meta.Format)) (object.ObjectStorage, error) {
	if patch != nil {
		patch(format)
	}
	blob, err := createStorage(*format)
	if err != nil {
		return nil, err
	}
	holder := &storageHolder{
		ObjectStorage: blob,
		fmt:           *format, // keep a copy to find the change
	}
	cli.OnReload(func(new *meta.Format) {
		if patch != nil {
			patch(new)
		}
		old := &holder.fmt
		if new.Storage != old.Storage || new.Bucket != old.Bucket || new.AccessKey != old.AccessKey || new.SecretKey != old.SecretKey || new.SessionToken != old.SessionToken || new.Tiers[0].Sc != old.Tiers[0].Sc || !reflect.DeepEqual(new.Tiers, old.Tiers) {
			logger.Infof("found new configuration: storage=%q bucket=%q ak=%q storageClass=%q tiers=%v", new.Storage, new.Bucket, new.AccessKey, new.Tiers[0].Sc, new.Tiers)
			newBlob, err := createStorage(*new)
			if err != nil {
				logger.Warnf("object storage: %s", err)
				return
			}
			holder.ObjectStorage = newBlob
			holder.fmt = *new
		}
	})
	return holder, nil
}

func insideContainer() bool {
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	mountinfo, err := os.Open("/proc/1/mountinfo")
	if err != nil {
		if os.IsNotExist(err) {
			return false
		} else {
			logger.Warnf("Open /proc/1/mountinfo: %s", err)
			return false
		}
	}
	defer mountinfo.Close()
	scanner := bufio.NewScanner(mountinfo)
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) > 8 && fields[4] == "/" {
			fstype := fields[8]
			return strings.Contains(fstype, "overlay") || strings.Contains(fstype, "aufs")
		}
	}
	if err = scanner.Err(); err != nil {
		logger.Warnf("scan /proc/1/mountinfo: %s", err)
	}
	return false
}

func getDefaultLogDir() string {
	var defaultLogDir = "/var/log"
	switch runtime.GOOS {
	case "linux":
		if os.Getuid() == 0 {
			break
		}
		fallthrough
	case "darwin":
		homeDir, err := os.UserHomeDir()
		if err != nil {
			logger.Warn(err)
			homeDir = defaultLogDir
		}
		defaultLogDir = path.Join(homeDir, ".juicefs")
	case "windows":
		homeDir, err := os.UserHomeDir()
		if err != nil {
			logger.Fatalf("%v", err)
		}
		defaultLogDir = path.Join(homeDir, ".juicefs")
	}
	return defaultLogDir
}

func mount(c *cli.Context) error {
	setup(c, 2)
	// Expand --profile=<name> preset BEFORE reading any of the specific
	// mount flags, so that all downstream c.Bool/c.String/c.Int calls
	// see the preset values (unless the user has overridden them
	// explicitly on the command line — applyMountProfile is a no-op
	// for any flag the user already set).
	if err := applyMountProfile(c); err != nil {
		return err
	}
	addr := c.Args().Get(0)
	removePassword(addr)
	mp := c.Args().Get(1)

	stage := getDaemonStage()
	if stage < 0 || stage > 2 {
		logger.Fatalf("Invalid daemon stage: %d", stage)
	}
	supervisor := os.Getenv("JFS_SUPERVISOR")
	if supervisor != "" || runtime.GOOS == "windows" {
		stage = 3
	}

	var err error
	if stage == 0 || supervisor == "test" {
		err = utils.WithTimeout(context.TODO(), func(context.Context) error {
			mp, err = filepath.Abs(mp)
			return err
		}, time.Second*3)
		if err != nil {
			logger.Fatalf("abs %q: %s", mp, err)
		}
		if mp == "/" {
			logger.Fatalf("should not mount on the root directory")
		}
		prepareMp(mp)
		if runtime.GOOS == "linux" && c.Bool("update-fstab") && !calledViaMount(os.Args) && !insideContainer() {
			if os.Getuid() != 0 {
				logger.Warnf("--update-fstab should be used with root")
			} else {
				var e1, e2 error
				if e1 = tryToInstallMountExec(); e1 != nil {
					logger.Warnf("failed to create /sbin/mount.juicefs: %s", e1)
				}
				if e2 = updateFstab(c); e2 != nil {
					logger.Warnf("failed to update fstab: %s", e2)
				}
				if e1 == nil && e2 == nil {
					logger.Infof("Successfully updated fstab, now you can mount with `mount %q`", mp)
				}
			}
		}
	}

	var format = &meta.Format{}
	var metaCli meta.Meta
	var blob object.ObjectStorage
	metaConf := getMetaConf(c, mp, c.Bool("read-only") || utils.StringContains(strings.Split(c.String("o"), ","), "ro"))
	if runtime.GOOS == "windows" {
		metaConf.CaseInsensi = !c.Bool("case-sensitive")
	}
	// stage 0: check the connection to fail fast
	// stage 2: need the volume name to check if it's already mounted
	// stage 3: the real service process
	if stage != 1 {
		metaCli = meta.NewClient(addr, metaConf)
		format, err = metaCli.Load(true)
		if err != nil {
			return err
		}
	}

	chunkConf := getChunkConf(c, format)
	vfsConf := getVfsConf(c, metaConf, format, chunkConf)
	if err = configureLocalExec(vfsConf); err != nil {
		return err
	}
	setFuseOption(c, format, vfsConf)
	if stage == 0 || stage == 3 {
		blob, err = NewReloadableStorage(format, metaCli, updateFormat(c))
		if err != nil {
			return fmt.Errorf("object storage: %s", err)
		}
		logger.Infof("Data use %s", blob)

	}

	if stage < 3 {
		// supervisor serves no user request
		if metaCli != nil {
			if err = metaCli.Shutdown(); err != nil {
				logger.Errorf("[pid=%d] meta shutdown: %s", os.Getpid(), err)
			}
		}
		if blob != nil {
			// test storage at startup to fail fast instead of throwing EIO in the middle of user's workload
			if c.Bool("check-storage") {
				start := time.Now()
				if err = test(context.Background(), blob); err != nil {
					logger.Errorf("Object storage test failed: %s", err)
					return err
				} else {
					logger.Infof("Object storage test passed in %s", time.Since(start))
				}
			}
			object.Shutdown(blob)
		}
		var foreground bool
		if runtime.GOOS == "windows" || !c.Bool("background") || os.Getenv("JFS_FOREGROUND") != "" {
			foreground = true
		} else if c.Bool("background") || os.Getenv("__DAEMON_STAGE") != "" {
			foreground = false
		} else {
			foreground = os.Getppid() == 1 && !insideContainer()
		}
		if foreground {
			go checkMountpoint(format.Name, mp, c.String("log"), false)
		} else {
			daemonRun(c, addr, vfsConf) // only stage 0 needs the vfsConf
		}
		os.Setenv("JFS_SUPERVISOR", strconv.Itoa(os.Getppid()))
		return launchMount(c, mp, vfsConf)
	} else if runtime.GOOS == "windows" && c.Bool("background") {
		daemonRun(c, addr, vfsConf)
		return nil
	}
	logger.Infof("JuiceFS version %s", version.Version())

	if commPath := os.Getenv("_FUSE_FD_COMM"); commPath != "" {
		vfsConf.CommPath = commPath
		vfsConf.StatePath = fmt.Sprintf("/tmp/state%d.json", os.Getppid())
	}

	if st := metaCli.Chroot(meta.Background(), metaConf.Subdir); st != 0 {
		return st
	}
	// Wrap the default registry, all prometheus.MustRegister() calls should be afterwards
	registerer, registry := wrapRegister(c, mp, format.Name)

	store := chunk.NewCachedStore(blob, *chunkConf, registerer)
	registerMetaMsg(metaCli, store, chunkConf)

	err = metaCli.NewSession(true)
	if err != nil {
		logger.Fatalf("new session: %s", err)
	}

	metaCli.OnReload(func(fmt *meta.Format) {
		updateFormat(c)(fmt)
		store.UpdateLimit(fmt.UploadLimit, fmt.DownloadLimit)
	})
	v, err := vfs.NewVFS(vfsConf, metaCli, store, registerer, registry)
	if err != nil {
		logger.Fatalf("initialize VFS: %s", err)
	}
	// Deferred pack metadata must not reach Redis before the local metadata
	// WAL has replicated the corresponding inode create.
	if cs, ok := store.(interface {
		SetPackedSliceRegistryChecked(chunk.PackedSliceRegistry) error
	}); ok {
		if err := cs.SetPackedSliceRegistryChecked(vfs.NewMetaPackAdapterWithCreateBarrier(metaCli, v.WaitForMetaCreates)); err != nil {
			logger.Fatalf("initialize small-file packing: %s", err)
		}
	}
	installHandler(metaCli, mp, v, blob)
	v.UpdateFormat = updateFormat(c)
	initBackgroundTasks(c, vfsConf, metaConf, metaCli, blob, registerer, registry)
	serveErr := mountMain(v, c)
	flushErr := v.FlushAll("")
	if flushErr != nil {
		logger.Errorf("flush all delayed data: %s", flushErr)
	}
	// Small-file packing (RFC-2 Phase 1c): drain packer buffers before we
	// close the meta session. StopPacker is a no-op when packing wasn't
	// enabled.
	if sp, ok := store.(interface{ StopPacker() }); ok {
		sp.StopPacker()
	}
	closeSessionErr := metaCli.CloseSession()
	object.Shutdown(blob)
	drainErr := serveErr
	if drainErr == nil {
		drainErr = flushErr
	}
	if drainErr == nil {
		drainErr = closeSessionErr
	}
	if vfsConf.LocalExecDrainStatus != "" {
		if statusErr := writeLocalExecDrainStatus(vfsConf.LocalExecDrainStatus, drainErr); drainErr == nil && statusErr != nil {
			drainErr = statusErr
		}
	}
	if drainErr == nil {
		logger.Infof("The juicefs mount process exit successfully, mountpoint: %q", metaConf.MountPoint)
	}
	return drainErr
}
