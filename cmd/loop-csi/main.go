/*
Copyright 2026 scclabs.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// loop-csi is a Kubernetes CSI driver that serves ReadWriteOnce volumes as
// sparse ext4 or XFS images (disk.img, optionally LUKS2-encrypted or exposed
// as a raw block device) on a shared filesystem (GPFS, VAST NFS, CephFS).
// One binary serves both roles:
//
//	--mode=controller  next to csi-provisioner, csi-resizer, csi-snapshotter
//	--mode=node        in a privileged DaemonSet next to node-driver-registrar
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/scclabs/loop-csi/internal/driver"
	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// version is set with -ldflags "-X main.version=...".
var version = "dev"

const (
	poolRequiredMsg = "at least one --pool is required"
	modeController  = "controller"
	modeNode        = "node"
)

type poolFlags []driver.Pool

func (p *poolFlags) String() string {
	parts := make([]string, 0, len(*p))
	for _, x := range *p {
		parts = append(parts, x.Name+"="+x.Path)
	}
	return strings.Join(parts, ",")
}

func (p *poolFlags) Set(v string) error {
	pool, err := driver.ParsePool(v)
	if err != nil {
		return err
	}
	*p = append(*p, pool)
	return nil
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(v string) error {
	v = strings.TrimSpace(v)
	if v == "" {
		return fmt.Errorf("value must not be empty")
	}
	*s = append(*s, v)
	return nil
}

type runConfig struct {
	driverName             string
	endpoint               string
	mode                   string
	nodeID                 string
	stateDir               string
	logLevel               string
	allowLocal             bool
	pools                  poolFlags
	waitPools              stringSliceFlag
	metricsAddr            string
	enableTopology         bool
	maxVolumesPerNode      int64
	maxEphemeralSize       string
	freezeTimeout          time.Duration
	freezeWait             time.Duration
	copyBandwidthLimit     string
	poolReservePercent     int
	overprovisionRatio     float64
	orphanCleanupInterval  time.Duration
	orphanMinAge           time.Duration
	orphanEphemeralGrace   time.Duration
	trashRetention         time.Duration
	imageTemplates         bool
	maxConcurrentTrims     int
	cgroupRoot             string
	udevRulesDir           string
	poolWaitTimeout        time.Duration
	nbdDeadConnTimeout     time.Duration
	nbdRequestTimeout      time.Duration
	nbdCoalesceMemoryLimit string
	nbdRequireNetlink      bool
	selfFence              bool
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "inspect":
			if err := runInspect(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "inspect: %v\n", err)
				os.Exit(1)
			}
			return
		case "pool-mounter":
			if err := runPoolMounter(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "pool-mounter: %v\n", err)
				os.Exit(1)
			}
			return
		}
	}

	var (
		cfg  runConfig
		node driver.NodeServer
	)
	bindMainFlags(&cfg, &node)
	flag.Parse()

	if cfg.stateDir == "" {
		cfg.stateDir = "/var/lib/kubelet/plugins/" + cfg.driverName
	}

	log, cleanup, err := newLogger(cfg.logLevel)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --log-level: %v\n", err)
		os.Exit(1)
	}
	defer cleanup()
	log = log.WithValues("mode", cfg.mode, "driver", cfg.driverName)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	if err := run(logr.NewContext(ctx, log), &cfg, &node); err != nil {
		log.Error(err, "Exiting")
		os.Exit(1)
	}
}

func bindMainFlags(cfg *runConfig, node *driver.NodeServer) {
	flag.StringVar(&cfg.driverName, "driver-name", driver.DefaultDriverName, "CSI driver name.")
	flag.StringVar(&cfg.endpoint, "endpoint", "unix:///csi/csi.sock", "CSI endpoint.")
	flag.StringVar(&cfg.mode, "mode", "", "controller or node.")
	flag.StringVar(&cfg.nodeID, "node-id", os.Getenv("NODE_NAME"), "Node name (node mode).")
	flag.StringVar(&cfg.stateDir, "state-dir", "",
		"Node-local state and private mounts; defaults to /var/lib/kubelet/plugins/<driver-name> "+
			"and must be under the kubelet root with Bidirectional propagation (node mode).")
	flag.Var(&cfg.pools, "pool",
		"Shared-filesystem pool as name=/path, repeatable. The path must match across nodes and controller.")
	flag.DurationVar(&node.LeaseInterval, "lease-interval", driver.DefaultLeaseInterval,
		"How often a node renews the lease of a read-write volume.")
	flag.DurationVar(&node.LeaseTTL, "lease-ttl", driver.DefaultLeaseTTL,
		"How long a lease without renewal blocks other nodes.")
	flag.StringVar(&cfg.logLevel, "log-level", "info", "Log level: debug, info, warn, error.")
	flag.BoolVar(&cfg.allowLocal, "allow-unshared-pools", false,
		"Accept pools that are not on a shared filesystem (nfs, gpfs, ceph, lustre). "+
			"Only for tests and single-node clusters: without the check, a missing mount "+
			"puts volumes on a node's local disk.")
	flag.StringVar(&cfg.metricsAddr, "metrics-addr", "",
		"Address to expose Prometheus /metrics and /healthz (disabled when empty).")
	flag.BoolVar(&cfg.enableTopology, "enable-topology", true,
		"Advertise per-pool CSI topology segments (<driver-name>/pool-<pool>).")
	flag.Int64Var(&cfg.maxVolumesPerNode, "max-volumes-per-node", 0,
		"Maximum volumes reportable per node in NodeGetInfo (0 means unlimited).")
	flag.StringVar(&cfg.maxEphemeralSize, "max-ephemeral-volume-size", "10Gi",
		"Maximum size allowed for CSI inline ephemeral volumes on this node.")
	flag.DurationVar(&cfg.freezeTimeout, "freeze-timeout", driver.DefaultFreezeTimeout,
		"Maximum time a node keeps a volume frozen during a live snapshot or clone.")
	flag.DurationVar(&cfg.freezeWait, "freeze-wait", driver.DefaultFreezeWait,
		"How long CreateSnapshot or live Clone waits for node freeze acknowledgement.")
	flag.DurationVar(&node.FreezePollInterval, "freeze-poll-interval", driver.DefaultFreezePollInterval,
		"How often the node polls for live freeze requests.")
	flag.StringVar(&cfg.copyBandwidthLimit, "copy-bandwidth-limit", "0",
		"Bandwidth limit for snapshot/clone image copies (e.g. 200Mi; 0 means unlimited).")
	flag.IntVar(&cfg.poolReservePercent, "pool-reserve-percent", 0,
		"Percentage of pool capacity reserved from scheduling/provisioning (0-95).")
	flag.Float64Var(&cfg.overprovisionRatio, "overprovision-ratio", 1.0,
		"Capacity overprovisioning multiplier reported in GetCapacity (>= 1.0).")
	flag.DurationVar(&cfg.orphanCleanupInterval, "orphan-cleanup-interval", time.Hour,
		"Interval for controller background orphan temp/ephemeral GC "+
			"(0 disables orphan cleanup; --trash-retention still purges expired trash).")
	flag.DurationVar(&cfg.orphanMinAge, "orphan-min-age", time.Hour,
		"Minimum age before an orphan temporary file is removed by garbage collection.")
	flag.DurationVar(&cfg.orphanEphemeralGrace, "orphan-ephemeral-grace", time.Hour,
		"How long a CSI ephemeral volume must look abandoned (no lock, stale lease and node lease) "+
			"before controller garbage collection deletes it (negative disables).")
	flag.DurationVar(&cfg.trashRetention, "trash-retention", 0,
		"How long soft-deleted volumes are retained in <pool>/.trash before GC purges them (0 disables soft-delete).")
	flag.BoolVar(&cfg.imageTemplates, "image-templates", true,
		"Format each distinct filesystem/size/mkfs-option combination once into <pool>/.templates "+
			"and create new volumes by cloning it (reflink or sparse copy) plus a UUID change.")
	flag.DurationVar(&node.LegacyFreezeWindow, "legacy-freeze-window", driver.DefaultLegacyFreezeWindow,
		"How long after start a node also polls v0.x per-volume freeze.req files, "+
			"for live snapshots by a not yet upgraded controller (negative disables).")
	flag.IntVar(&cfg.maxConcurrentTrims, "max-concurrent-trims", 2,
		"Maximum concurrent periodic FITRIM operations on a node.")
	flag.StringVar(&cfg.cgroupRoot, "cgroup-root", driver.DefaultCgroupRoot,
		"Cgroup v2 filesystem root used for per-pod block I/O QoS limits.")
	flag.StringVar(&cfg.udevRulesDir, "udev-rules-dir", driver.DefaultUdevRulesDir,
		"Host runtime udev rules directory where node mode installs nowatch/UDISKS_IGNORE rules "+
			"for loop-csi NBD/loop devices (empty disables).")
	flag.DurationVar(&cfg.poolWaitTimeout, "pool-wait-timeout", 0,
		"How long node mode waits on cold start (no recovered active volumes) for pools to become usable "+
			"before serving CSI (useful with PVC pool-mounter anchors; 0 disables waiting).")
	flag.Var(&cfg.waitPools, "wait-pool",
		"Pool name to wait for during --pool-wait-timeout (repeatable; defaults to all configured --pool entries).")
	flag.DurationVar(&cfg.nbdDeadConnTimeout, "nbd-dead-conn-timeout", 0,
		"Kernel NBD netlink dead-connection pause window across node plugin restarts "+
			"(0 = auto: min(60s, 2/3 * --lease-ttl); explicit value must be < --lease-ttl).")
	defaultReqTimeout := time.Duration(nbddev.DefaultRequestTimeoutSeconds) * time.Second
	flag.DurationVar(&cfg.nbdRequestTimeout, "nbd-request-timeout", defaultReqTimeout,
		"Kernel NBD per-request timeout; set above underlying shared-storage failover SLA.")
	flag.StringVar(&cfg.nbdCoalesceMemoryLimit, "nbd-coalesce-memory-limit", "128Mi",
		"Node-wide dirty stripe memory budget shared across all NBD write coalescers (0 disables cap).")
	flag.BoolVar(&cfg.nbdRequireNetlink, "nbd-require-netlink", false,
		"Refuse falling back from NBD Generic Netlink to legacy /dev/nbd0..15 ioctl mode (which disconnects on restart).")
	flag.BoolVar(&cfg.selfFence, "self-fence", true,
		"Actively self-fence local RW volumes before --lease-ttl expires when lease renewal fails continuously.")
}

func parsePoolMounterArgs(args []string) (driver.PoolMounterConfig, string, error) {
	fs := flag.NewFlagSet("pool-mounter", flag.ContinueOnError)
	var (
		cfg      driver.PoolMounterConfig
		logLevel string
	)
	fs.StringVar(&cfg.PoolName, "pool", "", "Pool name.")
	fs.StringVar(&cfg.Source, "source", "", "Backing PVC mount directory inside the container.")
	fs.StringVar(&cfg.Target, "target", "", "Host bind-mount target directory (under a Bidirectional hostPath).")
	fs.BoolVar(&cfg.AllowUnsharedPools, "allow-unshared-pools", false,
		"Accept pools that are not on a shared filesystem (tests and single-node clusters only).")
	fs.DurationVar(&cfg.CheckInterval, "check-interval", driver.DefaultPoolMounterCheckInterval,
		"How often to verify the host bind-mount remains present and healthy.")
	fs.StringVar(&cfg.HealthAddr, "health-addr", ":9810",
		"HTTP listen address for /healthz and /readyz probes (empty disables).")
	fs.BoolVar(&cfg.UnmountOnExit, "unmount-on-exit", false,
		"Unmount target on exit (keep false in production so upgrades never disrupt active volumes).")
	fs.StringVar(&logLevel, "log-level", "info", "Log level: debug, info, warn, error.")
	if err := fs.Parse(args); err != nil {
		return driver.PoolMounterConfig{}, "", err
	}
	if err := cfg.Validate(); err != nil {
		return driver.PoolMounterConfig{}, "", err
	}
	return cfg, logLevel, nil
}

func runPoolMounter(args []string) error {
	cfg, logLevel, err := parsePoolMounterArgs(args)
	if err != nil {
		return err
	}
	log, cleanup, err := newLogger(logLevel)
	if err != nil {
		return fmt.Errorf("invalid --log-level: %w", err)
	}
	defer cleanup()
	log = log.WithValues("mode", "pool-mounter")

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	return driver.RunPoolMounter(ctx, cfg, log)
}

func runInspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	var (
		pools        poolFlags
		leaseTTL     time.Duration
		allowLocal   bool
		jsonOut      bool
		cleanTemp    bool
		minAge       time.Duration
		restoreTrash string
	)
	fs.Var(&pools, "pool",
		"Pool as name=/path, repeatable.")
	fs.DurationVar(&leaseTTL, "lease-ttl", driver.DefaultLeaseTTL,
		"Lease TTL used to evaluate lease freshness.")
	fs.BoolVar(&allowLocal, "allow-unshared-pools", false,
		"Treat local pools as usable rather than reporting an error.")
	fs.BoolVar(&jsonOut, "json", false, "Output inspection report as JSON.")
	fs.BoolVar(&cleanTemp, "clean-temp", false,
		"Clean stale orphan temporary files from usable pools before inspecting.")
	fs.DurationVar(&minAge, "min-age", time.Hour,
		"Minimum age of orphan temporary files eligible for --clean-temp.")
	fs.StringVar(&restoreTrash, "restore-trash", "",
		"Restore a soft-deleted volume from <pool>/.trash by '<pool>/<entry>' (or '<entry>' when one pool is configured).")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(pools) == 0 {
		return errors.New(poolRequiredMsg)
	}
	if minAge < 0 {
		return fmt.Errorf("--min-age must not be negative")
	}
	poolMap, err := driver.NewPools(pools)
	if err != nil {
		return err
	}
	if restoreTrash != "" {
		poolName, entryName, hasSlash := strings.Cut(restoreTrash, "/")
		if !hasSlash {
			entryName = poolName
			poolName = ""
		}
		targetPool, pErr := poolMap.Resolve(poolName)
		if pErr != nil {
			return fmt.Errorf("resolve pool for --restore-trash %q: %w", restoreTrash, pErr)
		}
		if err := driver.CheckPool(targetPool, allowLocal); err != nil {
			return fmt.Errorf("pool %s is not usable: %w", targetPool.Name, err)
		}
		vid, rErr := driver.RestoreTrashEntry(targetPool, entryName)
		if rErr != nil {
			return fmt.Errorf("restore trash entry %q: %w", entryName, rErr)
		}
		fmt.Fprintf(os.Stderr, "restored volume %s from trash entry %s\n", vid, entryName)
		return nil
	}
	now := time.Now()
	if cleanTemp {
		for _, p := range pools {
			if driver.CheckPool(p, allowLocal) != nil {
				continue
			}
			removed, cleanErr := driver.CleanPoolTempFilesDeep(p, minAge, now, nil)
			if cleanErr != nil {
				return fmt.Errorf("clean temp files in pool %s: %w", p.Name, cleanErr)
			}
			if removed > 0 {
				fmt.Fprintf(os.Stderr, "cleaned %d temp file(s) in pool %s\n", removed, p.Name)
			}
		}
	}
	reports, err := driver.InspectPools(poolMap, leaseTTL, allowLocal, now)
	if err != nil {
		return err
	}
	if jsonOut {
		return driver.FormatInspectJSON(os.Stdout, reports)
	}
	return driver.FormatInspectTable(os.Stdout, reports)
}

func newLogger(level string) (logr.Logger, func(), error) {
	var lvl zapcore.Level
	if err := lvl.UnmarshalText([]byte(strings.ToLower(strings.TrimSpace(level)))); err != nil {
		return logr.Discard(), func() {}, err
	}
	cfg := zap.NewProductionConfig()
	cfg.Level = zap.NewAtomicLevelAt(lvl)
	zl, err := cfg.Build()
	if err != nil {
		return logr.Discard(), func() {}, err
	}
	return zapr.NewLogger(zl), func() { _ = zl.Sync() }, nil
}

func validDriverName(name string) bool {
	if name == "" || name == "." || name == ".." || len(name) > 63 {
		return false
	}
	return !strings.ContainsAny(name, "/\\\x00")
}

func validateRunConfig(cfg *runConfig, node *driver.NodeServer) (int64, error) {
	if cfg.mode != modeController && cfg.mode != modeNode {
		return 0, fmt.Errorf("--mode must be controller or node, not %q", cfg.mode)
	}
	if !validDriverName(cfg.driverName) {
		return 0, fmt.Errorf("invalid --driver-name %q", cfg.driverName)
	}
	if len(cfg.pools) == 0 {
		return 0, errors.New(poolRequiredMsg)
	}
	if len(cfg.waitPools) > 0 {
		known := make(map[string]struct{}, len(cfg.pools))
		for _, p := range cfg.pools {
			known[p.Name] = struct{}{}
		}
		for _, name := range cfg.waitPools {
			if _, ok := known[name]; !ok {
				return 0, fmt.Errorf("--wait-pool %q does not match any configured --pool", name)
			}
		}
	}
	if err := validateModeLeaseConfig(cfg, node); err != nil {
		return 0, err
	}
	if err := validateFreezeAndLimitsConfig(cfg, node); err != nil {
		return 0, err
	}
	copyBW, err := driver.ParseByteRate(cfg.copyBandwidthLimit)
	if err != nil {
		return 0, fmt.Errorf("invalid --copy-bandwidth-limit %q: %w", cfg.copyBandwidthLimit, err)
	}
	if cfg.nbdCoalesceMemoryLimit != "" {
		if _, err := driver.ParseByteRate(cfg.nbdCoalesceMemoryLimit); err != nil {
			return 0, fmt.Errorf("invalid --nbd-coalesce-memory-limit %q: %w", cfg.nbdCoalesceMemoryLimit, err)
		}
	}
	return copyBW, nil
}

func validateModeLeaseConfig(cfg *runConfig, node *driver.NodeServer) error {
	if cfg.mode == modeController {
		if node.LeaseTTL <= 0 {
			return fmt.Errorf("--lease-ttl must be positive, got %s", node.LeaseTTL)
		}
		return nil
	}
	if cfg.stateDir != "" {
		if strings.ContainsRune(cfg.stateDir, 0) || !filepath.IsAbs(cfg.stateDir) || filepath.Clean(cfg.stateDir) == "/" {
			return fmt.Errorf("--state-dir %q must be a non-root absolute path", cfg.stateDir)
		}
	}
	if node.LeaseInterval <= 0 {
		return fmt.Errorf("--lease-interval must be positive, got %s", node.LeaseInterval)
	}
	if node.LeaseTTL <= node.LeaseInterval {
		return fmt.Errorf("--lease-ttl (%s) must be greater than --lease-interval (%s)",
			node.LeaseTTL, node.LeaseInterval)
	}
	if cfg.nbdDeadConnTimeout > 0 && node.LeaseTTL <= cfg.nbdDeadConnTimeout {
		return fmt.Errorf(
			"--lease-ttl (%s) must be greater than --nbd-dead-conn-timeout (%s) to prevent split-brain",
			node.LeaseTTL, cfg.nbdDeadConnTimeout)
	}
	if cfg.nbdDeadConnTimeout == 0 && node.LeaseTTL <= time.Second {
		return fmt.Errorf(
			"--lease-ttl (%s) must be greater than 1s (minimum kernel NBD dead-connection timeout)",
			node.LeaseTTL)
	}
	return nil
}

func validateFreezeAndLimitsConfig(cfg *runConfig, node *driver.NodeServer) error {
	if cfg.freezeTimeout <= 0 || cfg.freezeTimeout > driver.MaxFreezeTimeout {
		return fmt.Errorf("--freeze-timeout must be positive and at most %s, got %s",
			driver.MaxFreezeTimeout, cfg.freezeTimeout)
	}
	if cfg.freezeWait <= 0 {
		return fmt.Errorf("--freeze-wait must be positive, got %s", cfg.freezeWait)
	}
	if node.FreezePollInterval <= 0 {
		return fmt.Errorf("--freeze-poll-interval must be positive, got %s", node.FreezePollInterval)
	}
	if cfg.poolReservePercent < 0 || cfg.poolReservePercent > 95 {
		return fmt.Errorf("--pool-reserve-percent must be between 0 and 95, got %d", cfg.poolReservePercent)
	}
	if math.IsNaN(cfg.overprovisionRatio) || math.IsInf(cfg.overprovisionRatio, 0) || cfg.overprovisionRatio < 1.0 {
		return fmt.Errorf("--overprovision-ratio must be >= 1.0, got %v", cfg.overprovisionRatio)
	}
	if cfg.maxVolumesPerNode < 0 {
		return fmt.Errorf("--max-volumes-per-node must not be negative")
	}
	if cfg.orphanCleanupInterval < 0 {
		return fmt.Errorf("--orphan-cleanup-interval must not be negative")
	}
	if cfg.orphanMinAge < 0 {
		return fmt.Errorf("--orphan-min-age must not be negative")
	}
	if cfg.maxConcurrentTrims < 0 {
		return fmt.Errorf("--max-concurrent-trims must not be negative")
	}
	if cfg.poolWaitTimeout < 0 {
		return fmt.Errorf("--pool-wait-timeout must not be negative")
	}
	if cfg.trashRetention < 0 {
		return fmt.Errorf("--trash-retention must not be negative")
	}
	if cfg.nbdDeadConnTimeout < 0 {
		return fmt.Errorf("--nbd-dead-conn-timeout must not be negative")
	}
	if cfg.nbdDeadConnTimeout > 0 && cfg.nbdDeadConnTimeout < time.Second {
		return fmt.Errorf("--nbd-dead-conn-timeout (%s) must be 0 or at least 1s", cfg.nbdDeadConnTimeout)
	}
	if cfg.nbdRequestTimeout < 0 {
		return fmt.Errorf("--nbd-request-timeout must not be negative")
	}
	if cfg.nbdRequestTimeout > 0 && cfg.nbdRequestTimeout < time.Second {
		return fmt.Errorf("--nbd-request-timeout (%s) must be 0 or at least 1s", cfg.nbdRequestTimeout)
	}
	return nil
}

func effectiveNBDRequestTimeout(d time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return time.Duration(nbddev.DefaultRequestTimeoutSeconds) * time.Second
}

func selectWaitPools(pools driver.Pools, names []string) (driver.Pools, error) {
	if len(names) == 0 {
		return pools, nil
	}
	selected := make(driver.Pools, len(names))
	for _, name := range names {
		p, ok := pools[name]
		if !ok {
			return nil, fmt.Errorf("--wait-pool %q does not match any configured --pool", name)
		}
		selected[name] = p
	}
	return selected, nil
}

func logUnusablePools(pools driver.Pools, allowLocal bool, log logr.Logger) {
	// A pool that is not mounted yet is reported, not fatal: every operation
	// on it re-checks and is refused until the mount appears, and the other
	// pools keep working.
	for _, p := range pools {
		if err := driver.CheckPool(p, allowLocal); err != nil {
			log.Error(err, "Pool is not usable; operations on it are refused until it is fixed", "pool", p.Name)
		}
	}
}

func run(ctx context.Context, cfg *runConfig, node *driver.NodeServer) error {
	log := logr.FromContextOrDiscard(ctx)
	copyBW, err := validateRunConfig(cfg, node)
	if err != nil {
		return err
	}
	configureAutoMemLimit(cfg.cgroupRoot, log)
	pools, err := driver.NewPools(cfg.pools)
	if err != nil {
		return err
	}

	bgCtx, bgCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup
	defer func() {
		bgCancel()
		bgWG.Wait()
	}()

	metrics := driver.NewMetrics()
	if cfg.metricsAddr != "" {
		bgWG.Go(func() {
			mErr := driver.ServeMetrics(bgCtx, cfg.metricsAddr, metrics.Registry())
			if mErr != nil && !errors.Is(mErr, context.Canceled) {
				log.Error(mErr, "Metrics server failed", "addr", cfg.metricsAddr)
			}
		})
	}

	identity := &driver.IdentityServer{
		Name:           cfg.driverName,
		Version:        version,
		EnableTopology: cfg.enableTopology,
	}
	switch cfg.mode {
	case modeController:
		logUnusablePools(pools, cfg.allowLocal, log)
		ctrl := &driver.ControllerServer{
			DriverName:            cfg.driverName,
			Pools:                 pools,
			LeaseTTL:              node.LeaseTTL,
			FreezeTimeout:         cfg.freezeTimeout,
			FreezeWait:            cfg.freezeWait,
			CopyBandwidthLimit:    copyBW,
			PoolReservePercent:    cfg.poolReservePercent,
			OverprovisionRatio:    cfg.overprovisionRatio,
			OrphanCleanupInterval: cfg.orphanCleanupInterval,
			OrphanMinAge:          cfg.orphanMinAge,
			OrphanEphemeralGrace:  cfg.orphanEphemeralGrace,
			TrashRetention:        cfg.trashRetention,
			ImageTemplates:        cfg.imageTemplates,
			EnableTopology:        cfg.enableTopology,
			Metrics:               metrics,
			Log:                   log.WithName("controller"),
			AllowUnsharedPools:    cfg.allowLocal,
		}
		metrics.RegisterPoolCollector(ctrl.PoolMetricSamples)
		bgWG.Go(func() {
			ctrl.StartGC(bgCtx)
		})
		return driver.ServeWithOptions(ctx, cfg.endpoint, identity, ctrl, nil,
			driver.ServeOptions{Metrics: metrics})
	case modeNode:
		return runNodeMode(ctx, cfg, pools, identity, metrics, node, log)
	}
	return fmt.Errorf("--mode must be controller or node, not %q", cfg.mode)
}

func runNodeMode(
	ctx context.Context,
	cfg *runConfig,
	pools driver.Pools,
	identity *driver.IdentityServer,
	metrics *driver.Metrics,
	node *driver.NodeServer,
	log logr.Logger,
) error {
	if cfg.nodeID == "" {
		return fmt.Errorf("--node-id (or NODE_NAME) is required in node mode")
	}
	host, err := driver.NewHost() //nolint:staticcheck // non-Linux host stub always returns an error
	if err != nil {               //nolint:staticcheck // non-Linux host stub always returns an error
		return err
	}
	node.DriverName = cfg.driverName
	node.NodeID = cfg.nodeID
	node.Pools = pools
	node.AllowUnsharedPools = cfg.allowLocal
	node.EnableTopology = cfg.enableTopology
	node.MaxVolumesPerNode = cfg.maxVolumesPerNode
	if cfg.maxEphemeralSize != "" {
		maxEph, err := driver.ParseByteRate(cfg.maxEphemeralSize)
		if err != nil || maxEph <= 0 {
			return fmt.Errorf("invalid --max-ephemeral-volume-size %q", cfg.maxEphemeralSize)
		}
		node.MaxEphemeralVolumeSize = maxEph
	}
	node.PoolReservePercent = cfg.poolReservePercent
	node.MaxConcurrentTrims = cfg.maxConcurrentTrims
	node.CgroupRoot = cfg.cgroupRoot
	node.UdevRulesDir = cfg.udevRulesDir
	node.NBDDeadConnTimeout = cfg.nbdDeadConnTimeout
	node.NBDRequestTimeout = cfg.nbdRequestTimeout
	node.NBDRequireNetlink = cfg.nbdRequireNetlink
	node.SelfFence = cfg.selfFence
	effReqTimeout := effectiveNBDRequestTimeout(cfg.nbdRequestTimeout)
	if cfg.selfFence && effReqTimeout >= node.SelfFenceThreshold() {
		log.Info("Warning: --nbd-request-timeout meets or exceeds self-fence threshold; "+
			"in-flight NBD writes stalled on a crashed socket may not requeue before self-fencing",
			"nbdRequestTimeout", effReqTimeout.String(),
			"selfFenceThreshold", node.SelfFenceThreshold().String())
	}
	if cfg.nbdCoalesceMemoryLimit != "" {
		memLim, err := driver.ParseByteRate(cfg.nbdCoalesceMemoryLimit)
		if err != nil {
			return fmt.Errorf("invalid --nbd-coalesce-memory-limit %q: %w", cfg.nbdCoalesceMemoryLimit, err)
		}
		if memLim == 0 {
			node.NBDCoalesceMemoryLimit = -1 // explicitly disable cap
		} else {
			node.NBDCoalesceMemoryLimit = memLim
		}
	}
	node.Metrics = metrics
	if err := loopdev.Available(); err != nil {
		return fmt.Errorf("node plugin prerequisites: %w", err)
	}
	identity.Ready = func() error {
		if err := loopdev.Available(); err != nil {
			return err
		}
		return node.Healthy()
	}
	node.StateDir = cfg.stateDir
	node.Host = host
	node.Log = log.WithName("node")
	// Keep node heartbeats and the lease agent alive across SIGTERM while
	// ServeWithOptions drains in-flight RPCs in GracefulStop; defer node.Close()
	// stops them cleanly once the gRPC server exits.
	if err := node.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("recover node state: %w", err)
	}
	defer node.Close()
	if ctx.Err() != nil {
		return nil
	}
	// Recover active volumes and resume NBD/lease renewal FIRST; only wait for
	// slow pool-mounter anchors on cold start when no active volumes exist, so
	// an unrelated or degraded pool can never stall restart recovery into NBD
	// dead-conn expiry or self-fencing.
	if cfg.poolWaitTimeout > 0 {
		if active := node.ActiveVolumeCount(); active > 0 {
			log.Info("Skipping pool wait timeout because active volumes were recovered on restart",
				"activeVolumes", active, "timeout", cfg.poolWaitTimeout.String())
		} else {
			waitPools, wErr := selectWaitPools(pools, cfg.waitPools)
			if wErr != nil {
				return wErr
			}
			driver.WaitForPools(ctx, waitPools, cfg.allowLocal, cfg.poolWaitTimeout, log)
			if ctx.Err() != nil {
				return nil
			}
		}
	}
	logUnusablePools(pools, cfg.allowLocal, log)
	metrics.RegisterNodeCollector(node.MetricSnapshot)
	return driver.ServeWithOptions(ctx, cfg.endpoint, identity, nil, node,
		driver.ServeOptions{Metrics: metrics})
}
