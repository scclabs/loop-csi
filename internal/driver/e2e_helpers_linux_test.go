//go:build linux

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

package driver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	e2ePoolA        = "pool-a"
	e2ePoolB        = "pool-b"
	e2eCustomDriver = "e2e.loop.csi.scclabs.dev"
	e2eVersion      = "e2e-test"
	e2eSize1Gi      = "1Gi"
	e2eSize4Gi      = "4Gi"
)

var (
	e2eBinaryOnce sync.Once
	e2eBinaryPath string
	e2eBinaryErr  error
)

// buildLoopCSIBinary compiles cmd/loop-csi once per test process so subprocess
// E2E tests exercise the real CLI, flag validation, gRPC server, signal/crash
// handling, metrics server, and inspect subcommand.
func buildLoopCSIBinary(t *testing.T) string {
	t.Helper()
	e2eBinaryOnce.Do(func() {
		dir, err := os.MkdirTemp("", "loop-csi-e2e-bin-*")
		if err != nil {
			e2eBinaryErr = err
			return
		}
		bin := filepath.Join(dir, "loop-csi")
		cmd := exec.Command("go", "build", "-buildvcs=false", "-trimpath", "-o", bin, "../../cmd/loop-csi")
		if out, err := cmd.CombinedOutput(); err != nil {
			e2eBinaryErr = fmt.Errorf("go build cmd/loop-csi: %w\n%s", err, strings.TrimSpace(string(out)))
			return
		}
		e2eBinaryPath = bin
	})
	if e2eBinaryErr != nil {
		t.Fatalf("build loop-csi binary: %v", e2eBinaryErr)
	}
	return e2eBinaryPath
}

func requireE2EPoolRoot(t *testing.T) string {
	t.Helper()
	poolRoot := os.Getenv("LOOP_CSI_E2E_POOL")
	if poolRoot == "" {
		t.Skip("LOOP_CSI_E2E_POOL is not set")
	}
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	return poolRoot
}

func newE2EPoolDir(t *testing.T, suffix string) string {
	t.Helper()
	root := requireE2EPoolRoot(t)
	safeName := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	dir := filepath.Join(root, fmt.Sprintf("%s_%s_%d", safeName, suffix, time.Now().UnixNano()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// dialUnixCSI opens a real gRPC client connection to a unix:// CSI socket.
func dialUnixCSI(t *testing.T, sockPath string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", strings.TrimPrefix(addr, "unix://"))
		}),
	)
	if err != nil {
		t.Fatalf("dial %s: %v", sockPath, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func waitForCSIReady(t *testing.T, idClient csi.IdentityClient, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		resp, err := idClient.Probe(ctx, &csi.ProbeRequest{})
		cancel()
		if err == nil && resp.GetReady().GetValue() {
			return
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("CSI endpoint did not become ready within %s (last err: %v)", timeout, lastErr)
}

func waitForHTTP200(t *testing.T, url string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	client := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			body, rErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rErr == nil && resp.StatusCode == http.StatusOK {
				return string(body)
			}
			lastErr = fmt.Errorf("status=%d err=%v", resp.StatusCode, rErr)
		} else {
			lastErr = err
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("HTTP %s did not return 200 within %s (last err: %v)", url, timeout, lastErr)
	return ""
}

func pickFreeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// e2eGRPCCluster runs real Identity/Controller/Node gRPC services over Unix
// domain sockets (ServeWithOptions + ServeMetrics) backed by real LinuxHost
// loop devices, mounts, OFD locks, and filesystems.
type e2eGRPCCluster struct {
	t          *testing.T
	ctx        context.Context
	cancel     context.CancelFunc
	pools      Pools
	pool       Pool
	ctrlSrv    *ControllerServer
	nodeASrv   *NodeServer
	nodeBSrv   *NodeServer
	ctrlID     csi.IdentityClient
	ctrl       csi.ControllerClient
	nodeAID    csi.IdentityClient
	nodeA      csi.NodeClient
	nodeBID    csi.IdentityClient
	nodeB      csi.NodeClient
	ctrlMetric string
	nodeMetric string
	stateDirs  []string
	targetRoot string
	wg         sync.WaitGroup
}

type e2eGRPCConfig struct {
	driverName            string
	extraPools            []string
	enableTopology        bool
	allowUnshared         bool
	leaseInterval         time.Duration
	leaseTTL              time.Duration
	freezeTimeout         time.Duration
	freezeWait            time.Duration
	freezePollInterval    time.Duration
	copyBandwidthLimit    int64
	maxVolumesPerNode     int64
	maxEphemeralSize      int64
	poolReservePercent    int
	overprovisionRatio    float64
	imageTemplates        bool
	trashRetention        time.Duration
	selfFence             bool
	orphanEphemeralGrace  time.Duration
	orphanMinAge          time.Duration
	orphanCleanupInterval time.Duration
}

func startE2EGRPCCluster(t *testing.T, cfg e2eGRPCConfig) *e2eGRPCCluster {
	t.Helper()
	driverName := cfg.driverName
	if driverName == "" {
		driverName = e2eCustomDriver
	}
	leaseInterval := cfg.leaseInterval
	if leaseInterval <= 0 {
		leaseInterval = 300 * time.Millisecond
	}
	leaseTTL := cfg.leaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	freezePoll := cfg.freezePollInterval
	if freezePoll <= 0 {
		freezePoll = 25 * time.Millisecond
	}
	freezeTimeout := cfg.freezeTimeout
	if freezeTimeout <= 0 {
		freezeTimeout = DefaultFreezeTimeout
	}
	freezeWait := cfg.freezeWait
	if freezeWait <= 0 {
		freezeWait = DefaultFreezeWait
	}
	overprov := cfg.overprovisionRatio
	if overprov <= 0 {
		overprov = 1.0
	}

	poolList := make([]Pool, 0, 1+len(cfg.extraPools))
	poolList = append(poolList, Pool{Name: testPoolE2E, Path: newE2EPoolDir(t, testPoolE2E)})
	for _, name := range cfg.extraPools {
		poolList = append(poolList, Pool{Name: name, Path: newE2EPoolDir(t, name)})
	}
	pools, err := NewPools(poolList)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	log := testr.New(t)
	ctrlMetrics := NewMetrics()
	nodeAMetrics := NewMetrics()
	nodeBMetrics := NewMetrics()

	ctrlSrv := &ControllerServer{
		DriverName:            driverName,
		Pools:                 pools,
		LeaseTTL:              leaseTTL,
		FreezeTimeout:         freezeTimeout,
		FreezeWait:            freezeWait,
		CopyBandwidthLimit:    cfg.copyBandwidthLimit,
		PoolReservePercent:    cfg.poolReservePercent,
		OverprovisionRatio:    overprov,
		OrphanCleanupInterval: cfg.orphanCleanupInterval,
		OrphanMinAge:          cfg.orphanMinAge,
		OrphanEphemeralGrace:  cfg.orphanEphemeralGrace,
		TrashRetention:        cfg.trashRetention,
		ImageTemplates:        cfg.imageTemplates,
		EnableTopology:        cfg.enableTopology,
		Metrics:               ctrlMetrics,
		Log:                   log.WithName("controller"),
		AllowUnsharedPools:    cfg.allowUnshared,
	}
	ctrlMetrics.RegisterPoolCollector(ctrlSrv.PoolMetricSamples)

	stateA := filepath.Join(t.TempDir(), "state-a")
	stateB := filepath.Join(t.TempDir(), "state-b")
	newNode := func(id, stateDir string, m *Metrics) *NodeServer {
		ns := &NodeServer{
			DriverName:             driverName,
			NodeID:                 id,
			Pools:                  pools,
			StateDir:               stateDir,
			Host:                   LinuxHost{},
			LeaseInterval:          leaseInterval,
			LeaseTTL:               leaseTTL,
			FreezePollInterval:     freezePoll,
			EnableTopology:         cfg.enableTopology,
			MaxVolumesPerNode:      cfg.maxVolumesPerNode,
			MaxEphemeralVolumeSize: cfg.maxEphemeralSize,
			PoolReservePercent:     cfg.poolReservePercent,
			SelfFence:              cfg.selfFence,
			Metrics:                m,
			Log:                    log.WithName(id),
			AllowUnsharedPools:     cfg.allowUnshared,
		}
		if err := ns.Start(ctx); err != nil {
			t.Fatalf("start node %s: %v", id, err)
		}
		m.RegisterNodeCollector(ns.MetricSnapshot)
		return ns
	}
	nodeASrv := newNode(testNodeA, stateA, nodeAMetrics)
	nodeBSrv := newNode(e2eNodeB, stateB, nodeBMetrics)

	sockDir := t.TempDir()
	ctrlSock := filepath.Join(sockDir, "controller.sock")
	nodeASock := filepath.Join(sockDir, "node-a.sock")
	nodeBSock := filepath.Join(sockDir, "node-b.sock")

	ctrlMetricAddr := pickFreeTCPAddr(t)
	nodeMetricAddr := pickFreeTCPAddr(t)

	c := &e2eGRPCCluster{
		t:          t,
		ctx:        ctx,
		cancel:     cancel,
		pools:      pools,
		pool:       pools[testPoolE2E],
		ctrlSrv:    ctrlSrv,
		nodeASrv:   nodeASrv,
		nodeBSrv:   nodeBSrv,
		ctrlMetric: "http://" + ctrlMetricAddr,
		nodeMetric: "http://" + nodeMetricAddr,
		stateDirs:  []string{stateA, stateB},
		targetRoot: t.TempDir(),
	}

	c.wg.Add(5)
	go func() {
		defer c.wg.Done()
		_ = ServeWithOptions(logr.NewContext(ctx, log.WithName("ctrl-grpc")), "unix://"+ctrlSock,
			&IdentityServer{Name: driverName, Version: e2eVersion, EnableTopology: cfg.enableTopology},
			ctrlSrv, nil, ServeOptions{Metrics: ctrlMetrics})
	}()
	go func() {
		defer c.wg.Done()
		_ = ServeWithOptions(logr.NewContext(ctx, log.WithName("nodeA-grpc")), "unix://"+nodeASock,
			&IdentityServer{Name: driverName, Version: e2eVersion, Ready: nodeASrv.Healthy, EnableTopology: cfg.enableTopology},
			nil, nodeASrv, ServeOptions{Metrics: nodeAMetrics})
	}()
	go func() {
		defer c.wg.Done()
		_ = ServeWithOptions(logr.NewContext(ctx, log.WithName("nodeB-grpc")), "unix://"+nodeBSock,
			&IdentityServer{Name: driverName, Version: e2eVersion, Ready: nodeBSrv.Healthy, EnableTopology: cfg.enableTopology},
			nil, nodeBSrv, ServeOptions{Metrics: nodeBMetrics})
	}()
	go func() {
		defer c.wg.Done()
		_ = ServeMetrics(logr.NewContext(ctx, log.WithName("ctrl-metrics")), ctrlMetricAddr, ctrlMetrics.Registry())
	}()
	go func() {
		defer c.wg.Done()
		_ = ServeMetrics(logr.NewContext(ctx, log.WithName("nodeA-metrics")), nodeMetricAddr, nodeAMetrics.Registry())
	}()

	t.Cleanup(func() {
		cancel()
		nodeASrv.Close()
		nodeBSrv.Close()
		c.wg.Wait()
	})

	ctrlConn := dialUnixCSI(t, ctrlSock)
	nodeAConn := dialUnixCSI(t, nodeASock)
	nodeBConn := dialUnixCSI(t, nodeBSock)

	c.ctrlID = csi.NewIdentityClient(ctrlConn)
	c.ctrl = csi.NewControllerClient(ctrlConn)
	c.nodeAID = csi.NewIdentityClient(nodeAConn)
	c.nodeA = csi.NewNodeClient(nodeAConn)
	c.nodeBID = csi.NewIdentityClient(nodeBConn)
	c.nodeB = csi.NewNodeClient(nodeBConn)

	waitForCSIReady(t, c.ctrlID, 10*time.Second)
	waitForCSIReady(t, c.nodeAID, 10*time.Second)
	waitForCSIReady(t, c.nodeBID, 10*time.Second)
	waitForHTTP200(t, c.ctrlMetric+"/healthz", 10*time.Second)
	waitForHTTP200(t, c.nodeMetric+"/healthz", 10*time.Second)
	return c
}

func (c *e2eGRPCCluster) target(name string) string {
	return filepath.Join(c.targetRoot, name)
}

// assertZeroLeaks enforces strict post-test resource hygiene:
//   - zero loop devices backed by any file under poolDirs
//   - zero active kernel mountpoints under stateDirs or targetDirs
//   - zero open dm-crypt mappings matching mapperPrefix
//   - zero state JSON files left in stateDirs/state
//   - zero orphan staging temp files, freeze files, ephemeral dirs, or leftover volumes/snapshots
func assertZeroLeaks(t *testing.T, poolDirs, stateDirs, targetDirs []string, mapperPrefix string) {
	t.Helper()
	assertNoLeakedLoops(t, poolDirs)
	assertNoLeakedMounts(t, stateDirs, targetDirs)
	assertNoLeakedMappersAndState(t, stateDirs, mapperPrefix)
	for _, pd := range poolDirs {
		assertNoLeakedPoolArtifacts(t, pd)
	}
}

func assertNoLeakedLoops(t *testing.T, poolDirs []string) {
	t.Helper()
	entries, _ := os.ReadDir("/sys/block")
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "loop") {
			continue
		}
		bfBytes, err := os.ReadFile(filepath.Join("/sys/block", e.Name(), "loop", "backing_file"))
		if err != nil {
			continue
		}
		bf := strings.TrimSpace(string(bfBytes))
		for _, pd := range poolDirs {
			if strings.HasPrefix(bf, pd+string(os.PathSeparator)) || bf == pd {
				t.Errorf("leaked loop device /dev/%s still attached to %s", e.Name(), bf)
			}
		}
	}
}

func assertNoLeakedMounts(t *testing.T, stateDirs, targetDirs []string) {
	t.Helper()
	b, err := os.ReadFile("/proc/mounts")
	if err != nil {
		return
	}
	var watchPrefixes []string
	for _, d := range append(append([]string{}, stateDirs...), targetDirs...) {
		if d == "" {
			continue
		}
		clean := filepath.Clean(d)
		watchPrefixes = append(watchPrefixes, clean)
		if res, rErr := filepath.EvalSymlinks(clean); rErr == nil && res != clean {
			watchPrefixes = append(watchPrefixes, res)
		}
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		mp := fields[1]
		for _, pfx := range watchPrefixes {
			if mp == pfx || strings.HasPrefix(mp, pfx+string(os.PathSeparator)) {
				t.Errorf("leaked mountpoint still active: %s (%s)", mp, line)
			}
		}
	}
}

func assertNoLeakedMappersAndState(t *testing.T, stateDirs []string, mapperPrefix string) {
	t.Helper()
	if mapperPrefix != "" {
		if mEntries, err := os.ReadDir("/dev/mapper"); err == nil {
			for _, e := range mEntries {
				if strings.HasPrefix(e.Name(), mapperPrefix) {
					t.Errorf("leaked dm-crypt mapper device: /dev/mapper/%s", e.Name())
				}
			}
		}
	}
	for _, sd := range stateDirs {
		stDir := filepath.Join(sd, "state")
		if stEntries, err := os.ReadDir(stDir); err == nil {
			for _, e := range stEntries {
				if strings.HasSuffix(e.Name(), ".json") {
					t.Errorf("leaked node state file: %s", filepath.Join(stDir, e.Name()))
				}
			}
		}
	}
}

func assertNoLeakedPoolArtifacts(t *testing.T, pd string) {
	t.Helper()
	if _, err := os.Lstat(pd); errors.Is(err, os.ErrNotExist) {
		return
	}
	if stagingEntries, err := os.ReadDir(filepath.Join(pd, StagingDir)); err == nil {
		for _, e := range stagingEntries {
			t.Errorf("leaked staging temp file: %s", filepath.Join(pd, StagingDir, e.Name()))
		}
	}
	if ephs, err := enumerateLayout(pd, ShardEphemeralDir); err == nil && len(ephs) > 0 {
		t.Errorf("leaked ephemeral directories in %s: %v", pd, ephs)
	}
	if vols, err := enumerateLayout(pd, VolumesDir); err == nil && len(vols) > 0 {
		t.Errorf("leaked volume directories in %s: %v", pd, vols)
	}
	if snaps, err := enumerateLayout(pd, ShardSnapshotsDir); err == nil && len(snaps) > 0 {
		t.Errorf("leaked snapshot directories in %s: %v", pd, snaps)
	}
	if trashEntries, err := os.ReadDir(trashDir(pd)); err == nil && len(trashEntries) > 0 {
		names := make([]string, 0, len(trashEntries))
		for _, te := range trashEntries {
			names = append(names, te.Name())
		}
		t.Errorf("leaked trash entries in %s: %v", trashDir(pd), names)
	}
	nodesDir := filepath.Join(pd, NodesDir)
	nodeEntries, err := os.ReadDir(nodesDir)
	if err != nil {
		return
	}
	for _, ne := range nodeEntries {
		inboxDir := nodeInboxDir(pd, ne.Name())
		inboxEntries, iErr := os.ReadDir(inboxDir)
		if iErr != nil {
			continue
		}
		for _, ie := range inboxEntries {
			if strings.HasSuffix(ie.Name(), ".freeze.req") || strings.HasSuffix(ie.Name(), ".freeze.ack") {
				t.Errorf("leaked freeze inbox artifact: %s", filepath.Join(inboxDir, ie.Name()))
			}
		}
	}
}

// e2eSubprocess manages a real compiled loop-csi binary process (controller or node)
// so tests can SIGKILL it and restart it to verify real crash-recovery semantics.
type e2eSubprocess struct {
	t        *testing.T
	bin      string
	args     []string
	sockPath string
	cmd      *exec.Cmd
	logPath  string
}

func startE2ESubprocess(t *testing.T, bin, name, sockPath string, args ...string) *e2eSubprocess {
	t.Helper()
	p := &e2eSubprocess{
		t:        t,
		bin:      bin,
		args:     args,
		sockPath: sockPath,
		logPath:  filepath.Join(t.TempDir(), name+".log"),
	}
	p.start()
	t.Cleanup(func() { p.stopGraceful() })
	return p
}

func (p *e2eSubprocess) start() {
	p.t.Helper()
	logFile, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		p.t.Fatalf("open subprocess log %s: %v", p.logPath, err)
	}
	cmd := exec.Command(p.bin, p.args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		p.t.Fatalf("start %s %v: %v", p.bin, p.args, err)
	}
	_ = logFile.Close()
	p.cmd = cmd
}

func (p *e2eSubprocess) readLog() string {
	b, _ := os.ReadFile(p.logPath)
	return string(b)
}

// killHard simulates an abrupt node/process crash (SIGKILL) with zero graceful teardown.
func (p *e2eSubprocess) killHard() {
	p.t.Helper()
	if p.cmd == nil || p.cmd.Process == nil {
		return
	}
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
		p.t.Fatalf("SIGKILL subprocess: %v", err)
	}
	_ = p.cmd.Wait()
	p.cmd = nil
}

func (p *e2eSubprocess) stopGraceful() {
	if p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = p.cmd.Process.Signal(syscall.SIGKILL)
		<-done
	}
	p.cmd = nil
}
