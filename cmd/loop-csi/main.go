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
// sparse ext4 images (disk.img) on a shared filesystem (GPFS, VAST NFS,
// CephFS). One binary serves both roles:
//
//	--mode=controller  next to csi-provisioner, csi-resizer, csi-snapshotter
//	--mode=node        in a privileged DaemonSet next to node-driver-registrar
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/go-logr/logr"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/scclabs/loop-csi/internal/driver"
	"github.com/scclabs/loop-csi/pkg/loopdev"
)

// version is set with -ldflags "-X main.version=...".
var version = "dev"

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

func main() {
	var (
		driverName string
		endpoint   string
		mode       string
		nodeID     string
		stateDir   string
		logLevel   string
		allowLocal bool
		pools      poolFlags
		node       driver.NodeServer
	)
	flag.StringVar(&driverName, "driver-name", driver.DefaultDriverName, "CSI driver name.")
	flag.StringVar(&endpoint, "endpoint", "unix:///csi/csi.sock", "CSI endpoint.")
	flag.StringVar(&mode, "mode", "", "controller or node.")
	flag.StringVar(&nodeID, "node-id", os.Getenv("NODE_NAME"), "Node name (node mode).")
	flag.StringVar(&stateDir, "state-dir", "",
		"Node-local state and private mounts; defaults to /var/lib/kubelet/plugins/<driver-name> "+
			"and must be under the kubelet root with Bidirectional propagation (node mode).")
	flag.Var(&pools, "pool",
		"Shared-filesystem pool as name=/path, repeatable. The path must match across nodes and controller.")
	flag.DurationVar(&node.LeaseInterval, "lease-interval", driver.DefaultLeaseInterval,
		"How often a node renews the lease of a read-write volume.")
	flag.DurationVar(&node.LeaseTTL, "lease-ttl", driver.DefaultLeaseTTL,
		"How long a lease without renewal blocks other nodes.")
	flag.StringVar(&logLevel, "log-level", "info", "Log level: debug, info, warn, error.")
	flag.BoolVar(&allowLocal, "allow-unshared-pools", false,
		"Accept pools that are not on a shared filesystem (nfs, gpfs, ceph, lustre). "+
			"Only for tests and single-node clusters: without the check, a missing mount "+
			"puts volumes on a node's local disk.")
	flag.Parse()

	if stateDir == "" {
		stateDir = "/var/lib/kubelet/plugins/" + driverName
	}

	log, cleanup, err := newLogger(logLevel)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --log-level: %v\n", err)
		os.Exit(1)
	}
	defer cleanup()
	log = log.WithValues("mode", mode, "driver", driverName)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	err = run(logr.NewContext(ctx, log), driverName, mode, endpoint, nodeID, stateDir, pools, allowLocal, &node)
	if err != nil {
		log.Error(err, "Exiting")
		os.Exit(1)
	}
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

func run(
	ctx context.Context,
	driverName, mode, endpoint, nodeID, stateDir string,
	list poolFlags,
	allowLocal bool,
	node *driver.NodeServer,
) error {
	log := logr.FromContextOrDiscard(ctx)
	if len(list) == 0 {
		return fmt.Errorf("at least one --pool is required")
	}
	pools, err := driver.NewPools(list)
	if err != nil {
		return err
	}
	// A pool that is not mounted yet is reported, not fatal: every operation
	// on it re-checks and is refused until the mount appears, and the other
	// pools keep working.
	for _, p := range pools {
		if err := driver.CheckPool(p, allowLocal); err != nil {
			log.Error(err, "Pool is not usable; operations on it are refused until it is fixed", "pool", p.Name)
		}
	}
	identity := &driver.IdentityServer{Name: driverName, Version: version}
	switch mode {
	case "controller":
		ctrl := &driver.ControllerServer{
			Pools:              pools,
			LeaseTTL:           node.LeaseTTL,
			Log:                log.WithName("controller"),
			AllowUnsharedPools: allowLocal,
		}
		return driver.Serve(ctx, endpoint, identity, ctrl, nil)
	case "node":
		if nodeID == "" {
			return fmt.Errorf("--node-id (or NODE_NAME) is required in node mode")
		}
		host, err := driver.NewHost() //nolint:staticcheck // non-Linux host stub always returns an error
		if err != nil {               //nolint:staticcheck // non-Linux host stub always returns an error
			return err
		}
		node.NodeID = nodeID
		node.Pools = pools
		node.AllowUnsharedPools = allowLocal
		identity.Ready = loopdev.Available
		node.StateDir = stateDir
		node.Host = host
		node.Log = log.WithName("node")
		if err := node.Start(ctx); err != nil {
			return fmt.Errorf("recover node state: %w", err)
		}
		defer node.Close()
		return driver.Serve(ctx, endpoint, identity, nil, node)
	}
	return fmt.Errorf("--mode must be controller or node, not %q", mode)
}
