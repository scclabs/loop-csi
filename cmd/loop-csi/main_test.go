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

package main

import (
	"testing"
	"time"

	"github.com/scclabs/loop-csi/internal/driver"
)

func validTestRunConfig() (*runConfig, *driver.NodeServer) {
	cfg := &runConfig{
		driverName:             driver.DefaultDriverName,
		mode:                   modeNode,
		stateDir:               "/var/lib/kubelet/plugins/" + driver.DefaultDriverName,
		pools:                  poolFlags{{Name: "shared", Path: "/mnt/shared"}},
		freezeTimeout:          driver.DefaultFreezeTimeout,
		freezeWait:             driver.DefaultFreezeWait,
		copyBandwidthLimit:     "100Mi",
		overprovisionRatio:     1.0,
		maxConcurrentTrims:     2,
		nbdDeadConnTimeout:     60 * time.Second,
		nbdRequestTimeout:      30 * time.Second,
		nbdCoalesceMemoryLimit: "128Mi",
		selfFence:              true,
	}
	node := &driver.NodeServer{
		LeaseInterval:      driver.DefaultLeaseInterval,
		LeaseTTL:           driver.DefaultLeaseTTL,
		FreezePollInterval: driver.DefaultFreezePollInterval,
	}
	return cfg, node
}

func TestValidateRunConfig(t *testing.T) {
	cfg, node := validTestRunConfig()
	bw, err := validateRunConfig(cfg, node)
	if err != nil || bw != 100<<20 {
		t.Fatalf("validateRunConfig valid = (%d, %v), want (%d, nil)", bw, err, 100<<20)
	}

	cases := []struct {
		name   string
		mutate func(*runConfig, *driver.NodeServer)
	}{
		{"empty mode", func(c *runConfig, _ *driver.NodeServer) { c.mode = "" }},
		{"invalid mode", func(c *runConfig, _ *driver.NodeServer) { c.mode = "worker" }},
		{"relative state dir", func(c *runConfig, _ *driver.NodeServer) { c.stateDir = "relative/state" }},
		{"root state dir", func(c *runConfig, _ *driver.NodeServer) { c.stateDir = "/" }},
		{"sub-second nbd dead conn timeout", func(c *runConfig, _ *driver.NodeServer) {
			c.nbdDeadConnTimeout = 500 * time.Millisecond
		}},
		{"auto nbd dead conn timeout with lease ttl <= 1s", func(c *runConfig, n *driver.NodeServer) {
			c.nbdDeadConnTimeout = 0
			n.LeaseInterval = 200 * time.Millisecond
			n.LeaseTTL = time.Second
		}},
		{"empty driver name", func(c *runConfig, _ *driver.NodeServer) { c.driverName = "" }},
		{"dot driver name", func(c *runConfig, _ *driver.NodeServer) { c.driverName = "." }},
		{"dotdot driver name", func(c *runConfig, _ *driver.NodeServer) { c.driverName = ".." }},
		{"slash in driver name", func(c *runConfig, _ *driver.NodeServer) { c.driverName = "bad/driver" }},
		{"no pools", func(c *runConfig, _ *driver.NodeServer) { c.pools = nil }},
		{"non-positive lease interval", func(_ *runConfig, n *driver.NodeServer) { n.LeaseInterval = 0 }},
		{"lease ttl <= lease interval", func(_ *runConfig, n *driver.NodeServer) {
			n.LeaseInterval = 30 * time.Second
			n.LeaseTTL = 30 * time.Second
		}},
		{"non-positive freeze timeout", func(c *runConfig, _ *driver.NodeServer) { c.freezeTimeout = 0 }},
		{"freeze timeout > max", func(c *runConfig, _ *driver.NodeServer) {
			c.freezeTimeout = driver.MaxFreezeTimeout + time.Second
		}},
		{"non-positive freeze wait", func(c *runConfig, _ *driver.NodeServer) { c.freezeWait = -time.Second }},
		{"non-positive freeze poll", func(_ *runConfig, n *driver.NodeServer) { n.FreezePollInterval = 0 }},
		{"reserve > 95", func(c *runConfig, _ *driver.NodeServer) { c.poolReservePercent = 96 }},
		{"overprovision < 1", func(c *runConfig, _ *driver.NodeServer) { c.overprovisionRatio = 0.5 }},
		{"negative pool wait timeout", func(c *runConfig, _ *driver.NodeServer) { c.poolWaitTimeout = -time.Second }},
		{"negative trash retention", func(c *runConfig, _ *driver.NodeServer) { c.trashRetention = -time.Second }},
		{"negative nbd dead conn timeout", func(c *runConfig, _ *driver.NodeServer) { c.nbdDeadConnTimeout = -time.Second }},
		{"negative nbd request timeout", func(c *runConfig, _ *driver.NodeServer) { c.nbdRequestTimeout = -time.Second }},
		{"sub-second nbd request timeout", func(c *runConfig, _ *driver.NodeServer) {
			c.nbdRequestTimeout = 500 * time.Millisecond
		}},
		{"lease ttl <= nbd dead conn timeout", func(c *runConfig, n *driver.NodeServer) {
			c.nbdDeadConnTimeout = 60 * time.Second
			n.LeaseTTL = 60 * time.Second
		}},
		{"invalid nbd coalesce memory limit", func(c *runConfig, _ *driver.NodeServer) { c.nbdCoalesceMemoryLimit = "-1Mi" }},
		{"unknown wait pool", func(c *runConfig, _ *driver.NodeServer) { c.waitPools = stringSliceFlag{"nonexistent"} }},
	}
	for _, tc := range cases {
		c, n := validTestRunConfig()
		tc.mutate(c, n)
		if _, err := validateRunConfig(c, n); err == nil {
			t.Errorf("%s: validateRunConfig unexpectedly succeeded", tc.name)
		}
	}

	// Valid --wait-pool referencing a configured pool succeeds.
	c, n := validTestRunConfig()
	c.waitPools = stringSliceFlag{"shared"}
	if _, err := validateRunConfig(c, n); err != nil {
		t.Fatalf("valid --wait-pool unexpectedly failed: %v", err)
	}

	// selectWaitPools defaults to all pools when empty, or returns only the named subset.
	const pvcPool = "pvcpool"
	pools, err := driver.NewPools([]driver.Pool{
		{Name: "gpfs", Path: "/mnt/gpfs"},
		{Name: pvcPool, Path: "/var/lib/loop-csi/pools/pvcpool"},
		{Name: "local", Path: "/var/lib/local"},
	})
	if err != nil {
		t.Fatalf("NewPools: %v", err)
	}
	allSelected, err := selectWaitPools(pools, nil)
	if err != nil || len(allSelected) != 3 {
		t.Fatalf("selectWaitPools(nil) = (%d, %v), want (3, nil)", len(allSelected), err)
	}
	pvcOnly, err := selectWaitPools(pools, []string{pvcPool})
	if err != nil || len(pvcOnly) != 1 || pvcOnly[pvcPool].Name != pvcPool {
		t.Fatalf("selectWaitPools([%s]) = (%+v, %v), want only %s", pvcPool, pvcOnly, err, pvcPool)
	}
	if _, err := selectWaitPools(pools, []string{"missing"}); err == nil {
		t.Fatal("selectWaitPools([missing]) unexpectedly succeeded")
	}

	// Controller mode allows leaseTTL <= default leaseInterval (10s) because
	// controller does not renew leases itself.
	c, n = validTestRunConfig()
	c.mode = modeController
	n.LeaseInterval = driver.DefaultLeaseInterval
	n.LeaseTTL = 8 * time.Second
	if _, err := validateRunConfig(c, n); err != nil {
		t.Fatalf("controller mode with leaseTTL=8s unexpectedly failed: %v", err)
	}

	// Auto dead-conn timeout (0) stays valid with shorter legacy leaseTTL (e.g. 45s or 2s)
	// because NodeServer automatically caps it to min(60s, 2/3 * leaseTTL).
	c, n = validTestRunConfig()
	c.mode = modeNode
	c.nbdDeadConnTimeout = 0
	n.LeaseInterval = 10 * time.Second
	n.LeaseTTL = 45 * time.Second
	if _, err := validateRunConfig(c, n); err != nil {
		t.Fatalf("node mode with auto dead-conn timeout and leaseTTL=45s unexpectedly failed: %v", err)
	}
	if got := effectiveNBDRequestTimeout(0); got != 30*time.Second {
		t.Fatalf("effectiveNBDRequestTimeout(0) = %s, want 30s", got)
	}
	if got := effectiveNBDRequestTimeout(45 * time.Second); got != 45*time.Second {
		t.Fatalf("effectiveNBDRequestTimeout(45s) = %s, want 45s", got)
	}
}

func TestParsePoolMounterArgs(t *testing.T) {
	const (
		flagPool   = "--pool=gpfs"
		flagSource = "--source=/mnt/pvc"
		flagTarget = "--target=/var/lib/loop-csi/pools/gpfs"
	)
	cfg, logLevel, err := parsePoolMounterArgs([]string{
		flagPool,
		flagSource,
		flagTarget,
		"--check-interval=15s",
		"--health-addr=:9810",
		"--log-level=debug",
	})
	if err != nil {
		t.Fatalf("parsePoolMounterArgs valid failed: %v", err)
	}
	if cfg.PoolName != "gpfs" || cfg.Source != "/mnt/pvc" || cfg.Target != "/var/lib/loop-csi/pools/gpfs" ||
		cfg.CheckInterval != 15*time.Second || cfg.HealthAddr != ":9810" || cfg.UnmountOnExit || logLevel != "debug" {
		t.Fatalf("unexpected parsed config: %+v logLevel=%q", cfg, logLevel)
	}

	bad := [][]string{
		{flagSource, flagTarget},
		{flagPool, "--source=rel/path", flagTarget},
		{flagPool, flagSource, "--target=/mnt/pvc"},
		{flagPool, flagSource, flagTarget, "--check-interval=-1s"},
	}
	for _, args := range bad {
		if _, _, err := parsePoolMounterArgs(args); err == nil {
			t.Errorf("parsePoolMounterArgs(%v) unexpectedly succeeded", args)
		}
	}
}
