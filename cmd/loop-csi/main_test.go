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
		driverName:         driver.DefaultDriverName,
		pools:              poolFlags{{Name: "shared", Path: "/mnt/shared"}},
		freezeTimeout:      driver.DefaultFreezeTimeout,
		freezeWait:         driver.DefaultFreezeWait,
		copyBandwidthLimit: "100Mi",
		overprovisionRatio: 1.0,
		maxConcurrentTrims: 2,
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
	}
	for _, tc := range cases {
		c, n := validTestRunConfig()
		tc.mutate(c, n)
		if _, err := validateRunConfig(c, n); err == nil {
			t.Errorf("%s: validateRunConfig unexpectedly succeeded", tc.name)
		}
	}

	// Controller mode allows leaseTTL <= default leaseInterval (10s) because
	// controller does not renew leases itself.
	c, n := validTestRunConfig()
	c.mode = "controller"
	n.LeaseInterval = driver.DefaultLeaseInterval
	n.LeaseTTL = 8 * time.Second
	if _, err := validateRunConfig(c, n); err != nil {
		t.Fatalf("controller mode with leaseTTL=8s unexpectedly failed: %v", err)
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
