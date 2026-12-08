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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	metricsTestResultOK = "ok"
	metricsTestProbe    = "/csi.v1.Identity/Probe"
	metricsTestPath     = "/metrics"
	metricsTestHealthz  = "/healthz"
)

func scrapeMetricsOK(t *testing.T, handler http.Handler, reqPath string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, reqPath, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	res := rec.Result()
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read %s body: %v", reqPath, err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200 (body=%q)", reqPath, res.StatusCode, string(body))
	}
	return string(body)
}

func assertBodyContainsAll(t *testing.T, body string, want []string) {
	t.Helper()
	for _, needle := range want {
		if !strings.Contains(body, needle) {
			t.Errorf("metrics output missing %q\nbody:\n%s", needle, body)
		}
	}
}

func TestMetricsNilSafety(t *testing.T) {
	t.Parallel()
	var m *Metrics
	if m.Registry() != nil {
		t.Fatalf("nil Metrics.Registry() = %v, want nil", m.Registry())
	}
	m.ObserveRPC(metricsTestProbe, codes.OK.String(), 5*time.Millisecond)
	m.IncLeaseRenewalFailure()
	m.IncLockConflict("node")
	m.IncFsckRun(metricsTestResultOK)
	m.ObserveTrim("unmount", metricsTestResultOK, 1024, time.Second)
	m.ObserveSnapshot("reflink", true, metricsTestResultOK, time.Second)
	m.ObserveFreeze(metricsTestResultOK, time.Millisecond)
	m.AddOrphansCleaned(3)
	m.RegisterPoolCollector(func() []PoolMetricSample { return nil })
	m.RegisterNodeCollector(func() NodeMetricSnapshot { return NodeMetricSnapshot{} })

	realMetrics := NewMetrics()
	realMetrics.AddOrphansCleaned(0)
	realMetrics.AddOrphansCleaned(-5)
	realMetrics.RegisterPoolCollector(nil)
	realMetrics.RegisterNodeCollector(nil)
	realMetrics.ObserveRPC(metricsTestProbe, codes.OK.String(), -time.Second)

	if health := scrapeMetricsOK(t, newMetricsHandler(nil), metricsTestHealthz); health != "ok\n" {
		t.Fatalf("GET %s = %q, want %q", metricsTestHealthz, health, "ok\n")
	}
	if body := scrapeMetricsOK(t, newMetricsHandler(nil), metricsTestPath); body != "" {
		t.Fatalf("GET %s with nil registry = %q, want empty", metricsTestPath, body)
	}
}

func TestMetricsObservationAndScrape(t *testing.T) {
	t.Parallel()
	m := NewMetrics()
	m.ObserveRPC("/csi.v1.Controller/CreateVolume", codes.OK.String(), 25*time.Millisecond)
	m.ObserveRPC("/csi.v1.Controller/CreateVolume", codes.FailedPrecondition.String(), 5*time.Millisecond)
	m.IncLeaseRenewalFailure()
	m.IncLockConflict("controller")
	m.IncFsckRun("repaired")
	m.ObserveTrim("periodic", metricsTestResultOK, 4096, 150*time.Millisecond)
	m.ObserveSnapshot("copy", true, metricsTestResultOK, 2*time.Second)
	m.ObserveFreeze("thawed", 30*time.Millisecond)
	m.AddOrphansCleaned(4)

	handler := newMetricsHandler(m.Registry())
	if health := scrapeMetricsOK(t, handler, metricsTestHealthz); health != "ok\n" {
		t.Fatalf("GET %s = %q, want %q", metricsTestHealthz, health, "ok\n")
	}

	body := scrapeMetricsOK(t, handler, metricsTestPath)
	assertBodyContainsAll(t, body, []string{
		`loop_csi_rpc_requests_total{code="OK",method="/csi.v1.Controller/CreateVolume"} 1`,
		`loop_csi_rpc_requests_total{code="FailedPrecondition",method="/csi.v1.Controller/CreateVolume"} 1`,
		`loop_csi_rpc_duration_seconds_count{code="OK",method="/csi.v1.Controller/CreateVolume"} 1`,
		`loop_csi_lease_renewal_failures_total 1`,
		`loop_csi_lock_conflicts_total{role="controller"} 1`,
		`loop_csi_fsck_runs_total{result="repaired"} 1`,
		`loop_csi_trim_runs_total{result="ok",trigger="periodic"} 1`,
		`loop_csi_trim_reclaimed_bytes_total 4096`,
		`loop_csi_trim_duration_seconds_count 1`,
		`loop_csi_snapshot_operations_total{live="true",method="copy",result="ok"} 1`,
		`loop_csi_snapshot_duration_seconds_count{method="copy"} 1`,
		`loop_csi_freeze_operations_total{result="thawed"} 1`,
		`loop_csi_freeze_duration_seconds_count 1`,
		`loop_csi_orphan_files_cleaned_total 4`,
	})
}

func TestPoolAndNodeCollectors(t *testing.T) {
	t.Parallel()
	m := NewMetrics()
	m.RegisterPoolCollector(func() []PoolMetricSample {
		return []PoolMetricSample{
			{Pool: "pool-a", TotalBytes: 1000, AvailableBytes: 400, Usable: true},
			{Pool: "pool-b", TotalBytes: 0, AvailableBytes: 0, Usable: false},
		}
	})
	m.RegisterNodeCollector(func() NodeMetricSnapshot {
		return NodeMetricSnapshot{
			PublishedByMode:    map[string]int{"rw": 2, "ro": 1},
			AbnormalByReason:   map[string]int{"stale_lease": 1},
			MaxLeaseAgeSeconds: 12.5,
		}
	})

	body := scrapeMetricsOK(t, newMetricsHandler(m.Registry()), metricsTestPath)
	assertBodyContainsAll(t, body, []string{
		`loop_csi_pool_bytes_total{pool="pool-a"} 1000`,
		`loop_csi_pool_bytes_available{pool="pool-a"} 400`,
		`loop_csi_pool_usable{pool="pool-a"} 1`,
		`loop_csi_pool_bytes_total{pool="pool-b"} 0`,
		`loop_csi_pool_bytes_available{pool="pool-b"} 0`,
		`loop_csi_pool_usable{pool="pool-b"} 0`,
		`loop_csi_node_published_volumes{mode="ro"} 1`,
		`loop_csi_node_published_volumes{mode="rw"} 2`,
		`loop_csi_node_abnormal_volumes{reason="stale_lease"} 1`,
		`loop_csi_node_lease_max_age_seconds 12.5`,
	})
}

func TestServeMetricsLifecycle(t *testing.T) {
	t.Parallel()
	m := NewMetrics()
	m.IncLeaseRenewalFailure()

	if err := ServeMetrics(context.Background(), "127.0.0.1:-1", m.Registry()); err == nil {
		t.Fatal("ServeMetrics with invalid address unexpectedly succeeded")
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- ServeMetrics(ctx, "127.0.0.1:0", m.Registry())
	}()

	time.Sleep(25 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("ServeMetrics shutdown returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeMetrics did not shut down within timeout")
	}
}

func TestIdentityServerTopologyCapability(t *testing.T) {
	t.Parallel()
	hasTopologyCap := func(caps []*csi.PluginCapability) bool {
		return slices.ContainsFunc(caps, func(c *csi.PluginCapability) bool {
			svc := c.GetService()
			return svc != nil && svc.GetType() == csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS
		})
	}
	hasServiceCap := func(caps []*csi.PluginCapability, typ csi.PluginCapability_Service_Type) bool {
		return slices.ContainsFunc(caps, func(c *csi.PluginCapability) bool {
			svc := c.GetService()
			return svc != nil && svc.GetType() == typ
		})
	}
	hasOnlineExpand := func(caps []*csi.PluginCapability) bool {
		return slices.ContainsFunc(caps, func(c *csi.PluginCapability) bool {
			exp := c.GetVolumeExpansion()
			return exp != nil && exp.GetType() == csi.PluginCapability_VolumeExpansion_ONLINE
		})
	}

	withoutTopo, err := (&IdentityServer{EnableTopology: false}).GetPluginCapabilities(context.Background(), &csi.GetPluginCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetPluginCapabilities(EnableTopology=false): %v", err)
	}
	if !hasServiceCap(withoutTopo.GetCapabilities(), csi.PluginCapability_Service_CONTROLLER_SERVICE) || !hasOnlineExpand(withoutTopo.GetCapabilities()) {
		t.Fatalf("missing base capabilities: %+v", withoutTopo.GetCapabilities())
	}
	if hasTopologyCap(withoutTopo.GetCapabilities()) {
		t.Fatalf("unexpected topology capability when EnableTopology=false: %+v", withoutTopo.GetCapabilities())
	}

	withTopo, err := (&IdentityServer{EnableTopology: true}).GetPluginCapabilities(context.Background(), &csi.GetPluginCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetPluginCapabilities(EnableTopology=true): %v", err)
	}
	if !hasServiceCap(withTopo.GetCapabilities(), csi.PluginCapability_Service_CONTROLLER_SERVICE) ||
		!hasOnlineExpand(withTopo.GetCapabilities()) ||
		!hasTopologyCap(withTopo.GetCapabilities()) {
		t.Fatalf("missing expected capabilities when EnableTopology=true: %+v", withTopo.GetCapabilities())
	}
}

func startTestCSIClient(t *testing.T, serveFn func(ctx context.Context, endpoint string) error) csi.IdentityClient {
	t.Helper()
	sockDir, err := os.MkdirTemp("", "lcsi-test-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	endpoint := "unix://" + filepath.Join(sockDir, "csi.sock")
	ctx, cancel := context.WithCancel(context.Background())
	srvErrCh := make(chan error, 1)
	go func() {
		srvErrCh <- serveFn(ctx, endpoint)
	}()
	t.Cleanup(func() {
		cancel()
		if srvErr := <-srvErrCh; srvErr != nil {
			t.Errorf("CSI server exit: %v", srvErr)
		}
	})

	conn, err := grpc.NewClient(
		endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return csi.NewIdentityClient(conn)
}

func TestServeWithOptionsRecordsRPCMetrics(t *testing.T) {
	t.Parallel()
	var readyFailed atomic.Bool
	id := &IdentityServer{
		Version:        "v0.2.0",
		EnableTopology: true,
		Ready: func() error {
			if readyFailed.Load() {
				return fmt.Errorf("loop unavailable")
			}
			return nil
		},
	}
	m := NewMetrics()

	client := startTestCSIClient(t, func(ctx context.Context, endpoint string) error {
		return ServeWithOptions(ctx, endpoint, id, nil, nil, ServeOptions{Metrics: m})
	})

	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()

	if _, err := client.Probe(callCtx, &csi.ProbeRequest{}); err != nil {
		t.Fatalf("Probe (ready): %v", err)
	}
	readyFailed.Store(true)
	if _, err := client.Probe(callCtx, &csi.ProbeRequest{}); err == nil {
		t.Fatal("Probe (not ready) unexpectedly succeeded")
	}
	if _, err := client.GetPluginCapabilities(callCtx, &csi.GetPluginCapabilitiesRequest{}); err != nil {
		t.Fatalf("GetPluginCapabilities: %v", err)
	}

	body := scrapeMetricsOK(t, newMetricsHandler(m.Registry()), metricsTestPath)
	assertBodyContainsAll(t, body, []string{
		`loop_csi_rpc_requests_total{code="OK",method="/csi.v1.Identity/Probe"} 1`,
		`loop_csi_rpc_requests_total{code="FailedPrecondition",method="/csi.v1.Identity/Probe"} 1`,
		`loop_csi_rpc_requests_total{code="OK",method="/csi.v1.Identity/GetPluginCapabilities"} 1`,
		`loop_csi_rpc_duration_seconds_count{code="OK",method="/csi.v1.Identity/Probe"} 1`,
		`loop_csi_rpc_duration_seconds_count{code="FailedPrecondition",method="/csi.v1.Identity/Probe"} 1`,
		`loop_csi_rpc_duration_seconds_count{code="OK",method="/csi.v1.Identity/GetPluginCapabilities"} 1`,
	})
}

func TestServeDefaultWithoutMetrics(t *testing.T) {
	t.Parallel()
	client := startTestCSIClient(t, func(ctx context.Context, endpoint string) error {
		return ServeWithOptions(ctx, endpoint, &IdentityServer{}, nil, nil, ServeOptions{})
	})

	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()
	if _, err := client.Probe(callCtx, &csi.ProbeRequest{}); err != nil {
		t.Fatalf("Probe via Serve: %v", err)
	}
}
