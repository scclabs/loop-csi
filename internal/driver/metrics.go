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
	"net"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	metricsReadHeaderTimeout = 10 * time.Second
	metricsReadTimeout       = 30 * time.Second
	metricsWriteTimeout      = 30 * time.Second
	metricsIdleTimeout       = 60 * time.Second
	metricsHandlerTimeout    = 25 * time.Second
	metricsMaxInFlight       = 4
	metricsShutdownTimeout   = 5 * time.Second

	labelMethod = "method"
	labelCode   = "code"
	labelResult = "result"
	labelPool   = "pool"
)

var (
	longOpDurationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300}
	freezeDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
)

// Metrics holds the Prometheus metrics and isolated registry for a loop-csi
// controller or node process. All observation methods are nil-safe.
type Metrics struct {
	reg *prometheus.Registry

	rpcRequests        *prometheus.CounterVec
	rpcDuration        *prometheus.HistogramVec
	leaseRenewFailures prometheus.Counter
	lockConflicts      *prometheus.CounterVec
	fsckRuns           *prometheus.CounterVec
	trimRuns           *prometheus.CounterVec
	trimReclaimedBytes prometheus.Counter
	trimDuration       prometheus.Histogram
	snapshotOps        *prometheus.CounterVec
	snapshotDuration   *prometheus.HistogramVec
	freezeOps          *prometheus.CounterVec
	freezeDuration     prometheus.Histogram
	orphansCleaned     prometheus.Counter
	orphanEphemeral    prometheus.Counter
}

// NewMetrics creates a Metrics instance backed by its own isolated Prometheus
// registry so parallel tests and multiple driver instances never collide.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		rpcRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loop_csi_rpc_requests_total",
			Help: "Total number of CSI gRPC requests handled.",
		}, []string{labelMethod, labelCode}),
		rpcDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "loop_csi_rpc_duration_seconds",
			Help:    "Duration of CSI gRPC requests in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{labelMethod, labelCode}),
		leaseRenewFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "loop_csi_lease_renewal_failures_total",
			Help: "Total number of node lease renewal failures.",
		}),
		lockConflicts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loop_csi_lock_conflicts_total",
			Help: "Total number of volume lock or lease conflicts encountered by role.",
		}, []string{"role"}),
		fsckRuns: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loop_csi_fsck_runs_total",
			Help: "Total number of filesystem check runs by result.",
		}, []string{labelResult}),
		trimRuns: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loop_csi_trim_runs_total",
			Help: "Total number of fstrim runs by trigger and result.",
		}, []string{"trigger", labelResult}),
		trimReclaimedBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "loop_csi_trim_reclaimed_bytes_total",
			Help: "Total bytes reclaimed by fstrim operations.",
		}),
		trimDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "loop_csi_trim_duration_seconds",
			Help:    "Duration of fstrim operations in seconds.",
			Buckets: longOpDurationBuckets,
		}),
		snapshotOps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loop_csi_snapshot_operations_total",
			Help: "Total number of snapshot and clone copy operations by method, live state, and result.",
		}, []string{labelMethod, "live", labelResult}),
		snapshotDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "loop_csi_snapshot_duration_seconds",
			Help:    "Duration of snapshot and clone copy operations in seconds by method.",
			Buckets: longOpDurationBuckets,
		}, []string{labelMethod}),
		freezeOps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "loop_csi_freeze_operations_total",
			Help: "Total number of filesystem freeze operations by result.",
		}, []string{labelResult}),
		freezeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "loop_csi_freeze_duration_seconds",
			Help:    "Duration of filesystem freeze operations in seconds.",
			Buckets: freezeDurationBuckets,
		}),
		orphansCleaned: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "loop_csi_orphan_files_cleaned_total",
			Help: "Total number of orphaned temporary files cleaned by garbage collection.",
		}),
		orphanEphemeral: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "loop_csi_gc_orphan_ephemeral_deleted_total",
			Help: "Total number of orphaned CSI ephemeral volume directories deleted by garbage collection.",
		}),
	}
	reg.MustRegister(
		m.rpcRequests,
		m.rpcDuration,
		m.leaseRenewFailures,
		m.lockConflicts,
		m.fsckRuns,
		m.trimRuns,
		m.trimReclaimedBytes,
		m.trimDuration,
		m.snapshotOps,
		m.snapshotDuration,
		m.freezeOps,
		m.freezeDuration,
		m.orphansCleaned,
		m.orphanEphemeral,
	)
	return m
}

// Registry returns the isolated Prometheus registry backing m, or nil if m is nil.
func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.reg
}

// ObserveRPC records a CSI gRPC request count and latency.
func (m *Metrics) ObserveRPC(method, code string, dur time.Duration) {
	if m == nil {
		return
	}
	m.rpcRequests.WithLabelValues(method, code).Inc()
	m.rpcDuration.WithLabelValues(method, code).Observe(max(dur.Seconds(), 0))
}

// IncLeaseRenewalFailure increments the lease renewal failure counter.
func (m *Metrics) IncLeaseRenewalFailure() {
	if m == nil {
		return
	}
	m.leaseRenewFailures.Inc()
}

// IncLockConflict increments the lock conflict counter for the given role.
func (m *Metrics) IncLockConflict(role string) {
	if m == nil {
		return
	}
	m.lockConflicts.WithLabelValues(role).Inc()
}

// IncFsckRun increments the filesystem check counter for the given result.
func (m *Metrics) IncFsckRun(result string) {
	if m == nil {
		return
	}
	m.fsckRuns.WithLabelValues(result).Inc()
}

// ObserveTrim records one fstrim execution, reclaimed bytes, and duration.
func (m *Metrics) ObserveTrim(trigger, result string, reclaimedBytes uint64, dur time.Duration) {
	if m == nil {
		return
	}
	m.trimRuns.WithLabelValues(trigger, result).Inc()
	m.trimReclaimedBytes.Add(float64(reclaimedBytes))
	m.trimDuration.Observe(max(dur.Seconds(), 0))
}

// ObserveSnapshot records one snapshot or clone copy operation and its duration.
func (m *Metrics) ObserveSnapshot(method string, live bool, result string, dur time.Duration) {
	if m == nil {
		return
	}
	m.snapshotOps.WithLabelValues(method, strconv.FormatBool(live), result).Inc()
	m.snapshotDuration.WithLabelValues(method).Observe(max(dur.Seconds(), 0))
}

// ObserveFreeze records one filesystem freeze operation and its duration.
func (m *Metrics) ObserveFreeze(result string, dur time.Duration) {
	if m == nil {
		return
	}
	m.freezeOps.WithLabelValues(result).Inc()
	m.freezeDuration.Observe(max(dur.Seconds(), 0))
}

// AddOrphansCleaned adds n cleaned orphan temporary files to the counter.
func (m *Metrics) AddOrphansCleaned(n int) {
	if m == nil || n <= 0 {
		return
	}
	m.orphansCleaned.Add(float64(n))
}

// AddOrphanEphemeralDeleted adds n deleted orphan ephemeral volumes.
func (m *Metrics) AddOrphanEphemeralDeleted(n int) {
	if m == nil || n <= 0 {
		return
	}
	m.orphanEphemeral.Add(float64(n))
}

// PoolMetricSample describes the point-in-time capacity and usability of one pool.
type PoolMetricSample struct {
	Pool           string
	TotalBytes     int64
	AvailableBytes int64
	Usable         bool
}

type poolCollector struct {
	fn             func() []PoolMetricSample
	totalBytesDesc *prometheus.Desc
	availBytesDesc *prometheus.Desc
	usableDesc     *prometheus.Desc
}

// RegisterPoolCollector registers a custom collector that samples pool capacity
// and usability on each Prometheus scrape.
func (m *Metrics) RegisterPoolCollector(fn func() []PoolMetricSample) {
	if m == nil || fn == nil {
		return
	}
	m.reg.MustRegister(&poolCollector{
		fn: fn,
		totalBytesDesc: prometheus.NewDesc(
			"loop_csi_pool_bytes_total",
			"Total capacity of a storage pool in bytes.",
			[]string{labelPool}, nil,
		),
		availBytesDesc: prometheus.NewDesc(
			"loop_csi_pool_bytes_available",
			"Available capacity of a storage pool in bytes.",
			[]string{labelPool}, nil,
		),
		usableDesc: prometheus.NewDesc(
			"loop_csi_pool_usable",
			"Whether a storage pool is currently usable (1 = usable, 0 = unusable).",
			[]string{labelPool}, nil,
		),
	})
}

func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.totalBytesDesc
	ch <- c.availBytesDesc
	ch <- c.usableDesc
}

func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	for _, sample := range c.fn() {
		usable := 0.0
		if sample.Usable {
			usable = 1.0
		}
		ch <- prometheus.MustNewConstMetric(c.totalBytesDesc, prometheus.GaugeValue, float64(sample.TotalBytes), sample.Pool)
		ch <- prometheus.MustNewConstMetric(c.availBytesDesc, prometheus.GaugeValue, float64(sample.AvailableBytes), sample.Pool)
		ch <- prometheus.MustNewConstMetric(c.usableDesc, prometheus.GaugeValue, usable, sample.Pool)
	}
}

// NodeMetricSnapshot describes point-in-time node volume and lease health counts.
type NodeMetricSnapshot struct {
	PublishedByMode    map[string]int
	AbnormalByReason   map[string]int
	MaxLeaseAgeSeconds float64
}

type nodeCollector struct {
	fn              func() NodeMetricSnapshot
	publishedDesc   *prometheus.Desc
	abnormalDesc    *prometheus.Desc
	maxLeaseAgeDesc *prometheus.Desc
}

// RegisterNodeCollector registers a custom collector that samples published
// volume counts, abnormal volume counts, and max lease age on each scrape.
func (m *Metrics) RegisterNodeCollector(fn func() NodeMetricSnapshot) {
	if m == nil || fn == nil {
		return
	}
	// Pre-initialize node fsck result series to 0 so Prometheus increase()
	// alerts (e.g. LoopCSIFsckFailed) fire on the very first failure.
	m.fsckRuns.WithLabelValues(metricResultRepaired)
	m.fsckRuns.WithLabelValues(metricResultFailed)
	m.reg.MustRegister(&nodeCollector{
		fn: fn,
		publishedDesc: prometheus.NewDesc(
			"loop_csi_node_published_volumes",
			"Number of published volumes on this node by publish mode.",
			[]string{"mode"}, nil,
		),
		abnormalDesc: prometheus.NewDesc(
			"loop_csi_node_abnormal_volumes",
			"Number of abnormal volumes on this node by reason.",
			[]string{"reason"}, nil,
		),
		maxLeaseAgeDesc: prometheus.NewDesc(
			"loop_csi_node_lease_max_age_seconds",
			"Maximum age in seconds since the last lease renewal among read-write volumes on this node.",
			nil, nil,
		),
	})
}

func (c *nodeCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.publishedDesc
	ch <- c.abnormalDesc
	ch <- c.maxLeaseAgeDesc
}

func (c *nodeCollector) Collect(ch chan<- prometheus.Metric) {
	snap := c.fn()
	for _, mode := range sortedMapKeys(snap.PublishedByMode) {
		ch <- prometheus.MustNewConstMetric(c.publishedDesc, prometheus.GaugeValue, float64(snap.PublishedByMode[mode]), mode)
	}
	for _, reason := range sortedMapKeys(snap.AbnormalByReason) {
		ch <- prometheus.MustNewConstMetric(c.abnormalDesc, prometheus.GaugeValue, float64(snap.AbnormalByReason[reason]), reason)
	}
	ch <- prometheus.MustNewConstMetric(c.maxLeaseAgeDesc, prometheus.GaugeValue, max(snap.MaxLeaseAgeSeconds, 0))
}

func sortedMapKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func newMetricsHandler(reg *prometheus.Registry) http.Handler {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		MaxRequestsInFlight: metricsMaxInFlight,
		Timeout:             metricsHandlerTimeout,
	}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// ServeMetrics serves /metrics and /healthz on addr until ctx is cancelled,
// then shuts down gracefully.
func ServeMetrics(ctx context.Context, addr string, reg *prometheus.Registry) error {
	log := logr.FromContextOrDiscard(ctx)
	srv := &http.Server{
		Addr:              addr,
		Handler:           newMetricsHandler(reg),
		ReadHeaderTimeout: metricsReadHeaderTimeout,
		ReadTimeout:       metricsReadTimeout,
		WriteTimeout:      metricsWriteTimeout,
		IdleTimeout:       metricsIdleTimeout,
	}

	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(lis)
	}()

	log.Info("Serving metrics", "addr", lis.Addr().String())
	select {
	case serveErr := <-errCh:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}
		return serveErr
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metricsShutdownTimeout)
		defer cancel()
		shutErr := srv.Shutdown(shutCtx)
		serveErr := <-errCh
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		return errors.Join(shutErr, serveErr)
	}
}
