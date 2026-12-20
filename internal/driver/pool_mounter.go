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
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
)

const (
	// DefaultPoolMounterCheckInterval is how often the pool-mounter anchor
	// verifies that the host bind-mount is still present and healthy.
	DefaultPoolMounterCheckInterval = 10 * time.Second

	poolMounterRetryInterval = 2 * time.Second
	poolWaitPollInterval     = 250 * time.Millisecond
)

// PoolMounterConfig configures the pool-mounter anchor process that binds a
// CSI-mounted backing RWX PVC directory onto a stable host path so
// loop-csi-node can keep using hostPath independently of the PVC lifecycle.
type PoolMounterConfig struct {
	PoolName           string
	Source             string
	Target             string
	AllowUnsharedPools bool
	CheckInterval      time.Duration
	HealthAddr         string
	UnmountOnExit      bool
}

// Validate checks PoolMounterConfig fields and normalizes clean paths.
func (c *PoolMounterConfig) Validate() error {
	if !isValidPoolName(c.PoolName) {
		return fmt.Errorf("pool name %q must be 1-32 lowercase alphanumerics or '-'", c.PoolName)
	}
	if err := validateMountPath("source", c.Source); err != nil {
		return err
	}
	if err := validateMountPath("target", c.Target); err != nil {
		return err
	}
	c.Source = filepath.Clean(c.Source)
	c.Target = filepath.Clean(c.Target)
	if c.Source == c.Target || underDir(c.Source, c.Target) || underDir(c.Target, c.Source) {
		return fmt.Errorf("source %q and target %q must not overlap", c.Source, c.Target)
	}
	if c.CheckInterval == 0 {
		c.CheckInterval = DefaultPoolMounterCheckInterval
	}
	if c.CheckInterval < 0 {
		return fmt.Errorf("check interval %s must be positive", c.CheckInterval)
	}
	return nil
}

func validateMountPath(label, p string) error {
	if p == "" || strings.ContainsRune(p, 0) || !filepath.IsAbs(p) {
		return fmt.Errorf("%s path %q must be absolute", label, p)
	}
	if filepath.Clean(p) == "/" {
		return fmt.Errorf("%s path must not be '/'", label)
	}
	return nil
}

type fileIdentity struct {
	Dev uint64
	Ino uint64
}

type poolMounterOps interface {
	CheckPool(p Pool, allowUnshared bool) error
	IsMounted(path string) (bool, error)
	StatIdentity(path string) (fileIdentity, error)
	IsSymlink(path string) (bool, error)
	MkdirAll(path string) error
	BindMountPrivate(source, target string) error
	Unmount(target string, lazy bool) error
	IsStaleMountErr(err error) bool
}

// EnsurePoolMounted ensures cfg.Target is bind-mounted from cfg.Source on a
// valid shared filesystem. It is idempotent and avoids disrupting an already
// healthy host mount across anchor restarts or rolling updates.
func EnsurePoolMounted(cfg PoolMounterConfig, log logr.Logger) error {
	ops, err := newPoolMounterOps() //nolint:staticcheck // non-Linux stub always returns an error
	if err != nil {                 //nolint:staticcheck // non-Linux stub always returns an error
		return err
	}
	return ensurePoolMountedWithOps(cfg, ops, log)
}

func ensurePoolMountedWithOps(cfg PoolMounterConfig, ops poolMounterOps, log logr.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	srcPool := Pool{Name: cfg.PoolName, Path: cfg.Source}
	if err := ops.CheckPool(srcPool, cfg.AllowUnsharedPools); err != nil {
		return fmt.Errorf("source %s: %w", cfg.Source, err)
	}
	srcID, err := ops.StatIdentity(cfg.Source)
	if err != nil {
		return fmt.Errorf("stat source %s: %w", cfg.Source, err)
	}

	mounted, err := ops.IsMounted(cfg.Target)
	if err != nil {
		return fmt.Errorf("check mount state of %s: %w", cfg.Target, err)
	}
	if mounted {
		keep, err := checkExistingTargetMount(cfg, ops, srcID, log)
		if err != nil {
			return err
		}
		if keep {
			return nil
		}
	}

	if sym, err := ops.IsSymlink(cfg.Target); err != nil {
		return fmt.Errorf("lstat target %s: %w", cfg.Target, err)
	} else if sym {
		return fmt.Errorf("target %s: %w", cfg.Target, ErrSymlink)
	}
	if err := ops.MkdirAll(cfg.Target); err != nil {
		return fmt.Errorf("create target %s: %w", cfg.Target, err)
	}
	if sym, err := ops.IsSymlink(cfg.Target); err != nil {
		return fmt.Errorf("lstat target %s: %w", cfg.Target, err)
	} else if sym {
		return fmt.Errorf("target %s: %w", cfg.Target, ErrSymlink)
	}

	if err := ops.BindMountPrivate(cfg.Source, cfg.Target); err != nil {
		return err
	}
	if err := ops.CheckPool(Pool{Name: cfg.PoolName, Path: cfg.Target}, cfg.AllowUnsharedPools); err != nil {
		_ = ops.Unmount(cfg.Target, true)
		return fmt.Errorf("verify mounted target %s: %w", cfg.Target, err)
	}
	log.Info("Bind-mounted backing PVC pool onto host path",
		"pool", cfg.PoolName, "source", cfg.Source, "target", cfg.Target)
	return nil
}

func checkExistingTargetMount(
	cfg PoolMounterConfig,
	ops poolMounterOps,
	srcID fileIdentity,
	log logr.Logger,
) (keep bool, err error) {
	targetPool := Pool{Name: cfg.PoolName, Path: cfg.Target}
	targetErr := ops.CheckPool(targetPool, cfg.AllowUnsharedPools)
	if targetErr == nil {
		dstID, idErr := ops.StatIdentity(cfg.Target)
		if idErr == nil {
			if dstID != srcID {
				log.Info("Target already mounted on a healthy shared filesystem with different dev/ino; keeping existing mount",
					"pool", cfg.PoolName, "target", cfg.Target,
					"sourceDev", srcID.Dev, "sourceIno", srcID.Ino,
					"targetDev", dstID.Dev, "targetIno", dstID.Ino)
			}
			return true, nil
		}
		targetErr = idErr
	}
	if !ops.IsStaleMountErr(targetErr) {
		return false, fmt.Errorf("target %s is already mounted but unusable: %w", cfg.Target, targetErr)
	}
	log.Error(targetErr, "Detaching stale host pool mount before re-binding",
		"pool", cfg.PoolName, "target", cfg.Target)
	if uErr := ops.Unmount(cfg.Target, true); uErr != nil {
		return false, fmt.Errorf("detach stale mount %s: %w", cfg.Target, uErr)
	}
	return false, nil
}

type mounterHealth struct {
	mu      sync.RWMutex
	ready   bool
	lastErr error
}

func (h *mounterHealth) set(err error) (changed bool, ready bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	wasReady := h.ready
	h.ready = err == nil
	h.lastErr = err
	return wasReady != h.ready, h.ready
}

func (h *mounterHealth) status() (ready bool, err error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.ready, h.lastErr
}

func (h *mounterHealth) handler() http.Handler {
	mux := http.NewServeMux()
	probe := func(w http.ResponseWriter, _ *http.Request) {
		ready, err := h.status()
		if !ready {
			msg := "pool mount not ready"
			if err != nil {
				msg = err.Error()
			}
			http.Error(w, msg, http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}
	mux.HandleFunc("/healthz", probe)
	mux.HandleFunc("/readyz", probe)
	return mux
}

// RunPoolMounter binds cfg.Source to cfg.Target, serves /healthz and /readyz
// when cfg.HealthAddr is set, periodically verifies the host bind-mount, and
// exits cleanly on ctx cancellation without unmounting cfg.Target by default.
func RunPoolMounter(ctx context.Context, cfg PoolMounterConfig, log logr.Logger) error {
	ops, err := newPoolMounterOps() //nolint:staticcheck // non-Linux stub always returns an error
	if err != nil {                 //nolint:staticcheck // non-Linux stub always returns an error
		return err
	}
	return runPoolMounterWithOps(ctx, cfg, ops, log, nil)
}

func runPoolMounterWithOps(
	ctx context.Context,
	cfg PoolMounterConfig,
	ops poolMounterOps,
	log logr.Logger,
	onListen func(addr string),
) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	health := &mounterHealth{}

	var (
		srv   *http.Server
		srvWG sync.WaitGroup
	)
	if cfg.HealthAddr != "" {
		ln, err := net.Listen("tcp", cfg.HealthAddr)
		if err != nil {
			return fmt.Errorf("listen %s: %w", cfg.HealthAddr, err)
		}
		if onListen != nil {
			onListen(ln.Addr().String())
		}
		srv = &http.Server{
			Handler:           health.handler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		srvWG.Go(func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error(err, "Pool mounter health server failed", "addr", ln.Addr().String())
			}
		})
	}
	defer func() {
		if srv != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = srv.Shutdown(shutCtx)
			cancel()
			srvWG.Wait()
		}
	}()

	checkOnce := func() bool {
		err := ensurePoolMountedWithOps(cfg, ops, log)
		changed, ready := health.set(err)
		if err != nil {
			log.Error(err, "Pool mount check failed", "pool", cfg.PoolName, "target", cfg.Target)
		} else if changed {
			log.Info("Pool mount is ready", "pool", cfg.PoolName, "target", cfg.Target)
		}
		return ready
	}

	ready := checkOnce()
	nextDelay := func(ok bool) time.Duration {
		if ok || cfg.CheckInterval < poolMounterRetryInterval {
			return cfg.CheckInterval
		}
		return poolMounterRetryInterval
	}

	timer := time.NewTimer(nextDelay(ready))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			if cfg.UnmountOnExit {
				if err := ops.Unmount(cfg.Target, false); err != nil {
					log.Error(err, "Unmount on exit failed", "pool", cfg.PoolName, "target", cfg.Target)
				}
			}
			return nil
		case <-timer.C:
			ready = checkOnce()
			timer.Reset(nextDelay(ready))
		}
	}
}

// WaitForPools waits up to timeout for all configured pools to pass CheckPool,
// returning immediately once every pool is usable or timeout is zero. It is
// used in node mode so cold-starting nodes running PVC pool-mounter anchors
// advertise complete CSI topology segments on initial registration.
func WaitForPools(ctx context.Context, pools Pools, allowUnshared bool, timeout time.Duration, log logr.Logger) {
	waitForPoolsWithCheck(ctx, pools, allowUnshared, timeout, poolWaitPollInterval, CheckPool, log)
}

func waitForPoolsWithCheck(
	ctx context.Context,
	pools Pools,
	allowUnshared bool,
	timeout time.Duration,
	pollInterval time.Duration,
	checkFn func(Pool, bool) error,
	log logr.Logger,
) {
	if timeout <= 0 || len(pools) == 0 {
		return
	}
	if allPoolsUsable(pools, allowUnshared, checkFn) {
		return
	}
	if pollInterval <= 0 {
		pollInterval = poolWaitPollInterval
	}
	log.Info("Waiting for pools to become usable before starting node plugin", "timeout", timeout.String())
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			return
		case <-ticker.C:
			if allPoolsUsable(pools, allowUnshared, checkFn) {
				log.Info("All configured pools are now usable")
				return
			}
		}
	}
}

func allPoolsUsable(pools Pools, allowUnshared bool, checkFn func(Pool, bool) error) bool {
	for _, p := range pools {
		if checkFn(p, allowUnshared) != nil {
			return false
		}
	}
	return true
}
