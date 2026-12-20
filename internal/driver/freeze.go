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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// freezeReqName and freezeAckName coordinate host-side FIFREEZE/FITHAW
	// between the CSI controller and the lease-holding node plugin over the
	// shared volume directory (the same channel used by disk.img.lease).
	freezeReqName  = "freeze.req"
	freezeAckName  = "freeze.ack"
	freezeLockName = ".freeze.lock"

	// DefaultFreezeTimeout bounds how long a node will keep a filesystem frozen
	// even if the controller crashes mid-snapshot.
	DefaultFreezeTimeout = 30 * time.Second
	// MaxFreezeTimeout is the upper bound enforced by both controller CLI
	// validation and node freeze watchers so a misconfigured controller cannot
	// freeze a host filesystem indefinitely or mismatch the node safety timer.
	MaxFreezeTimeout = 5 * time.Minute
	// DefaultFreezeWait bounds how long CreateSnapshot waits for the node
	// holding the volume to acknowledge a freeze request.
	DefaultFreezeWait = 5 * time.Second
	// DefaultFreezePollInterval is how often the node plugin polls for freeze
	// requests on mounted read-write volumes.
	DefaultFreezePollInterval = 100 * time.Millisecond
)

// ErrFreezeExpired is returned when a live freeze expires or is thawed early
// before the caller's operation completes.
var ErrFreezeExpired = errors.New("live freeze expired before copy completed")

// ErrFreezeFailed is returned when the node acknowledged a freeze request with
// an error, including EBUSY from a filesystem that an external agent already
// froze. The driver never copies under a freeze it does not own (it could not
// guarantee the freeze lasts for the whole copy), so the operation is aborted
// and retried by the CSI sidecar.
var ErrFreezeFailed = errors.New("node failed to freeze volume")

// ErrFreezeTimeout is returned when the lease-holding node did not acknowledge
// a freeze request within FreezeWait and allowUnfrozenLiveCopy is false
// (fail-closed to prevent silently producing torn live snapshots or clones).
var ErrFreezeTimeout = errors.New("node did not acknowledge freeze request within freezeWait; refusing unfrozen live copy")

type freezeRequest struct {
	ID         string `json:"id"`
	DurationMs int64  `json:"durationMs"`
}

type freezeAck struct {
	ID    string `json:"id"`
	Node  string `json:"node"`
	Error string `json:"error,omitempty"`
}

func freezeReqPath(volDir string) string  { return filepath.Join(volDir, freezeReqName) }
func freezeAckPath(volDir string) string  { return filepath.Join(volDir, freezeAckName) }
func freezeLockPath(volDir string) string { return filepath.Join(volDir, freezeLockName) }

// acquireFreezeLock serializes concurrent controller freeze operations (for
// example, csi-provisioner cloning and csi-snapshotter snapshotting the same
// volume from different replicas) using an exclusive OFD file lock on
// <volDir>/.freeze.lock.
func acquireFreezeLock(ctx context.Context, volDir string) (*os.File, error) {
	lockPath := freezeLockPath(volDir)
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open freeze lock %s: %w", lockPath, err)
	}
	st, statErr := f.Stat()
	if statErr != nil || !st.Mode().IsRegular() {
		_ = f.Close()
		if statErr != nil {
			return nil, fmt.Errorf("stat freeze lock %s: %w", lockPath, statErr)
		}
		return nil, fmt.Errorf("freeze lock %s is not a regular file", lockPath)
	}
	for {
		err := lockFile(f, true)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, ErrLocked) {
			_ = f.Close()
			return nil, fmt.Errorf("lock %s: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func newFreezeID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func readFreezeReqBuf(path string, buf []byte) (*freezeRequest, error) {
	f, err := openNoFollowRegular(path, os.O_RDONLY)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	n, err := io.ReadFull(f, buf)
	_ = f.Close()
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	if n == len(buf) {
		return nil, fmt.Errorf("freeze request %s exceeds %d bytes", path, len(buf))
	}
	var req freezeRequest
	if err := json.Unmarshal(buf[:n], &req); err != nil {
		return nil, err
	}
	if req.ID == "" {
		return nil, nil
	}
	return &req, nil
}

func readFreezeAck(path string) (*freezeAck, error) {
	b, err := readFileNoFollow(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ack freezeAck
	if err := json.Unmarshal(b, &ack); err != nil {
		return nil, err
	}
	return &ack, nil
}

// withLiveFreezeCtx coordinates host-side FIFREEZE/FITHAW around fn in
// fail-closed mode (refusing unfrozen copy on freeze acknowledgement timeout).
func (c *ControllerServer) withLiveFreezeCtx(ctx context.Context, pool Pool, volName string, fn func(context.Context) error) (frozen bool, err error) {
	return c.withLiveFreezeOptions(ctx, pool, volName, false, fn)
}

// withLiveFreezeOptions coordinates host-side FIFREEZE/FITHAW around fn,
// bounding fn's context by the freeze deadline (with a 500ms safety margin
// when timeout exceeds 2s) and verifying after fn returns that the node did
// not thaw early. Unless allowUnfrozen is true, failing to obtain a node
// freeze acknowledgement within FreezeWait aborts with ErrFreezeTimeout rather
// than silently copying a live mutable disk image.
func (c *ControllerServer) withLiveFreezeOptions(ctx context.Context, pool Pool, volName string, allowUnfrozen bool, fn func(context.Context) error) (frozen bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	volDir := volumeDir(pool, volName)
	if err := ensurePoolPathSafe(pool.Path, volDir); err != nil {
		return false, err
	}
	if err := ensurePoolPathSafe(pool.Path, freezeLockPath(volDir)); err != nil {
		return false, err
	}
	lockFile, err := acquireFreezeLock(ctx, volDir)
	if err != nil {
		return false, err
	}
	defer func() { _ = lockFile.Close() }()

	reqPath := c.freezeRequestPath(pool, volName)
	ackPath := freezeAckPath(volDir)
	if err := ensurePoolPathSafe(pool.Path, reqPath); err != nil {
		return false, err
	}
	if err := ensurePoolPathSafe(pool.Path, ackPath); err != nil {
		return false, err
	}

	timeout := c.FreezeTimeout
	if timeout <= 0 {
		timeout = DefaultFreezeTimeout
	}
	timeout = min(timeout, MaxFreezeTimeout)
	wait := c.FreezeWait
	if wait <= 0 {
		wait = DefaultFreezeWait
	}

	req := freezeRequest{
		ID:         newFreezeID(),
		DurationMs: timeout.Milliseconds(),
	}
	b, err := json.Marshal(req)
	if err != nil {
		return false, err
	}
	_ = os.Remove(ackPath)
	freezeStart := time.Now()
	if err := writeFileAtomic(reqPath, b); err != nil {
		return false, fmt.Errorf("write freeze request: %w", err)
	}
	defer func() {
		_ = os.Remove(reqPath)
		_ = os.Remove(ackPath)
	}()

	var nodeManagedFreeze bool
	frozen, nodeManagedFreeze, err = waitForFreezeAck(ctx, ackPath, req.ID, wait)
	if err != nil {
		return false, err
	}
	if !nodeManagedFreeze {
		if err := handleUnackedFreeze(ctx, reqPath, ackPath, req.ID, allowUnfrozen); err != nil {
			return false, err
		}
	}

	copyCtx := ctx
	if nodeManagedFreeze {
		freezeDeadline := freezeStart.Add(timeout)
		if timeout > 2*time.Second {
			freezeDeadline = freezeDeadline.Add(-500 * time.Millisecond)
		}
		var cancelCopy context.CancelFunc
		copyCtx, cancelCopy = context.WithDeadline(ctx, freezeDeadline)
		defer cancelCopy()
	}

	fnErr := fn(copyCtx)
	if nodeManagedFreeze {
		return frozen, finishManagedFreeze(ctx, copyCtx, reqPath, ackPath, req.ID, freezeStart, timeout, fnErr)
	}
	return frozen, fnErr
}

func handleUnackedFreeze(ctx context.Context, reqPath, ackPath, reqID string, allowUnfrozen bool) error {
	// Unlink the unacknowledged request before copying or aborting so a
	// slow node cannot pick it up and freeze/auto-thaw later.
	_ = os.Remove(reqPath)
	if ack, readErr := readFreezeAck(ackPath); readErr == nil && ack != nil && ack.ID == reqID {
		if ack.Error != "" {
			return fmt.Errorf("%w on %s: %s", ErrFreezeFailed, ack.Node, ack.Error)
		}
		waitForThawAck(ctx, ackPath)
	}
	if !allowUnfrozen {
		return ErrFreezeTimeout
	}
	return nil
}

func finishManagedFreeze(
	ctx, copyCtx context.Context,
	reqPath, ackPath, reqID string,
	freezeStart time.Time,
	timeout time.Duration,
	fnErr error,
) error {
	// Verify before deleting reqPath that the node did not auto-thaw early
	// while fn was still running.
	elapsed := time.Since(freezeStart)
	ack, readErr := readFreezeAck(ackPath)
	earlyThawed := readErr != nil || ack == nil || ack.ID != reqID || elapsed >= timeout
	if fnErr == nil && earlyThawed {
		return ErrFreezeExpired
	}
	if fnErr != nil && ctx.Err() == nil && (earlyThawed || errors.Is(copyCtx.Err(), context.DeadlineExceeded)) {
		return fmt.Errorf("%w: %w", ErrFreezeExpired, fnErr)
	}
	_ = os.Remove(reqPath)
	waitForThawAck(ctx, ackPath)
	return fnErr
}

// holderInbox returns the node holding volName when that node runs the v1
// agent (it has a live node lease and an inbox), or "" for v0.x nodes and
// unpublished volumes.
func (c *ControllerServer) holderInbox(pool Pool, volName string) string {
	l, err := readLease(leasePath(pool, volName))
	if err != nil || l == nil || !validNodeName(l.Node) {
		return ""
	}
	nl, nlMtime, err := readNodeLeaseWithMtime(pool.Path, l.Node)
	if err != nil || nl == nil {
		return ""
	}
	if l.BootID != "" && nl.BootID != "" && l.BootID != nl.BootID {
		return ""
	}
	alive := false
	if c.Now == nil && !nlMtime.IsZero() {
		if serverNow, ok := poolServerNow(pool.Path); ok {
			alive = serverNow.Sub(nlMtime) < c.leaseTTL()
		} else {
			alive = c.now().Sub(nl.Heartbeat) < c.leaseTTL()
		}
	} else {
		alive = c.now().Sub(nl.Heartbeat) < c.leaseTTL()
	}
	if !alive {
		return ""
	}
	d := nodeInboxDir(pool.Path, l.Node)
	if ensurePoolPathSafe(pool.Path, d) != nil {
		return ""
	}
	if st, err := os.Lstat(d); err != nil || !st.IsDir() {
		return ""
	}
	return l.Node
}

// freezeRequestPath is where the freeze request for volName goes: the
// holder's inbox for v1 nodes, freeze.req next to the image otherwise.
func (c *ControllerServer) freezeRequestPath(pool Pool, volName string) string {
	if node := c.holderInbox(pool, volName); node != "" {
		return inboxFreezePath(pool.Path, node, volName)
	}
	return freezeReqPath(volumeDir(pool, volName))
}

// notifyAttrsChanged tells the holder node that attrs.json changed so it
// applies the change at once instead of at its next slow resync.
func (c *ControllerServer) notifyAttrsChanged(pool Pool, volName string) {
	if node := c.holderInbox(pool, volName); node != "" {
		p := inboxAttrsPath(pool.Path, node, volName)
		if ensurePoolPathSafe(pool.Path, p) == nil {
			_ = writeFileAtomic(p, nil)
		}
	}
}

func waitForFreezeAck(ctx context.Context, ackPath, reqID string, wait time.Duration) (frozen, nodeManaged bool, err error) {
	deadline := time.Now().Add(wait)
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()

	for {
		ack, readErr := readFreezeAck(ackPath)
		if readErr == nil && ack != nil && ack.ID == reqID {
			if ack.Error != "" {
				return false, false, fmt.Errorf("%w on %s: %s", ErrFreezeFailed, ack.Node, ack.Error)
			}
			return true, true, nil
		}
		if time.Now().After(deadline) {
			return false, false, nil
		}
		select {
		case <-ctx.Done():
			return false, false, ctx.Err()
		case <-poll.C:
		}
	}
}

func waitForThawAck(ctx context.Context, ackPath string) {
	thawDeadline := time.Now().Add(500 * time.Millisecond)
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for time.Now().Before(thawDeadline) {
		if _, statErr := os.Stat(ackPath); errors.Is(statErr, os.ErrNotExist) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// freezeWatcher tracks one active freeze handled by the node heartbeat loop.
// State is guarded by opMu (serializing local kernel Freeze/Thaw ioctls and
// state transitions across pollFreeze, forceThawTimeout, and thawActive; NEVER
// held across shared-filesystem I/O so stalled storage cannot deadlock the
// local safety-timer thaw) and mu (guarding id for non-blocking isFrozen).
type freezeWatcher struct {
	opMu       sync.Mutex
	mu         sync.Mutex
	id         string
	stopped    bool
	disabled   bool
	frozenAt   time.Time
	maxHold    time.Duration
	lastSeenID string
	// inboxPath is the request file in the node inbox (v1 controllers).
	inboxPath string
	// reqPath is the v0.x request file next to the image, polled only
	// before legacyUntil (always when legacyUntil is zero).
	reqPath     string
	legacyUntil time.Time
	// activePath is the request file of the active freeze.
	activePath string
	ackPath    string
	thawTimer  *time.Timer
}

func (w *freezeWatcher) isFrozen() bool {
	w.mu.Lock()
	frozen := w.id != ""
	w.mu.Unlock()
	return frozen
}

func (w *freezeWatcher) isFrozenID(id string) bool {
	w.mu.Lock()
	match := !w.stopped && w.id == id
	w.mu.Unlock()
	return match
}

func (w *freezeWatcher) legacyActive(now time.Time) bool {
	return !w.disabled && w.reqPath != "" && (w.legacyUntil.IsZero() || now.Before(w.legacyUntil))
}

// readFreezeRequest reads the pending request without holding any watcher lock.
func readFreezeRequest(activeID, activePath, inboxPath, reqPath string, legacyActive bool) (*freezeRequest, string, error) {
	var buf [512]byte
	if activeID != "" {
		req, err := readFreezeReqBuf(activePath, buf[:])
		return req, activePath, err
	}
	if inboxPath != "" {
		req, err := readFreezeReqBuf(inboxPath, buf[:])
		if err != nil || req != nil {
			return req, inboxPath, err
		}
	}
	if legacyActive && reqPath != "" {
		req, err := readFreezeReqBuf(reqPath, buf[:])
		return req, reqPath, err
	}
	return nil, "", nil
}

func removeFreezeReqIfID(path, wantID string) {
	if path == "" || wantID == "" {
		return
	}
	var buf [512]byte
	if req, err := readFreezeReqBuf(path, buf[:]); err == nil && req != nil && req.ID == wantID {
		_ = os.Remove(path)
	}
}

func removeFreezeAckIfID(path, wantID string) {
	if path == "" || wantID == "" {
		return
	}
	if ack, err := readFreezeAck(path); err == nil && ack != nil && ack.ID == wantID {
		_ = os.Remove(path)
	}
}

// forceThawTimeout is invoked by the independent local time.AfterFunc safety
// timer if the freeze has not been thawed before maxHold elapses.
func (n *NodeServer) forceThawTimeout(v *nodeVolume, w *freezeWatcher, freezeID string) {
	w.opMu.Lock()
	w.mu.Lock()
	if w.stopped || w.id != freezeID {
		w.mu.Unlock()
		w.opMu.Unlock()
		return
	}
	reqPath := w.activePath
	ackPath := w.ackPath
	w.id = ""
	w.activePath = ""
	w.thawTimer = nil
	w.mu.Unlock()

	if thawErr := n.Host.Thaw(v.Mount); thawErr != nil {
		n.Log.Error(thawErr, "Failed to thaw volume on safety timer", "volumeID", v.VolumeID, "freezeID", freezeID)
	}
	w.opMu.Unlock()

	removeFreezeReqIfID(reqPath, freezeID)
	removeFreezeAckIfID(ackPath, freezeID)
}

// pollFreeze runs on each freeze-poll tick of a read-write volume's heartbeat
// goroutine. It freezes v.Mount when a new freeze.req appears and always thaws
// once the request disappears, changes ID, or reaches its safety timeout.
// Shared-filesystem I/O always runs outside w.opMu so stalled storage cannot
// block forceThawTimeout or thawActive.
func (n *NodeServer) pollFreeze(v *nodeVolume, w *freezeWatcher) {
	w.opMu.Lock()
	w.mu.Lock()
	if w.stopped || w.disabled {
		w.mu.Unlock()
		w.opMu.Unlock()
		return
	}
	if w.reqPath == "" && w.inboxPath == "" {
		volDir := filepath.Dir(v.Lease)
		w.reqPath = freezeReqPath(volDir)
		w.ackPath = freezeAckPath(volDir)
	}
	ackPath := w.ackPath
	activeID := w.id
	activePath := w.activePath
	inboxPath := w.inboxPath
	reqPathCfg := w.reqPath
	legacyNow := w.legacyActive(time.Now())
	timedOut := activeID != "" && time.Since(w.frozenAt) >= w.maxHold
	var timedOutPath string
	if timedOut {
		if w.thawTimer != nil {
			w.thawTimer.Stop()
			w.thawTimer = nil
		}
		timedOutPath = w.activePath
		w.id = ""
		w.activePath = ""
	}
	w.mu.Unlock()

	// Enforce maxHold BEFORE reading shared storage so transient ESTALE/EIO
	// errors on freeze.req can never leave a volume permanently frozen.
	timedOutID := ""
	if timedOut {
		timedOutID = activeID
		if thawErr := n.Host.Thaw(v.Mount); thawErr != nil {
			n.Log.Error(thawErr, "Failed to thaw volume after freeze timeout", "volumeID", v.VolumeID, "freezeID", activeID)
		}
		activeID = ""
		activePath = ""
	}
	w.opMu.Unlock()

	if timedOut {
		removeFreezeReqIfID(timedOutPath, timedOutID)
		removeFreezeAckIfID(ackPath, timedOutID)
	}

	req, reqPath, err := readFreezeRequest(activeID, activePath, inboxPath, reqPathCfg, legacyNow)
	if err != nil {
		return
	}

	if activeID != "" {
		if req != nil && req.ID == activeID {
			return
		}
		n.thawIfActive(v, w, activeID, ackPath)
	}

	if req == nil {
		return
	}
	n.applyFreezeRequest(v, w, req, reqPath, ackPath)
}

func (n *NodeServer) thawIfActive(v *nodeVolume, w *freezeWatcher, activeID, ackPath string) {
	w.opMu.Lock()
	w.mu.Lock()
	stillActive := !w.stopped && w.id == activeID
	if stillActive {
		if w.thawTimer != nil {
			w.thawTimer.Stop()
			w.thawTimer = nil
		}
		w.id = ""
		w.activePath = ""
	}
	w.mu.Unlock()
	if stillActive {
		if thawErr := n.Host.Thaw(v.Mount); thawErr != nil {
			n.Log.Error(thawErr, "Failed to thaw volume after snapshot", "volumeID", v.VolumeID, "freezeID", activeID)
		}
	}
	w.opMu.Unlock()
	if stillActive {
		removeFreezeAckIfID(ackPath, activeID)
	}
}

func (n *NodeServer) applyFreezeRequest(v *nodeVolume, w *freezeWatcher, req *freezeRequest, reqPath, ackPath string) {
	w.opMu.Lock()
	w.mu.Lock()
	if w.stopped || w.id != "" || req.ID == w.lastSeenID {
		w.mu.Unlock()
		w.opMu.Unlock()
		return
	}
	w.lastSeenID = req.ID
	w.mu.Unlock()

	maxHold := time.Duration(req.DurationMs) * time.Millisecond
	switch {
	case maxHold <= 0:
		maxHold = DefaultFreezeTimeout
	case maxHold > MaxFreezeTimeout:
		maxHold = MaxFreezeTimeout
	}

	ack := freezeAck{ID: req.ID, Node: n.NodeID}
	freezeErr := n.Host.Freeze(v.Mount)
	if freezeErr != nil {
		// EBUSY means another agent already holds FIFREEZE; it may thaw at
		// any moment, so report failure instead of borrowing its freeze.
		ack.Error = freezeErr.Error()
		if errors.Is(freezeErr, syscall.EBUSY) {
			ack.Error = "filesystem is already frozen by another agent"
		}
		n.Log.Error(freezeErr, "Failed to freeze volume for live snapshot", "volumeID", v.VolumeID, "freezeID", req.ID)
	} else {
		freezeID := req.ID
		w.mu.Lock()
		w.id = freezeID
		w.activePath = reqPath
		w.frozenAt = time.Now()
		w.maxHold = maxHold
		if w.thawTimer != nil {
			w.thawTimer.Stop()
		}
		w.thawTimer = time.AfterFunc(maxHold, func() {
			n.forceThawTimeout(v, w, freezeID)
		})
		w.mu.Unlock()
	}
	w.opMu.Unlock()

	if freezeErr == nil && !w.isFrozenID(req.ID) {
		return
	}
	if b, mErr := json.Marshal(ack); mErr == nil {
		_ = writeFileAtomic(ackPath, b)
		// Re-check after writing ack: forceThawTimeout may have thawed and
		// unlinked ackPath concurrently between isFrozenID and writeFileAtomic.
		if freezeErr == nil && !w.isFrozenID(req.ID) {
			_ = os.Remove(ackPath)
		}
	}
}

// thawActive ensures any active freeze held by this watcher is released when
// the heartbeat stops (e.g. during volume unpublish).
func (n *NodeServer) thawActive(v *nodeVolume, w *freezeWatcher) {
	w.opMu.Lock()
	w.mu.Lock()
	w.stopped = true
	activeID := w.id
	activePath := w.activePath
	if w.thawTimer != nil {
		w.thawTimer.Stop()
		w.thawTimer = nil
	}
	ackPath := w.ackPath
	w.id = ""
	w.activePath = ""
	w.mu.Unlock()

	if activeID != "" {
		if err := n.Host.Thaw(v.Mount); err != nil {
			n.Log.Error(err, "Failed to thaw volume on shutdown", "volumeID", v.VolumeID, "freezeID", activeID)
		}
	}
	w.opMu.Unlock()

	if activeID == "" {
		return
	}
	if ackPath == "" {
		ackPath = freezeAckPath(filepath.Dir(v.Lease))
	}
	_ = os.Remove(ackPath)
	if activePath != "" {
		_ = os.Remove(activePath)
	}
}
