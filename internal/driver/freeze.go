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
	"syscall"
	"time"
)

const (
	// freezeReqName and freezeAckName coordinate host-side FIFREEZE/FITHAW
	// between the CSI controller and the lease-holding node plugin over the
	// shared volume directory (the same channel used by disk.img.lease).
	freezeReqName = "freeze.req"
	freezeAckName = "freeze.ack"

	// DefaultFreezeTimeout bounds how long a node will keep a filesystem frozen
	// even if the controller crashes mid-snapshot.
	DefaultFreezeTimeout = 30 * time.Second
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

type freezeRequest struct {
	ID         string `json:"id"`
	DurationMs int64  `json:"durationMs"`
}

type freezeAck struct {
	ID    string `json:"id"`
	Node  string `json:"node"`
	Error string `json:"error,omitempty"`
}

func freezeReqPath(volDir string) string { return filepath.Join(volDir, freezeReqName) }
func freezeAckPath(volDir string) string { return filepath.Join(volDir, freezeAckName) }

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

// withLiveFreezeCtx coordinates host-side FIFREEZE/FITHAW around fn, bounding
// fn's context by the freeze deadline (with a 500ms safety margin when timeout
// exceeds 2s) and verifying after fn returns that the node did not thaw early.
func (c *ControllerServer) withLiveFreezeCtx(ctx context.Context, pool Pool, volName string, fn func(context.Context) error) (frozen bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	volDir := volumeDir(pool, volName)
	reqPath := c.freezeRequestPath(pool, volName)
	ackPath := freezeAckPath(volDir)

	timeout := c.FreezeTimeout
	if timeout <= 0 {
		timeout = DefaultFreezeTimeout
	}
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
		// Verify before deleting reqPath that the node did not auto-thaw early
		// while fn was still running.
		elapsed := time.Since(freezeStart)
		ack, readErr := readFreezeAck(ackPath)
		earlyThawed := readErr != nil || ack == nil || ack.ID != req.ID || elapsed >= timeout
		if fnErr == nil && earlyThawed {
			return frozen, ErrFreezeExpired
		}
		if fnErr != nil && ctx.Err() == nil && (earlyThawed || errors.Is(copyCtx.Err(), context.DeadlineExceeded)) {
			return frozen, fmt.Errorf("%w: %w", ErrFreezeExpired, fnErr)
		}
		_ = os.Remove(reqPath)
		waitForThawAck(ctx, ackPath)
	}

	return frozen, fnErr
}

// holderInbox returns the inbox directory of the node holding volName when
// that node runs the v1 agent (it has a live node lease and an inbox), or ""
// for v0.x nodes and unpublished volumes.
func (c *ControllerServer) holderInbox(pool Pool, volName string) (node, dir string) {
	l, err := readLease(leasePath(pool, volName))
	if err != nil || l == nil || !validNodeName(l.Node) {
		return "", ""
	}
	nl, err := readNodeLease(pool.Path, l.Node)
	if err != nil || nl == nil || c.now().Sub(nl.Heartbeat) >= c.leaseTTL() {
		return "", ""
	}
	if l.BootID != "" && nl.BootID != "" && l.BootID != nl.BootID {
		return "", ""
	}
	d := nodeInboxDir(pool.Path, l.Node)
	if st, err := os.Lstat(d); err != nil || !st.IsDir() {
		return "", ""
	}
	return l.Node, d
}

// freezeRequestPath is where the freeze request for volName goes: the
// holder's inbox for v1 nodes, freeze.req next to the image otherwise.
func (c *ControllerServer) freezeRequestPath(pool Pool, volName string) string {
	if node, _ := c.holderInbox(pool, volName); node != "" {
		return inboxFreezePath(pool.Path, node, volName)
	}
	return freezeReqPath(volumeDir(pool, volName))
}

// notifyAttrsChanged tells the holder node that attrs.json changed so it
// applies the change at once instead of at its next slow resync.
func (c *ControllerServer) notifyAttrsChanged(pool Pool, volName string) {
	if node, _ := c.holderInbox(pool, volName); node != "" {
		_ = writeFileAtomic(inboxAttrsPath(pool.Path, node, volName), nil)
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
type freezeWatcher struct {
	id         string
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
	buf        [512]byte
}

func (w *freezeWatcher) legacyActive(now time.Time) bool {
	return w.reqPath != "" && (w.legacyUntil.IsZero() || now.Before(w.legacyUntil))
}

// readRequest returns the pending request and the file it came from.
func (w *freezeWatcher) readRequest() (*freezeRequest, string, error) {
	if w.id != "" {
		req, err := readFreezeReqBuf(w.activePath, w.buf[:])
		return req, w.activePath, err
	}
	if w.inboxPath != "" {
		req, err := readFreezeReqBuf(w.inboxPath, w.buf[:])
		if err != nil || req != nil {
			return req, w.inboxPath, err
		}
	}
	if w.legacyActive(time.Now()) {
		req, err := readFreezeReqBuf(w.reqPath, w.buf[:])
		return req, w.reqPath, err
	}
	return nil, "", nil
}

// pollFreeze runs on each freeze-poll tick of a read-write volume's heartbeat
// goroutine. It freezes v.Mount when a new freeze.req appears and always thaws
// once the request disappears, changes ID, or reaches its safety timeout.
func (n *NodeServer) pollFreeze(v *nodeVolume, w *freezeWatcher) {
	if w.reqPath == "" && w.inboxPath == "" {
		volDir := filepath.Dir(v.Lease)
		w.reqPath = freezeReqPath(volDir)
		w.ackPath = freezeAckPath(volDir)
	}
	ackPath := w.ackPath

	req, reqPath, err := w.readRequest()
	if err != nil {
		return
	}

	if w.id != "" {
		// Currently frozen: thaw as soon as request is cleared, replaced, or timed out.
		timedOut := time.Since(w.frozenAt) >= w.maxHold
		if req == nil || req.ID != w.id || timedOut {
			if thawErr := n.Host.Thaw(v.Mount); thawErr != nil {
				n.Log.Error(thawErr, "Failed to thaw volume after snapshot", "volumeID", v.VolumeID, "freezeID", w.id)
			}
			if timedOut && req != nil && req.ID == w.id {
				_ = os.Remove(reqPath)
			}
			_ = os.Remove(ackPath)
			w.id = ""
			w.activePath = ""
		} else {
			return
		}
	}

	if req == nil || req.ID == w.lastSeenID {
		return
	}
	w.lastSeenID = req.ID

	maxHold := time.Duration(req.DurationMs) * time.Millisecond
	if maxHold <= 0 || maxHold > 5*time.Minute {
		maxHold = DefaultFreezeTimeout
	}

	ack := freezeAck{ID: req.ID, Node: n.NodeID}
	if freezeErr := n.Host.Freeze(v.Mount); freezeErr != nil {
		// EBUSY means another agent already holds FIFREEZE; it may thaw at
		// any moment, so report failure instead of borrowing its freeze.
		ack.Error = freezeErr.Error()
		if errors.Is(freezeErr, syscall.EBUSY) {
			ack.Error = "filesystem is already frozen by another agent"
		}
		n.Log.Error(freezeErr, "Failed to freeze volume for live snapshot", "volumeID", v.VolumeID, "freezeID", req.ID)
	} else {
		w.id = req.ID
		w.activePath = reqPath
		w.frozenAt = time.Now()
		w.maxHold = maxHold
	}
	if b, mErr := json.Marshal(ack); mErr == nil {
		_ = writeFileAtomic(ackPath, b)
	}
}

// thawActive ensures any active freeze held by this watcher is released when
// the heartbeat stops (e.g. during volume unpublish).
func (n *NodeServer) thawActive(v *nodeVolume, w *freezeWatcher) {
	if w.id == "" {
		return
	}
	if err := n.Host.Thaw(v.Mount); err != nil {
		n.Log.Error(err, "Failed to thaw volume on shutdown", "volumeID", v.VolumeID, "freezeID", w.id)
	}
	ackPath := w.ackPath
	if ackPath == "" {
		ackPath = freezeAckPath(filepath.Dir(v.Lease))
	}
	_ = os.Remove(ackPath)
	w.id = ""
}
