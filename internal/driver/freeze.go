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

type freezeRequest struct {
	ID         string `json:"id"`
	DurationMs int64  `json:"durationMs"`
}

type freezeAck struct {
	ID            string `json:"id"`
	Node          string `json:"node"`
	AlreadyFrozen bool   `json:"alreadyFrozen,omitempty"`
	Error         string `json:"error,omitempty"`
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

// withLiveFreeze asks the node holding a live read-write volume to FIFREEZE
// its private mount before fn runs, and always cleans up the request file
// afterward so the node immediately calls FITHAW.
//
// Returns frozen=true when the node acknowledged the freeze. If the wait
// window expires without a node response (e.g. an older node plugin), fn still
// runs and frozen=false is returned so callers can log the fallback.
func (c *ControllerServer) withLiveFreeze(ctx context.Context, pool Pool, volName string, fn func() error) (frozen bool, err error) {
	return c.withLiveFreezeCtx(ctx, pool, volName, func(context.Context) error {
		return fn()
	})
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
	reqPath := freezeReqPath(volDir)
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

func waitForFreezeAck(ctx context.Context, ackPath, reqID string, wait time.Duration) (frozen, nodeManaged bool, err error) {
	deadline := time.Now().Add(wait)
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()

	for {
		ack, readErr := readFreezeAck(ackPath)
		if readErr == nil && ack != nil && ack.ID == reqID {
			if ack.Error != "" {
				return false, false, fmt.Errorf("node %s failed to freeze volume: %s", ack.Node, ack.Error)
			}
			return true, !ack.AlreadyFrozen, nil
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
	reqPath    string
	ackPath    string
	buf        [512]byte
}

// pollFreeze runs on each freeze-poll tick of a read-write volume's heartbeat
// goroutine. It freezes v.Mount when a new freeze.req appears and always thaws
// once the request disappears, changes ID, or reaches its safety timeout.
func (n *NodeServer) pollFreeze(v *nodeVolume, w *freezeWatcher) {
	if w.reqPath == "" {
		volDir := filepath.Dir(v.Lease)
		w.reqPath = freezeReqPath(volDir)
		w.ackPath = freezeAckPath(volDir)
	}
	reqPath := w.reqPath
	ackPath := w.ackPath

	req, err := readFreezeReqBuf(reqPath, w.buf[:])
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
		if errors.Is(freezeErr, syscall.EBUSY) {
			// An external caller already holds FIFREEZE on the mount;
			// acknowledge frozen without taking ownership of FITHAW.
			ack.AlreadyFrozen = true
			n.Log.Info("Volume already frozen externally; skipping node-managed thaw", "volumeID", v.VolumeID, "freezeID", req.ID)
		} else {
			ack.Error = freezeErr.Error()
			n.Log.Error(freezeErr, "Failed to freeze volume for live snapshot", "volumeID", v.VolumeID, "freezeID", req.ID)
		}
	} else {
		w.id = req.ID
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
