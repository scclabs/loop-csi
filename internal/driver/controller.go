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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// volumeMeta is volume.json.
type volumeMeta struct {
	Name           string    `json:"name"`
	Pool           string    `json:"pool"`
	CapacityBytes  int64     `json:"capacityBytes"`
	Created        time.Time `json:"created"`
	SourceSnapshot string    `json:"sourceSnapshot,omitempty"`
	SourceVolume   string    `json:"sourceVolume,omitempty"`
	CopyMethod     string    `json:"copyMethod,omitempty"`
}

// snapshotMeta is meta.json of a file snapshot.
type snapshotMeta struct {
	Name         string    `json:"name"`
	SourceVolume string    `json:"sourceVolume"`
	SizeBytes    int64     `json:"sizeBytes"`
	Created      time.Time `json:"created"`
	CopyMethod   string    `json:"copyMethod"`
}

// ControllerServer implements the CSI controller service. It runs as a
// single replica next to csi-provisioner, csi-resizer and csi-snapshotter,
// with every pool mounted at the same path as on the nodes.
type ControllerServer struct {
	csi.UnimplementedControllerServer

	Pools         Pools
	Runner        Runner
	LeaseTTL      time.Duration
	FreezeTimeout time.Duration
	FreezeWait    time.Duration
	Log           logr.Logger
	Now           func() time.Time
	// AllowUnsharedPools skips the check that pools are on a shared
	// filesystem (tests and single-node clusters only).
	AllowUnsharedPools bool

	volLock stripedMutex
}

func snapLockKey(sid SnapshotID) string { return "snap:" + sid.String() }

func (c *ControllerServer) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *ControllerServer) runner() Runner {
	if c.Runner == nil {
		return ExecRunner{}
	}
	return c.Runner
}

func (c *ControllerServer) leaseTTL() time.Duration {
	if c.LeaseTTL == 0 {
		return DefaultLeaseTTL
	}
	return c.LeaseTTL
}

// ControllerGetCapabilities advertises provisioning, snapshots, clones and
// expansion. Publish is not needed: attachRequired is false and the node
// enforces single-writer with locks.
func (c *ControllerServer) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	caps := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
	}
	out := make([]*csi.ControllerServiceCapability, 0, len(caps))
	for _, t := range caps {
		out = append(out, &csi.ControllerServiceCapability{Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: t}}})
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: out}, nil
}

// pool resolves a pool name and checks that its shared filesystem is
// mounted.
func (c *ControllerServer) pool(name string, code codes.Code) (Pool, error) {
	p, err := c.Pools.Resolve(name)
	if err != nil {
		return Pool{}, status.Error(code, err.Error())
	}
	if err := CheckPool(p, c.AllowUnsharedPools); err != nil {
		return Pool{}, status.Error(codes.FailedPrecondition, err.Error())
	}
	return p, nil
}

// volumeUse says who is using a volume's image.
type volumeUse struct {
	// why is empty when nobody uses the image.
	why string
	// writer is set when the image may change underneath a copy: a
	// read-write mount (exclusive lock) or a fresh lease.
	writer bool
}

// inUse reports who holds a volume: a lock on its image (a read-write mount,
// or a read-only mount or raw reader) or a fresh lease. Deleting needs the
// volume unused; cloning and copying only need it free of writers.
func (c *ControllerServer) inUse(p Pool, name string) (volumeUse, error) {
	held, exclusive, err := probeLock(imagePath(p, name))
	if errors.Is(err, os.ErrNotExist) {
		return volumeUse{}, nil
	}
	if err != nil {
		return volumeUse{}, err
	}
	if held && exclusive {
		return volumeUse{why: "mounted read-write", writer: true}, nil
	}
	l, err := readLease(leasePath(p, name))
	if err != nil {
		return volumeUse{}, err
	}
	if l != nil && l.Fresh(c.now(), c.leaseTTL()) {
		return volumeUse{why: "leased by node " + l.Node, writer: true}, nil
	}
	if held {
		return volumeUse{why: "published read-only (ro mount or raw reader)"}, nil
	}
	return volumeUse{}, nil
}

type parsedContentSource struct {
	rawSnap string
	rawVol  string
	snapID  SnapshotID
	volID   VolumeID
}

func parseContentSource(src *csi.VolumeContentSource) (parsedContentSource, error) {
	var out parsedContentSource
	if s := src.GetSnapshot(); s != nil && s.GetSnapshotId() != "" {
		out.rawSnap = s.GetSnapshotId()
		sid, err := ParseSnapshotID(out.rawSnap)
		if err != nil {
			return out, status.Error(codes.NotFound, err.Error())
		}
		out.snapID = sid
	}
	if v := src.GetVolume(); v != nil && v.GetVolumeId() != "" {
		out.rawVol = v.GetVolumeId()
		vid, err := ParseVolumeID(out.rawVol)
		if err != nil {
			return out, status.Error(codes.NotFound, err.Error())
		}
		out.volID = vid
	}
	return out, nil
}

func (c *ControllerServer) lockVolumeOp(id VolumeID, src parsedContentSource) func() {
	switch {
	case src.rawSnap != "":
		i1, i2, two := c.volLock.lock2(id.String(), snapLockKey(src.snapID))
		return func() { c.volLock.unlock2(i1, i2, two) }
	case src.rawVol != "":
		i1, i2, two := c.volLock.lock2(id.String(), src.volID.String())
		return func() { c.volLock.unlock2(i1, i2, two) }
	default:
		tok := c.volLock.lock(id.String())
		return func() { c.volLock.unlock(tok) }
	}
}

func (c *ControllerServer) checkExistingVolume(id VolumeID, pool Pool, params VolumeParams, req *csi.CreateVolumeRequest, meta volumeMeta) (*csi.CreateVolumeResponse, bool, error) {
	existing, err := readJSON[volumeMeta](volumeMetaPath(pool, id.Name))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, status.Error(codes.Internal, err.Error())
	}
	if existing.SourceSnapshot != meta.SourceSnapshot || existing.SourceVolume != meta.SourceVolume {
		return nil, true, status.Errorf(codes.AlreadyExists, "volume %s exists with a different content source", id)
	}
	img := imagePath(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		return nil, true, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(img)
	if err != nil {
		return nil, true, status.Error(codes.Internal, err.Error())
	}
	required, limit := req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes()
	if st.Size() < required || (limit > 0 && st.Size() > limit) {
		return nil, true, status.Errorf(codes.AlreadyExists,
			"volume %s exists with %d bytes, outside the requested range [%d, %d]", id, st.Size(), required, limit)
	}
	resp, err := c.volumeResponse(id, pool, params, req.GetVolumeContentSource())
	return resp, true, err
}

// CreateVolume creates an empty image or copies a snapshot or volume.
func (c *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if err := ValidateName(name); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume_capabilities is required")
	}
	for _, vc := range req.GetVolumeCapabilities() {
		if err := validateCapability(vc); err != nil {
			return nil, err
		}
	}
	params, err := ParseVolumeParams(req.GetParameters())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	pool, err := c.pool(params.Pool, codes.InvalidArgument)
	if err != nil {
		return nil, err
	}
	params.Pool = pool.Name
	size, err := RoundSize(req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes())
	if err != nil {
		return nil, status.Error(codes.OutOfRange, err.Error())
	}
	id := VolumeID{Pool: pool.Name, Name: name}
	if len(id.String()) > maxIDLength {
		return nil, status.Errorf(codes.InvalidArgument, "volume id %q is longer than %d bytes", id, maxIDLength)
	}

	parsedSrc, err := parseContentSource(req.GetVolumeContentSource())
	if err != nil {
		return nil, err
	}
	defer c.lockVolumeOp(id, parsedSrc)()

	log := c.Log.WithValues("volumeID", id.String())
	dir := volumeDir(pool, name)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	meta := volumeMeta{
		Name:           name,
		Pool:           pool.Name,
		Created:        c.now().UTC(),
		SourceSnapshot: parsedSrc.rawSnap,
		SourceVolume:   parsedSrc.rawVol,
	}
	if resp, found, err := c.checkExistingVolume(id, pool, params, req, meta); err != nil || found {
		return resp, err
	}

	createdDir, err := ensureVolumeDir(dir)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	cleanupOnErr := func() {
		if createdDir {
			_ = os.RemoveAll(dir)
		}
	}
	img := imagePath(pool, name)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := c.populateVolumeImage(ctx, img, size, params.MMP, parsedSrc, &meta); err != nil {
		cleanupOnErr()
		return nil, err
	}
	st, err := os.Lstat(img)
	if err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	meta.CapacityBytes = st.Size()
	if err := writeJSON(volumeMetaPath(pool, name), meta); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	log.Info("Created volume", "bytes", meta.CapacityBytes, "sourceSnapshot", meta.SourceSnapshot,
		"sourceVolume", meta.SourceVolume, "copyMethod", meta.CopyMethod)
	return c.volumeResponse(id, pool, params, req.GetVolumeContentSource())
}

func ensureVolumeDir(dir string) (created bool, err error) {
	if _, statErr := os.Lstat(dir); errors.Is(statErr, os.ErrNotExist) {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return false, err
		}
		return true, nil
	} else if statErr != nil {
		return false, statErr
	}
	return false, nil
}

func (c *ControllerServer) populateVolumeImage(ctx context.Context, img string, size int64, mmp bool, src parsedContentSource, meta *volumeMeta) error {
	switch {
	case src.rawSnap != "":
		method, err := c.restoreSnapshot(src.snapID, img, size)
		if err != nil {
			return err
		}
		meta.CopyMethod = string(method)
	case src.rawVol != "":
		method, err := c.cloneVolume(src.volID, img, size)
		if err != nil {
			return err
		}
		meta.CopyMethod = string(method)
	default:
		if err := createImage(ctx, c.runner(), img, size, mmp); err != nil {
			return status.Errorf(codes.Internal, "create image: %v", err)
		}
	}
	return nil
}

func (c *ControllerServer) volumeResponse(id VolumeID, pool Pool, params VolumeParams, src *csi.VolumeContentSource) (*csi.CreateVolumeResponse, error) {
	st, err := os.Lstat(imagePath(pool, id.Name))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{
		VolumeId:      id.String(),
		CapacityBytes: st.Size(),
		VolumeContext: params.Context(),
		ContentSource: src,
	}}, nil
}

func (c *ControllerServer) restoreSnapshot(sid SnapshotID, img string, size int64) (CopyMethod, error) {
	sp, err := c.pool(sid.Pool, codes.NotFound)
	if err != nil {
		return "", err
	}
	srcImg := snapshotImagePath(sp, sid)
	if err := ensurePoolPathSafe(sp.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	return c.copyInto(srcImg, img, size)
}

func (c *ControllerServer) cloneVolume(vid VolumeID, img string, size int64) (CopyMethod, error) {
	vp, err := c.pool(vid.Pool, codes.NotFound)
	if err != nil {
		return "", err
	}
	srcImg := imagePath(vp, vid.Name)
	if err := ensurePoolPathSafe(vp.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	use, err := c.inUse(vp, vid.Name)
	if err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if use.writer {
		return "", status.Errorf(codes.FailedPrecondition,
			"source volume %s is %s; clone a stopped volume or create a snapshot first", vid, use.why)
	}
	return c.copyInto(srcImg, img, size)
}

func (c *ControllerServer) copyInto(srcImg, img string, size int64) (CopyMethod, error) {
	st, err := os.Lstat(srcImg)
	if errors.Is(err, os.ErrNotExist) {
		return "", status.Errorf(codes.NotFound, "source image %s does not exist", srcImg)
	}
	if err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return "", status.Errorf(codes.Internal, "source image %s: %v", srcImg, ErrSymlink)
	}
	if st.Size() > size {
		return "", status.Errorf(codes.OutOfRange, "requested %d bytes is smaller than the source (%d bytes)", size, st.Size())
	}
	method, err := copyImage(srcImg, img, StrategyAuto)
	if err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if err := growImage(img, size); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	return method, nil
}

// DeleteVolume removes the volume directory. It refuses while the image is
// in use or while CephFS snapshots of it exist.
func (c *ControllerServer) DeleteVolume(_ context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		// An ID this driver never issued cannot exist.
		return &csi.DeleteVolumeResponse{}, nil //nolint:nilerr // CSI: deleting an unknown volume succeeds.
	}
	// A pool whose shared filesystem is not mounted would make every volume
	// look deleted already; refuse rather than drop the PV and leak the data.
	pool, err := c.pool(id.Pool, codes.FailedPrecondition)
	if err != nil {
		return nil, err
	}
	tok := c.volLock.lock(id.String())
	defer c.volLock.unlock(tok)
	dir := volumeDir(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return &csi.DeleteVolumeResponse{}, nil
	} else if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	use, err := c.inUse(pool, id.Name)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if use.why != "" {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is %s", id, use.why)
	}
	if snaps := cephSnapshots(dir); len(snaps) > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s still has CephFS snapshots %v", id, snaps)
	}
	if err := os.RemoveAll(dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	c.Log.Info("Deleted volume", "volumeID", id.String())
	return &csi.DeleteVolumeResponse{}, nil
}

// cephSnapshots lists the snapshots taken of dir itself. Entries starting
// with '_' are snapshots of an ancestor directory and are not ours.
func cephSnapshots(dir string) []string {
	entries, err := os.ReadDir(filepath.Join(dir, CephSnapDir))
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "_") {
			out = append(out, e.Name())
		}
	}
	return out
}

// ControllerExpandVolume grows the image file. The node grows the loop
// device and the filesystem.
func (c *ControllerServer) ControllerExpandVolume(_ context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	pool, err := c.pool(id.Pool, codes.NotFound)
	if err != nil {
		return nil, err
	}
	size, err := RoundSize(req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes())
	if err != nil {
		return nil, status.Error(codes.OutOfRange, err.Error())
	}
	tok := c.volLock.lock(id.String())
	defer c.volLock.unlock(tok)
	img := imagePath(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := growImage(img, size); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, "volume %s does not exist", id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(img)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	c.Log.Info("Expanded image", "volumeID", id.String(), "bytes", st.Size())
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: st.Size(), NodeExpansionRequired: true}, nil
}

// ValidateVolumeCapabilities confirms capabilities this driver supports.
func (c *ControllerServer) ValidateVolumeCapabilities(_ context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	pool, err := c.pool(id.Pool, codes.NotFound)
	if err != nil {
		return nil, err
	}
	img := imagePath(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if st, err := os.Lstat(img); err != nil || !st.Mode().IsRegular() {
		return nil, status.Errorf(codes.NotFound, "volume %s does not exist", id)
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume_capabilities is required")
	}
	for _, vc := range req.GetVolumeCapabilities() {
		if err := validateCapability(vc); err != nil {
			return &csi.ValidateVolumeCapabilitiesResponse{Message: err.Error()}, nil //nolint:nilerr // reported in Message per CSI.
		}
	}
	return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeContext:      req.GetVolumeContext(),
		VolumeCapabilities: req.GetVolumeCapabilities(),
		Parameters:         req.GetParameters(),
	}}, nil
}

// CreateSnapshot snapshots a volume synchronously; the snapshot is ready
// when the call returns.
//
// A reflink or a CephFS snapshot is atomic and therefore crash-consistent
// even while the volume is mounted. A copy of a mounted image is not, so it
// is refused unless the VolumeSnapshotClass sets allowLiveCopy. When
// allowLiveCopy is set on a mounted volume, CreateSnapshot coordinates with
// the lease-holding node plugin to run FIFREEZE/FITHAW on the host ext4 mount
// around the copy so workload pods never need CAP_SYS_ADMIN.
func (c *ControllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	name := req.GetName()
	if err := ValidateName(name); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	vid, err := ParseVolumeID(req.GetSourceVolumeId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	pool, err := c.pool(vid.Pool, codes.InvalidArgument)
	if err != nil {
		return nil, err
	}
	sp, err := ParseSnapshotParams(req.GetParameters())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if sp.Strategy == StrategyCephSnapDir {
		return c.createCephSnapshot(pool, vid, name)
	}
	return c.createFileSnapshot(ctx, pool, vid, name, sp)
}

func (c *ControllerServer) verifySourceImage(pool Pool, vid VolumeID) (string, error) {
	srcImg := imagePath(pool, vid.Name)
	if err := ensurePoolPathSafe(pool.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if st, err := os.Lstat(srcImg); err != nil || !st.Mode().IsRegular() {
		return "", status.Errorf(codes.NotFound, "source volume %s does not exist", vid)
	}
	return srcImg, nil
}

func (c *ControllerServer) createCephSnapshot(pool Pool, vid VolumeID, name string) (*csi.CreateSnapshotResponse, error) {
	sid := SnapshotID{Pool: pool.Name, Kind: SnapshotCephDir, Volume: vid.Name, Name: name}
	if len(sid.String()) > maxIDLength {
		return nil, status.Errorf(codes.InvalidArgument, "snapshot id %q is longer than %d bytes", sid, maxIDLength)
	}
	i1, i2, two := c.volLock.lock2(vid.String(), snapLockKey(sid))
	defer c.volLock.unlock2(i1, i2, two)
	if _, err := c.verifySourceImage(pool, vid); err != nil {
		return nil, err
	}
	dir := filepath.Join(volumeDir(pool, vid.Name), CephSnapDir, name)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, status.Errorf(codes.Internal, "create CephFS snapshot %s: %v", dir, err)
	}
	snapImg := filepath.Join(dir, ImageName)
	if err := ensurePoolPathSafe(pool.Path, snapImg); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(snapImg)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "CephFS snapshot %s has no image (is this CephFS with snapshots enabled?): %v", dir, err)
	}
	c.Log.Info("Created CephFS snapshot", "sourceVolumeID", vid.String(), "snapshot", name, "strategy", StrategyCephSnapDir)
	return snapshotResponse(sid, vid, st.Size(), st.ModTime()), nil
}

func (c *ControllerServer) createFileSnapshot(ctx context.Context, pool Pool, vid VolumeID, name string, sp SnapshotParams) (*csi.CreateSnapshotResponse, error) {
	sid := SnapshotID{Pool: pool.Name, Kind: SnapshotFile, Name: name}
	if len(sid.String()) > maxIDLength {
		return nil, status.Errorf(codes.InvalidArgument, "snapshot id %q is longer than %d bytes", sid, maxIDLength)
	}
	i1, i2, two := c.volLock.lock2(vid.String(), snapLockKey(sid))
	defer c.volLock.unlock2(i1, i2, two)

	srcImg, err := c.verifySourceImage(pool, vid)
	if err != nil {
		return nil, err
	}
	log := c.Log.WithValues("sourceVolumeID", vid.String(), "snapshot", name, "strategy", sp.Strategy)

	sdir := filepath.Join(pool.Path, SnapshotsDir, name)
	if err := ensurePoolPathSafe(pool.Path, sdir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	metaPath := filepath.Join(sdir, SnapshotMetaName)
	if m, err := readJSON[snapshotMeta](metaPath); err == nil {
		if m.SourceVolume != vid.String() {
			return nil, status.Errorf(codes.AlreadyExists, "snapshot %s exists for volume %s", name, m.SourceVolume)
		}
		return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, status.Error(codes.Internal, err.Error())
	}

	strategy, use, err := c.resolveSnapshotStrategy(pool, vid, sp)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(sdir, 0o750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	snapImg := filepath.Join(sdir, ImageName)
	method, frozen, err := c.copySnapshotImage(ctx, pool, vid, srcImg, snapImg, strategy, use.writer && sp.AllowLiveCopy, log)
	if err != nil {
		_ = os.RemoveAll(sdir)
		if errors.Is(err, errReflinkUnsupported) && use.writer {
			return nil, status.Errorf(codes.FailedPrecondition,
				"volume %s is %s, the filesystem has no reflink, and %s is not set", vid, use.why, ParamAllowLiveCopy)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(snapImg)
	if err != nil {
		_ = os.RemoveAll(sdir)
		return nil, status.Error(codes.Internal, err.Error())
	}
	m := snapshotMeta{Name: name, SourceVolume: vid.String(), SizeBytes: st.Size(), Created: c.now().UTC(), CopyMethod: string(method)}
	if err := writeJSON(metaPath, m); err != nil {
		_ = os.RemoveAll(sdir)
		return nil, status.Error(codes.Internal, err.Error())
	}
	log.Info("Created snapshot", "copyMethod", method, "bytes", st.Size(), "live", use.writer, "frozen", frozen)
	return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
}

func (c *ControllerServer) resolveSnapshotStrategy(pool Pool, vid VolumeID, sp SnapshotParams) (SnapshotStrategy, volumeUse, error) {
	strategy := sp.Strategy
	use, err := c.inUse(pool, vid.Name)
	if err != nil {
		return "", volumeUse{}, status.Error(codes.Internal, err.Error())
	}
	// Readers cannot tear a copy; only a writer makes a non-atomic copy unsafe.
	if use.writer && !sp.AllowLiveCopy {
		if strategy == StrategyCopy {
			return "", volumeUse{}, status.Errorf(codes.FailedPrecondition,
				"volume %s is %s and a copy would be torn; use reflink/cephfs-snapdir, stop the volume, or set %s with a filesystem freeze",
				vid, use.why, ParamAllowLiveCopy)
		}
		strategy = StrategyReflink // atomic or nothing
	}
	return strategy, use, nil
}

func (c *ControllerServer) copySnapshotImage(ctx context.Context, pool Pool, vid VolumeID, srcImg, snapImg string, strategy SnapshotStrategy, freeze bool, log logr.Logger) (CopyMethod, bool, error) {
	if !freeze {
		method, err := copyImage(srcImg, snapImg, strategy)
		return method, false, err
	}
	var method CopyMethod
	frozen, err := c.withLiveFreeze(ctx, pool, vid.Name, func() error {
		var copyErr error
		method, copyErr = copyImage(srcImg, snapImg, strategy)
		return copyErr
	})
	if err == nil && !frozen {
		log.Info("Live snapshot completed without node freeze acknowledgement; proceeding with allowLiveCopy")
	}
	return method, frozen, err
}

func snapshotResponse(sid SnapshotID, vid VolumeID, size int64, created time.Time) *csi.CreateSnapshotResponse {
	return &csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
		SnapshotId:     sid.String(),
		SourceVolumeId: vid.String(),
		SizeBytes:      size,
		CreationTime:   timestamppb.New(created),
		ReadyToUse:     true,
	}}
}

// DeleteSnapshot removes a file snapshot or a CephFS snapshot.
func (c *ControllerServer) DeleteSnapshot(_ context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	sid, err := ParseSnapshotID(req.GetSnapshotId())
	if err != nil {
		return &csi.DeleteSnapshotResponse{}, nil //nolint:nilerr // CSI: deleting an unknown snapshot succeeds.
	}
	pool, err := c.pool(sid.Pool, codes.FailedPrecondition)
	if err != nil {
		return nil, err
	}
	if sid.Kind == SnapshotCephDir {
		i1, i2, two := c.volLock.lock2(VolumeID{Pool: sid.Pool, Name: sid.Volume}.String(), snapLockKey(sid))
		defer c.volLock.unlock2(i1, i2, two)
		dir := filepath.Join(volumeDir(pool, sid.Volume), CephSnapDir, sid.Name)
		if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.Internal, "remove CephFS snapshot %s: %v", dir, err)
		}
	} else {
		tok := c.volLock.lock(snapLockKey(sid))
		defer c.volLock.unlock(tok)
		sdir := filepath.Join(pool.Path, SnapshotsDir, sid.Name)
		if err := ensurePoolPathSafe(pool.Path, sdir); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := os.RemoveAll(sdir); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	c.Log.Info("Deleted snapshot", "snapshotID", sid.String())
	return &csi.DeleteSnapshotResponse{}, nil
}

func readJSON[T any](path string) (T, error) {
	var v T
	b, err := readFileNoFollow(path)
	if err != nil {
		return v, err
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return v, fmt.Errorf("parse %s: %w", path, err)
	}
	return v, nil
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(b, '\n'))
}
