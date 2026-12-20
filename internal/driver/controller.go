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
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

const (
	condMsgHealthy             = "healthy"
	lockRoleController         = "controller"
	snapResultSuccess          = "success"
	snapResultError            = "error"
	snapResultRefused          = "refused"
	freezeResultOK             = "thawed"
	freezeResultExp            = "expired"
	freezeResultSkip           = "skipped"
	freezeResultErr            = "error"
	errFmtVolumeNotFound       = "volume %s does not exist"
	errMsgNegativeMaxEntries   = "max_entries must not be negative"
	errMsgCapabilitiesRequired = "volume_capabilities is required"
	createLockName             = ".create.lock"
	metaLockName               = ".meta.lock"
)

var topologySegmentTrue = strconv.FormatBool(true)

// volumeMeta is volume.json.
type volumeMeta struct {
	Name           string    `json:"name"`
	Pool           string    `json:"pool"`
	CapacityBytes  int64     `json:"capacityBytes"`
	Created        time.Time `json:"created"`
	SourceSnapshot string    `json:"sourceSnapshot,omitempty"`
	SourceVolume   string    `json:"sourceVolume,omitempty"`
	CopyMethod     string    `json:"copyMethod,omitempty"`
	FSType         FSType    `json:"fsType,omitempty"`
	VolumeMode     VolMode   `json:"volumeMode,omitempty"`
	Encrypted      bool      `json:"encrypted,omitempty"`
	Preallocate    bool      `json:"preallocate,omitempty"`
	// Context is the full volume context returned by CreateVolume. It lets
	// ListVolumes report the real parameters; volumes created before it
	// existed fall back to defaults derived from the fields above.
	Context map[string]string `json:"context,omitempty"`
}

// snapshotMeta is meta.json of a file snapshot.
type snapshotMeta struct {
	Name         string    `json:"name"`
	SourceVolume string    `json:"sourceVolume"`
	SizeBytes    int64     `json:"sizeBytes"`
	Created      time.Time `json:"created"`
	CopyMethod   string    `json:"copyMethod"`
	VolumeMode   VolMode   `json:"volumeMode,omitempty"`
	FSType       FSType    `json:"fsType,omitempty"`
	Encrypted    bool      `json:"encrypted,omitempty"`
}

// ControllerServer implements the CSI controller service. It runs next to
// csi-provisioner, csi-resizer and csi-snapshotter, with every pool mounted at
// the same path as on the nodes.
type ControllerServer struct {
	csi.UnimplementedControllerServer

	DriverName            string
	Pools                 Pools
	Runner                Runner
	LeaseTTL              time.Duration
	FreezeTimeout         time.Duration
	FreezeWait            time.Duration
	EnableTopology        bool
	CopyBandwidthLimit    int64
	PoolReservePercent    int
	OverprovisionRatio    float64
	OrphanCleanupInterval time.Duration
	OrphanMinAge          time.Duration
	// OrphanEphemeralGrace is how long an ephemeral volume must look
	// abandoned before GC deletes it (1h if zero, never if negative).
	OrphanEphemeralGrace time.Duration
	// TrashRetention retains soft-deleted volumes in <pool>/.trash for this
	// duration before background GC permanently removes them (0 disables).
	TrashRetention time.Duration
	// ImageTemplates formats each distinct (filesystem, size, mkfs options)
	// once into <pool>/.templates and clones new empty volumes from it.
	ImageTemplates bool
	Metrics        *Metrics
	Log            logr.Logger
	Now            func() time.Time
	// AllowUnsharedPools skips the check that pools are on a shared
	// filesystem (tests and single-node clusters only).
	AllowUnsharedPools bool

	// IndexTTL bounds how stale the in-memory volume/snapshot name index
	// may be (DefaultIndexTTL when zero).
	IndexTTL time.Duration
	// ProbeCephSnapshots overrides CephFS detection for .snap listing
	// (tests).
	ProbeCephSnapshots func(Pool) bool

	volLock   stripedMutex
	tplLock   stripedMutex
	indexOnce sync.Once
	volIdx    *nameIndex
	snapIdx   *nameIndex
}

func volNameLockKey(name string) string  { return "volname:" + name }
func snapNameLockKey(name string) string { return "snapname:" + name }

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
	if c.LeaseTTL <= 0 {
		return DefaultLeaseTTL
	}
	return c.LeaseTTL
}

// ControllerGetCapabilities advertises provisioning, snapshots, clones,
// capacity, listing, volume condition, modification, and expansion.
func (c *ControllerServer) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	caps := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_GET_CAPACITY,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES,
		csi.ControllerServiceCapability_RPC_VOLUME_CONDITION,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
		csi.ControllerServiceCapability_RPC_MODIFY_VOLUME,
		csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	}
	out := make([]*csi.ControllerServiceCapability, 0, len(caps))
	for _, t := range caps {
		out = append(out, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{Type: t},
			},
		})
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

func (c *ControllerServer) sortedPoolNames() []string {
	names := make([]string, 0, len(c.Pools))
	for name := range c.Pools {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// validateControllerCapability checks a capability for controller RPCs: an
// empty fsType accepts any supported filesystem, a set one must match.
func validateControllerCapability(vc *csi.VolumeCapability, fsType FSType) error {
	return validateVolumeCapability(vc, fsType, false)
}

type capabilitySummary struct {
	hasBlock bool
	hasMount bool
	capFS    FSType
}

func validateControllerCapabilities(caps []*csi.VolumeCapability, expectedFS FSType, paramMode VolMode) (capabilitySummary, error) {
	var res capabilitySummary
	for _, vc := range caps {
		if err := validateControllerCapability(vc, expectedFS); err != nil {
			return res, err
		}
		if vc.GetBlock() != nil {
			res.hasBlock = true
			continue
		}
		if m := vc.GetMount(); m != nil {
			res.hasMount = true
			if m.GetFsType() != "" {
				parsedFS, _ := ParseFSType(m.GetFsType())
				if res.capFS != "" && res.capFS != parsedFS {
					return res, status.Errorf(codes.InvalidArgument,
						"volume_capabilities specify conflicting fsTypes %q and %q", res.capFS, parsedFS)
				}
				res.capFS = parsedFS
			}
		}
	}
	if res.hasBlock && res.hasMount {
		return res, status.Error(codes.InvalidArgument, "volume_capabilities cannot mix block and mount access types")
	}
	if paramMode == VolModeBlock && res.hasMount {
		return res, status.Error(codes.InvalidArgument, "volumeMode=block is incompatible with mount volume capability")
	}
	return res, nil
}

func poolReserveBytes(totalBytes int64, reservePercent int) int64 {
	if totalBytes <= 0 || reservePercent <= 0 {
		return 0
	}
	if reservePercent >= 100 {
		return totalBytes
	}
	pct := int64(reservePercent)
	return (totalBytes/100)*pct + (totalBytes%100)*pct/100
}

func topologyMatchesPool(topos []*csi.Topology, driverName, poolName string) bool {
	key := TopologyKey(driverName, poolName)
	for _, t := range topos {
		if t != nil && t.GetSegments()[key] == topologySegmentTrue {
			return true
		}
	}
	return false
}

// GetCapacity returns available capacity for a pool after applying reserve floor
// and overprovision ratio, returning 0 when the pool is unusable or excluded by
// topology.
func (c *ControllerServer) GetCapacity(_ context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	rawParams := req.GetParameters()
	params, err := ParseVolumeParams(rawParams)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(req.GetVolumeCapabilities()) > 0 {
		expectedFS := params.FSType
		if rawParams[ParamFsType] == "" && rawParams[csiParamFsType] == "" {
			expectedFS = ""
		}
		capRes, err := validateControllerCapabilities(req.GetVolumeCapabilities(), expectedFS, params.VolumeMode)
		if err != nil {
			return nil, err
		}
		if capRes.hasBlock && params.VolumeMode != VolModeBlock && !params.AllowBlockMode {
			return nil, status.Errorf(codes.InvalidArgument,
				"block volume capability requires StorageClass parameter %s=%s or %s=true",
				ParamVolumeMode, VolModeBlock, ParamAllowBlockMode)
		}
	}

	p, err := c.Pools.Resolve(params.Pool)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	zeroResp := &csi.GetCapacityResponse{
		AvailableCapacity: 0,
		MinimumVolumeSize: wrapperspb.Int64(MinVolumeSize),
	}
	if err := CheckPool(p, c.AllowUnsharedPools); err != nil {
		return zeroResp, nil
	}
	if c.EnableTopology && len(req.GetAccessibleTopology().GetSegments()) > 0 {
		if !topologyMatchesPool([]*csi.Topology{req.GetAccessibleTopology()}, c.DriverName, p.Name) {
			return zeroResp, nil
		}
	}

	totalBytes, availBytes, err := statfsCapacity(p.Path)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	reserveBytes := poolReserveBytes(totalBytes, c.PoolReservePercent)
	usableFree := max(availBytes-reserveBytes, 0)

	ratio := c.OverprovisionRatio
	if ratio <= 0 || params.Preallocate {
		// Thick-provisioned (preallocated) volumes reserve full physical blocks
		// via fallocate, so they cannot be overprovisioned beyond free space.
		ratio = 1.0
	}
	available := usableFree
	if ratio != 1.0 {
		scaled := float64(usableFree) * ratio
		switch {
		case math.IsNaN(scaled) || scaled <= 0:
			available = 0
		case scaled >= float64(math.MaxInt64):
			available = math.MaxInt64
		default:
			available = int64(scaled)
		}
	}
	return &csi.GetCapacityResponse{
		AvailableCapacity: available,
		MinimumVolumeSize: wrapperspb.Int64(MinVolumeSize),
	}, nil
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
	vp := pathsOf(p, name)
	held, exclusive, err := probeLock(vp.Image)
	if errors.Is(err, os.ErrNotExist) {
		return volumeUse{}, nil
	}
	if err != nil {
		return volumeUse{}, err
	}
	if held && exclusive {
		return volumeUse{why: "mounted read-write", writer: true}, nil
	}
	l, err := readLease(vp.Lease)
	if err != nil {
		return volumeUse{}, err
	}
	if leaseAliveWithClock(p.Path, l, c.now(), c.leaseTTL(), nil, c.Now == nil) {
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
	if src == nil {
		return out, nil
	}
	if src.GetSnapshot() == nil && src.GetVolume() == nil {
		return out, status.Error(codes.InvalidArgument, "volume_content_source must specify snapshot or volume")
	}
	if s := src.GetSnapshot(); s != nil {
		if s.GetSnapshotId() == "" {
			return out, status.Error(codes.InvalidArgument, "volume_content_source snapshot_id is required")
		}
		out.rawSnap = s.GetSnapshotId()
		sid, err := ParseSnapshotID(out.rawSnap)
		if err != nil {
			return out, status.Error(codes.NotFound, err.Error())
		}
		out.snapID = sid
	}
	if v := src.GetVolume(); v != nil {
		if v.GetVolumeId() == "" {
			return out, status.Error(codes.InvalidArgument, "volume_content_source volume_id is required")
		}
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
		i1, i2, two := c.volLock.lock2(volNameLockKey(id.Name), snapNameLockKey(src.snapID.Name))
		return func() { c.volLock.unlock2(i1, i2, two) }
	case src.rawVol != "":
		i1, i2, two := c.volLock.lock2(volNameLockKey(id.Name), volNameLockKey(src.volID.Name))
		return func() { c.volLock.unlock2(i1, i2, two) }
	default:
		tok := c.volLock.lock(volNameLockKey(id.Name))
		return func() { c.volLock.unlock(tok) }
	}
}

func (c *ControllerServer) checkOtherPoolsForVolume(targetPool, volName string) error {
	for _, pName := range c.sortedPoolNames() {
		if pName == targetPool {
			continue
		}
		other := c.Pools[pName]
		if CheckPool(other, c.AllowUnsharedPools) != nil {
			continue
		}
		dir := volumeDir(other, volName)
		if ensurePoolPathSafe(other.Path, dir) != nil {
			continue
		}
		if _, err := os.Lstat(filepath.Join(dir, VolumeMetaName)); err == nil {
			return status.Errorf(codes.AlreadyExists, "volume %s already exists in pool %s", volName, pName)
		}
		if !isShardedVolumeDir(other, dir) {
			if _, err := os.Lstat(filepath.Join(dir, ImageName)); err == nil {
				return status.Errorf(codes.AlreadyExists, "volume %s already exists in pool %s", volName, pName)
			}
		}
	}
	return nil
}

func isShardedVolumeDir(pool Pool, dir string) bool {
	return filepath.Dir(dir) != filepath.Clean(pool.Path)
}

func isShardedSnapshotDir(pool Pool, dir string) bool {
	return filepath.Dir(dir) != filepath.Join(filepath.Clean(pool.Path), LegacySnapshotsDir)
}

func acquireMetaLock(ctx context.Context, dir string) (*os.File, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	lockPath := filepath.Join(dir, metaLockName)
	f, err := openPoolLockFile(lockPath)
	if err != nil {
		return nil, err
	}
	for {
		err := lockFile(f, true)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, ErrLocked) {
			_ = f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func tryAcquireCreateLock(dir string) (*os.File, error) {
	p := filepath.Join(dir, createLockName)
	f, err := openPoolLockFile(p)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f, true); err != nil {
		_ = f.Close()
		return nil, err
	}
	fInfo, fErr := f.Stat()
	pInfo, pErr := os.Lstat(p)
	if fErr != nil || pErr != nil || !os.SameFile(fInfo, pInfo) {
		_ = f.Close()
		return nil, ErrLocked
	}
	return f, nil
}

// tombstoneUncommittedDir atomically moves an uncommitted directory out of its
// canonical path while createLock is held, closes createLock without unlinking
// the lock file first, and then deletes the tombstone.
func tombstoneUncommittedDir(poolRoot, dir, label string, createLock *os.File) error {
	tomb, err := renameDirToTombstone(poolRoot, dir, label)
	if createLock != nil {
		_ = createLock.Close()
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return os.RemoveAll(tomb)
}

func mapMetaLockError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, err.Error())
}

func probeCreateLock(dir string) (bool, error) {
	held, _, err := probeLock(filepath.Join(dir, createLockName))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return held, err
}

func validateCapabilitiesMountFlagsForFS(caps []*csi.VolumeCapability, fsType FSType) error {
	for _, vc := range caps {
		if m := vc.GetMount(); m != nil {
			if _, err := ValidateMountFlags(string(fsType), m.GetMountFlags()); err != nil {
				return status.Error(codes.InvalidArgument, err.Error())
			}
		}
	}
	return nil
}

func (c *ControllerServer) checkUncommittedOrLegacyVolume(id VolumeID, pool Pool, params VolumeParams, req *csi.CreateVolumeRequest, meta volumeMeta, hasExplicitFS bool) (*csi.CreateVolumeResponse, bool, error) {
	dir := volumeDir(pool, id.Name)
	img := filepath.Join(dir, ImageName)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		return nil, true, status.Error(codes.Internal, err.Error())
	}
	isLegacyDir := !isShardedVolumeDir(pool, dir)
	if !isLegacyDir {
		if _, dErr := os.Lstat(dir); errors.Is(dErr, os.ErrNotExist) {
			return nil, false, nil
		} else if dErr != nil {
			return nil, true, status.Error(codes.Internal, dErr.Error())
		}
		createLock, lErr := tryAcquireCreateLock(dir)
		if lErr != nil {
			if errors.Is(lErr, ErrLocked) {
				return nil, true, status.Errorf(codes.Aborted, "volume %s creation is already in progress on another replica", id)
			}
			if errors.Is(lErr, os.ErrNotExist) {
				return nil, false, nil
			}
			return nil, true, status.Error(codes.Internal, lErr.Error())
		}
		// Re-check volume.json under .create.lock in case another replica
		// committed the volume between our first readJSON and lock acquisition.
		if _, mErr := os.Lstat(filepath.Join(dir, VolumeMetaName)); mErr == nil {
			_ = createLock.Close()
			return c.checkExistingVolumeCommitted(id, pool, req, meta, hasExplicitFS)
		}
		st, err := os.Lstat(img)
		if errors.Is(err, os.ErrNotExist) {
			if rmErr := tombstoneUncommittedDir(pool.Path, dir, "uncommitted-"+id.Name, createLock); rmErr != nil {
				return nil, true, status.Error(codes.Internal, rmErr.Error())
			}
			return nil, false, nil
		}
		if err != nil {
			_ = createLock.Close()
			return nil, true, status.Error(codes.Internal, err.Error())
		}
		use, useErr := c.inUse(pool, id.Name)
		if useErr != nil {
			_ = createLock.Close()
			return nil, true, status.Error(codes.Internal, useErr.Error())
		}
		if use.why == "" {
			if rmErr := tombstoneUncommittedDir(pool.Path, dir, "uncommitted-"+id.Name, createLock); rmErr != nil {
				return nil, true, status.Error(codes.Internal, rmErr.Error())
			}
			return nil, false, nil
		}
		_ = createLock.Close()
		return c.validateLegacyVolumeMatch(id, pool, params, req, meta, img, st)
	}
	st, err := os.Lstat(img)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, status.Error(codes.Internal, err.Error())
	}
	return c.validateLegacyVolumeMatch(id, pool, params, req, meta, img, st)
}

func (c *ControllerServer) validateLegacyVolumeMatch(id VolumeID, pool Pool, params VolumeParams, req *csi.CreateVolumeRequest, meta volumeMeta, img string, st os.FileInfo) (*csi.CreateVolumeResponse, bool, error) {
	if meta.SourceSnapshot != "" || meta.SourceVolume != "" {
		return nil, true, status.Errorf(codes.AlreadyExists, "legacy volume %s exists without content source metadata", id)
	}
	wantMode := normalizeVolMode(meta.VolumeMode)
	detectedFS, fsErr := detectFSType(img)
	switch {
	case fsErr == nil:
		if wantMode == VolModeBlock || meta.Encrypted {
			return nil, true, status.Errorf(codes.AlreadyExists, "legacy volume %s is an unencrypted %s filesystem", id, detectedFS)
		}
		wantFS := meta.FSType
		if wantFS == "" {
			wantFS = FSTypeExt4
		}
		if detectedFS != wantFS {
			return nil, true, status.Errorf(codes.AlreadyExists, "volume %s exists with filesystem %s, requested %s", id, detectedFS, wantFS)
		}
	case !errors.Is(fsErr, errUnrecognizedFS):
		return nil, true, status.Error(codes.Internal, fsErr.Error())
	}
	required, limit := req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes()
	if st.Size() < required || (limit > 0 && st.Size() > limit) {
		return nil, true, status.Errorf(codes.AlreadyExists,
			"volume %s exists with %d bytes, outside the requested range [%d, %d]", id, st.Size(), required, limit)
	}
	resp, err := c.volumeResponse(id, pool, params.Context(), req.GetVolumeContentSource())
	return resp, true, err
}

func (c *ControllerServer) checkExistingVolume(id VolumeID, pool Pool, params VolumeParams, req *csi.CreateVolumeRequest, meta volumeMeta, hasExplicitFS bool) (*csi.CreateVolumeResponse, bool, error) {
	if err := c.checkOtherPoolsForVolume(pool.Name, id.Name); err != nil {
		return nil, true, err
	}
	resp, found, err := c.checkExistingVolumeCommitted(id, pool, req, meta, hasExplicitFS)
	if err != nil || found {
		return resp, found, err
	}
	return c.checkUncommittedOrLegacyVolume(id, pool, params, req, meta, hasExplicitFS)
}

func (c *ControllerServer) checkExistingVolumeCommitted(id VolumeID, pool Pool, req *csi.CreateVolumeRequest, meta volumeMeta, hasExplicitFS bool) (*csi.CreateVolumeResponse, bool, error) {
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
	existingMode := existing.VolumeMode
	if existingMode == "" {
		existingMode = VolModeFilesystem
	}
	wantMode := meta.VolumeMode
	if wantMode == "" {
		wantMode = VolModeFilesystem
	}
	if existingMode != wantMode || existing.Encrypted != meta.Encrypted {
		return nil, true, status.Errorf(codes.AlreadyExists, "volume %s exists with different mode or encryption", id)
	}
	if existingMode != VolModeBlock {
		existingFS := existing.FSType
		if existingFS == "" {
			existingFS = FSTypeExt4
		}
		wantFS := meta.FSType
		if wantFS == "" {
			wantFS = FSTypeExt4
		}
		// When restoring a snapshot or cloning a volume without an explicit fsType
		// in StorageClass/capability, the first call inherited the source's fsType;
		// allow identical CSI idempotency retries to match that persisted fsType.
		fromSource := meta.SourceSnapshot != "" || meta.SourceVolume != ""
		if existingFS != wantFS && (hasExplicitFS || !fromSource) {
			return nil, true, status.Errorf(codes.AlreadyExists, "volume %s exists with filesystem %s, requested %s", id, existingFS, wantFS)
		}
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
	resp, err := c.volumeResponse(id, pool, volumeContextFromMeta(pool, existing), req.GetVolumeContentSource())
	return resp, true, err
}

func (c *ControllerServer) prepareCreateVolume(req *csi.CreateVolumeRequest) (VolumeID, Pool, VolumeParams, int64, bool, error) {
	name := req.GetName()
	if err := ValidateName(name); err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Error(codes.InvalidArgument, errMsgCapabilitiesRequired)
	}
	rawParams := req.GetParameters()
	params, err := ParseVolumeParams(rawParams)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Error(codes.InvalidArgument, err.Error())
	}
	hasExplicitFS := rawParams[ParamFsType] != "" || rawParams[csiParamFsType] != ""
	expectedFS := params.FSType
	if !hasExplicitFS {
		expectedFS = ""
	}
	capRes, err := validateControllerCapabilities(req.GetVolumeCapabilities(), expectedFS, params.VolumeMode)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, err
	}
	if capRes.hasBlock {
		if params.VolumeMode != VolModeBlock && !params.AllowBlockMode {
			return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Errorf(codes.InvalidArgument,
				"block volume capability requires StorageClass parameter %s=%s or %s=true",
				ParamVolumeMode, VolModeBlock, ParamAllowBlockMode)
		}
		params.VolumeMode = VolModeBlock
	}
	if !hasExplicitFS && capRes.capFS != "" {
		hasExplicitFS = true
		if params.FSType == FSTypeExt4 {
			params.FSType = capRes.capFS
		}
	}
	if params.VolumeMode != VolModeBlock && (req.GetVolumeContentSource() == nil || hasExplicitFS) {
		if err := validateCapabilitiesMountFlagsForFS(req.GetVolumeCapabilities(), params.FSType); err != nil {
			return VolumeID{}, Pool{}, VolumeParams{}, 0, false, err
		}
	}

	pool, err := c.pool(params.Pool, codes.InvalidArgument)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, err
	}
	params.Pool = pool.Name
	if c.EnableTopology {
		if reqs := req.GetAccessibilityRequirements().GetRequisite(); len(reqs) > 0 {
			if !topologyMatchesPool(reqs, c.DriverName, pool.Name) {
				return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Errorf(codes.ResourceExhausted,
					"pool %s does not satisfy accessibility requirements", pool.Name)
			}
		}
	}
	reqBytes, limitBytes := req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes()
	if reqBytes < 0 || limitBytes < 0 {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Error(codes.InvalidArgument, "capacity_range must not be negative")
	}
	size, err := RoundSize(reqBytes, limitBytes)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Error(codes.OutOfRange, err.Error())
	}
	id := VolumeID{Pool: pool.Name, Name: name}
	if len(id.String()) > maxIDLength {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, false, status.Errorf(codes.InvalidArgument, "volume id %q is longer than %d bytes", id, maxIDLength)
	}
	return id, pool, params, size, hasExplicitFS, nil
}

func (c *ControllerServer) checkPoolReserve(pool Pool) error {
	return c.checkPoolReserveForBytes(pool, 0)
}

func (c *ControllerServer) checkPoolReserveForBytes(pool Pool, needBytes int64) error {
	if c.PoolReservePercent <= 0 && needBytes <= 0 {
		return nil
	}
	totalBytes, availBytes, err := statfsCapacity(pool.Path)
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	reserveBytes := poolReserveBytes(totalBytes, c.PoolReservePercent)
	if availBytes <= reserveBytes || (needBytes > 0 && availBytes-needBytes < reserveBytes) {
		return status.Errorf(codes.ResourceExhausted,
			"pool %s available space (%d bytes) cannot satisfy request (%d bytes) above reserve floor (%d bytes)",
			pool.Name, availBytes, needBytes, reserveBytes)
	}
	return nil
}

// CreateVolume creates an empty image or copies a snapshot or volume.
func (c *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	id, pool, params, size, hasExplicitFS, err := c.prepareCreateVolume(req)
	if err != nil {
		return nil, err
	}
	parsedSrc, err := parseContentSource(req.GetVolumeContentSource())
	if err != nil {
		return nil, err
	}
	defer c.lockVolumeOp(id, parsedSrc)()

	log := c.Log.WithValues("volumeID", id.String())
	dir := volumeDir(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	meta := volumeMeta{
		Name:           id.Name,
		Pool:           pool.Name,
		Created:        c.now().UTC(),
		SourceSnapshot: parsedSrc.rawSnap,
		SourceVolume:   parsedSrc.rawVol,
		FSType:         params.FSType,
		VolumeMode:     params.VolumeMode,
		Encrypted:      params.Encrypted,
		Preallocate:    params.Preallocate,
		Context:        params.Context(),
	}
	if resp, found, err := c.checkExistingVolume(id, pool, params, req, meta, hasExplicitFS); err != nil || found {
		return resp, err
	}
	needBytes := int64(0)
	if params.Preallocate {
		needBytes = size
	}
	if err := c.checkPoolReserveForBytes(pool, needBytes); err != nil {
		return nil, err
	}

	createdDir, err := ensureVolumeDir(dir, params.ReadOnlyMode == ReadOnlyRaw)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	createLock, lockErr := tryAcquireCreateLock(dir)
	if lockErr != nil {
		if errors.Is(lockErr, ErrLocked) {
			return nil, status.Errorf(codes.Aborted, "volume %s creation is already in progress on another replica", id)
		}
		if createdDir {
			_ = tombstoneUncommittedDir(pool.Path, dir, "create-fail-"+id.Name, nil)
		}
		return nil, status.Error(codes.Internal, lockErr.Error())
	}
	releaseCreateLock := func() {
		if createLock != nil {
			_ = createLock.Close()
			createLock = nil
		}
	}
	metaFile := filepath.Join(dir, VolumeMetaName)
	// Re-check committed volume.json while STILL holding .create.lock in case
	// another HA replica finished right before we acquired it.
	if !createdDir {
		if resp, found, err := c.checkExistingVolumeCommitted(id, pool, req, meta, hasExplicitFS); err != nil || found {
			releaseCreateLock()
			return resp, err
		}
	}
	cleanupOnErr := func() {
		if !createdDir {
			releaseCreateLock()
			return
		}
		// Never remove a directory that another HA replica already committed.
		if _, mErr := os.Lstat(metaFile); mErr == nil {
			releaseCreateLock()
			return
		}
		if use, uErr := c.inUse(pool, id.Name); uErr == nil && use.why != "" {
			releaseCreateLock()
			return
		}
		_ = tombstoneUncommittedDir(pool.Path, dir, "create-abort-"+id.Name, createLock)
		createLock = nil
	}
	img := filepath.Join(dir, ImageName)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	reqBytes := req.GetCapacityRange().GetRequiredBytes()
	limitBytes := req.GetCapacityRange().GetLimitBytes()
	if err := c.populateVolumeImage(ctx, pool, img, size, reqBytes, limitBytes, req.GetVolumeCapabilities(), &params, hasExplicitFS, parsedSrc, &meta); err != nil {
		cleanupOnErr()
		return nil, err
	}
	meta.FSType = params.FSType
	meta.Context = params.Context()
	st, err := os.Lstat(img)
	if err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	meta.CapacityBytes = st.Size()
	if params.ReadOnlyMode == ReadOnlyRaw {
		// Raw readers are unprivileged and read disk.img directly.
		if err := os.Chmod(img, 0o644); err != nil {
			cleanupOnErr()
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	if err := writeJSON(metaFile, meta); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	_ = os.Remove(filepath.Join(dir, createLockName))
	releaseCreateLock()
	c.volumeIndex().add(pool.Name, id.Name)
	log.Info("Created volume", "bytes", meta.CapacityBytes, "fsType", meta.FSType, "volumeMode", meta.VolumeMode,
		"encrypted", meta.Encrypted, "sourceSnapshot", meta.SourceSnapshot, "sourceVolume", meta.SourceVolume, "copyMethod", meta.CopyMethod)
	return c.volumeResponse(id, pool, meta.Context, req.GetVolumeContentSource())
}

// ensureVolumeDir creates a volume directory. Volume directories are private
// (0700) except for readOnlyMode=raw volumes, whose directory is bind-mounted
// into unprivileged readers and therefore world-traversable (0755).
func ensureVolumeDir(dir string, raw bool) (created bool, err error) {
	if _, statErr := os.Lstat(dir); errors.Is(statErr, os.ErrNotExist) {
		if err := mkdirShardParents(dir); err != nil {
			return false, err
		}
		mode := os.FileMode(0o700)
		if raw {
			mode = 0o755
		}
		if err := os.Mkdir(dir, mode); err != nil {
			if errors.Is(err, os.ErrExist) {
				return false, nil
			}
			return false, err
		}
		// Mkdir is subject to the umask; set the intended mode exactly.
		if err := os.Chmod(dir, mode); err != nil {
			return true, err
		}
		return true, nil
	} else if statErr != nil {
		return false, statErr
	}
	return false, nil
}

func (c *ControllerServer) populateVolumeImage(ctx context.Context, dstPool Pool, img string, size, reqBytes, limitBytes int64, caps []*csi.VolumeCapability, params *VolumeParams, hasExplicitFS bool, src parsedContentSource, meta *volumeMeta) error {
	switch {
	case src.rawSnap != "":
		method, err := c.restoreSnapshot(ctx, dstPool, src.snapID, img, size, reqBytes, limitBytes, caps, params, hasExplicitFS)
		if err != nil {
			return err
		}
		meta.CopyMethod = string(method)
	case src.rawVol != "":
		method, err := c.cloneVolume(ctx, dstPool, src.volID, img, size, reqBytes, limitBytes, caps, params, hasExplicitFS)
		if err != nil {
			return err
		}
		meta.CopyMethod = string(method)
	default:
		opts := CreateImageOptions{
			StagingDir:        c.stagingFor(img),
			Size:              size,
			FSType:            params.FSType,
			MMP:               params.MMP,
			BytesPerInode:     params.BytesPerInode,
			ReservedBlocksPct: params.ReservedBlocksPct,
			SkipFormat:        params.VolumeMode == VolModeBlock || params.Encrypted,
			Preallocate:       params.Preallocate,
		}
		if c.ImageTemplates && !opts.SkipFormat && !opts.Preallocate {
			err := c.createFromTemplate(ctx, img, opts)
			if err == nil {
				meta.CopyMethod = string(CopyTemplate)
				return nil
			}
			if ctx.Err() != nil {
				return mapCopyError(ctx.Err(), false)
			}
			c.Log.V(1).Info("Template clone failed; formatting directly", "image", img, "err", err.Error())
		}
		err := createImageWithOptions(ctx, c.runner(), img, opts)
		if err != nil {
			return status.Errorf(codes.Internal, "create image: %v", err)
		}
		return nil
	}

	if params.VolumeMode != VolModeBlock && params.Encrypted {
		// The controller never holds LUKS2 passphrases; mark cloned/restored
		// encrypted filesystem volumes so the node regenerates an XFS UUID on
		// first read-write publish after unlocking dm-crypt, and record that
		// the inner filesystem is already initialized (preventing destructive
		// reformatting if a superblock is ever damaged).
		marker := filepath.Join(filepath.Dir(img), UUIDPendingName)
		if err := writeFileAtomic(marker, nil); err != nil {
			return status.Errorf(codes.Internal, "mark encrypted uuid pending: %v", err)
		}
		initMarker := filepath.Join(filepath.Dir(img), FSInitMarkerName)
		if err := writeFileAtomic(initMarker, nil); err != nil {
			return status.Errorf(codes.Internal, "mark encrypted fs initialized: %v", err)
		}
		return nil
	}
	if params.VolumeMode != VolModeBlock && !params.Encrypted {
		detectedFS, err := detectFSType(img)
		if err == nil {
			if uuidErr := regenerateFSUUID(ctx, c.runner(), img, detectedFS); uuidErr != nil {
				if ctx.Err() != nil {
					return mapCopyError(ctx.Err(), false)
				}
				if detectedFS == FSTypeXFS && errors.Is(uuidErr, errUUIDUnchanged) {
					// The copy carries an unreplayed log; the node replays it
					// and changes the UUID on the first read-write publish.
					marker := filepath.Join(filepath.Dir(img), UUIDPendingName)
					if err := writeFileAtomic(marker, nil); err != nil {
						return status.Errorf(codes.Internal, "mark xfs uuid pending: %v", err)
					}
					c.Log.Info("XFS image has a dirty log; deferring UUID regeneration to the node", "image", img)
					return nil
				}
				// Legacy ext4 images formatted without metadata_csum_seed fail tune2fs -U random
				// once mounted (s_mtime > s_lastcheck); ext4 permits duplicate UUIDs across mounts.
				if detectedFS == FSTypeExt4 && strings.Contains(uuidErr.Error(), "e2fsck -f") {
					c.Log.Info("Skipping ext4 UUID regeneration on legacy image without metadata_csum_seed", "image", img, "err", uuidErr)
					return nil
				}
				return status.Errorf(codes.Internal, "regenerate filesystem uuid: %v", uuidErr)
			}
		} else if !errors.Is(err, errUnrecognizedFS) {
			return status.Errorf(codes.Internal, "detect filesystem type: %v", err)
		}
	}
	return nil
}

func (c *ControllerServer) volumeResponse(id VolumeID, pool Pool, volCtx map[string]string, src *csi.VolumeContentSource) (*csi.CreateVolumeResponse, error) {
	st, err := os.Lstat(imagePath(pool, id.Name))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	vol := &csi.Volume{
		VolumeId:      id.String(),
		CapacityBytes: st.Size(),
		VolumeContext: maps.Clone(volCtx),
		ContentSource: src,
	}
	if c.EnableTopology {
		vol.AccessibleTopology = []*csi.Topology{
			{Segments: map[string]string{TopologyKey(c.DriverName, pool.Name): topologySegmentTrue}},
		}
	}
	return &csi.CreateVolumeResponse{Volume: vol}, nil
}

func validateCopySource(srcImg string, size, reqBytes, limitBytes int64) (int64, error) {
	st, err := os.Lstat(srcImg)
	if errors.Is(err, os.ErrNotExist) {
		return 0, status.Errorf(codes.NotFound, "source image %s does not exist", srcImg)
	}
	if err != nil {
		return 0, status.Error(codes.Internal, err.Error())
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return 0, status.Errorf(codes.Internal, "source image %s: %v", srcImg, ErrSymlink)
	}
	if reqBytes == 0 {
		inferred, rErr := RoundSize(st.Size(), limitBytes)
		if rErr != nil {
			return 0, status.Error(codes.OutOfRange, rErr.Error())
		}
		return inferred, nil
	}
	if st.Size() > size {
		return 0, status.Errorf(codes.OutOfRange, "requested %d bytes is smaller than the source (%d bytes)", size, st.Size())
	}
	return size, nil
}

func mapCopyError(err error, live bool) error {
	switch {
	case errors.Is(err, ErrFreezeExpired), errors.Is(err, ErrFreezeFailed), errors.Is(err, ErrFreezeTimeout):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, errReflinkUnsupported) && live:
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func (c *ControllerServer) observeFreezeResult(frozen bool, err error, dur time.Duration) {
	switch {
	case errors.Is(err, ErrFreezeExpired):
		c.Metrics.ObserveFreeze(freezeResultExp, dur)
	case err != nil:
		c.Metrics.ObserveFreeze(freezeResultErr, dur)
	case frozen:
		c.Metrics.ObserveFreeze(freezeResultOK, dur)
	default:
		c.Metrics.ObserveFreeze(freezeResultSkip, dur)
	}
}

func normalizeVolMode(m VolMode) VolMode {
	if m == "" {
		return VolModeFilesystem
	}
	return m
}

// validateContentSourceCompatibility forbids Block <-> Filesystem,
// Unencrypted <-> Encrypted, and ext4 <-> xfs transitions when cloning a volume
// or restoring a snapshot. Allowing a raw Block image (untrusted tenant bytes)
// to be promoted to a host-mounted Filesystem volume would expose host kernel
// mount(2) and root e2fsck/xfs_repair to crafted superblocks.
func validateContentSourceCompatibility(srcMode VolMode, srcEncrypted bool, srcFS FSType, dstParams *VolumeParams, hasExplicitFS bool, kind, srcID string) error {
	sm := normalizeVolMode(srcMode)
	dm := normalizeVolMode(dstParams.VolumeMode)
	if sm != dm {
		return status.Errorf(codes.InvalidArgument,
			"cannot create %s volume from %s %s (%s): cross-mode Block <-> Filesystem transition is not allowed",
			dm, kind, srcID, sm)
	}
	if srcEncrypted != dstParams.Encrypted {
		return status.Errorf(codes.InvalidArgument,
			"cannot create encrypted=%v volume from %s %s (encrypted=%v): cross-encryption transition is not allowed",
			dstParams.Encrypted, kind, srcID, srcEncrypted)
	}
	if sm == VolModeFilesystem && srcFS != "" {
		if hasExplicitFS && dstParams.FSType != srcFS {
			return status.Errorf(codes.InvalidArgument,
				"cannot create %s volume from %s %s (%s): cross-filesystem transition is not allowed",
				dstParams.FSType, kind, srcID, srcFS)
		}
		if !hasExplicitFS {
			dstParams.FSType = srcFS
		}
	}
	return nil
}

func resolveSourceFS(srcImg string, mode VolMode, encrypted bool, recorded FSType) FSType {
	if normalizeVolMode(mode) == VolModeBlock || encrypted {
		return recorded
	}
	if detected, err := detectFSType(srcImg); err == nil {
		return detected
	}
	return recorded
}

func (c *ControllerServer) verifyNoLiveWriterLease(p Pool, volName string) error {
	l, err := readLease(leasePath(p, volName))
	if err != nil {
		return err
	}
	if leaseAliveWithClock(p.Path, l, c.now(), c.leaseTTL(), nil, c.Now == nil) {
		return ErrLocked
	}
	return nil
}

func (c *ControllerServer) restoreSnapshot(ctx context.Context, dstPool Pool, sid SnapshotID, img string, size, reqBytes, limitBytes int64, caps []*csi.VolumeCapability, params *VolumeParams, hasExplicitFS bool) (CopyMethod, error) {
	sp, err := c.pool(sid.Pool, codes.NotFound)
	if err != nil {
		return "", err
	}
	srcImg := snapshotImagePath(sp, sid)
	if err := ensurePoolPathSafe(sp.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	initialSize := size
	size, err = validateCopySource(srcImg, size, reqBytes, limitBytes)
	if err != nil {
		return "", err
	}
	if params.Preallocate && size > initialSize {
		if err := c.checkPoolReserveForBytes(dstPool, size); err != nil {
			return "", err
		}
	}
	switch sid.Kind {
	case SnapshotFile:
		sdir := fileSnapshotDir(sp, sid.Name)
		metaPath := filepath.Join(sdir, SnapshotMetaName)
		if sm, mErr := readJSON[snapshotMeta](metaPath); mErr == nil {
			srcFS := resolveSourceFS(srcImg, sm.VolumeMode, sm.Encrypted, sm.FSType)
			if err := validateContentSourceCompatibility(sm.VolumeMode, sm.Encrypted, srcFS, params, hasExplicitFS, "snapshot", sid.String()); err != nil {
				return "", err
			}
		} else if errors.Is(mErr, os.ErrNotExist) {
			if isShardedSnapshotDir(sp, sdir) {
				return "", status.Errorf(codes.NotFound, "source snapshot %s metadata does not exist", sid)
			}
			srcFS := resolveSourceFS(srcImg, VolModeFilesystem, false, "")
			if err := validateContentSourceCompatibility(VolModeFilesystem, false, srcFS, params, hasExplicitFS, "snapshot", sid.String()); err != nil {
				return "", err
			}
		} else {
			return "", status.Error(codes.Internal, mErr.Error())
		}
	case SnapshotCephDir:
		vdir := volumeDir(sp, sid.Volume)
		metaPath := filepath.Join(filepath.Dir(srcImg), VolumeMetaName)
		if vm, mErr := readJSON[volumeMeta](metaPath); mErr == nil {
			srcFS := resolveSourceFS(srcImg, vm.VolumeMode, vm.Encrypted, vm.FSType)
			if err := validateContentSourceCompatibility(vm.VolumeMode, vm.Encrypted, srcFS, params, hasExplicitFS, "snapshot", sid.String()); err != nil {
				return "", err
			}
		} else if errors.Is(mErr, os.ErrNotExist) {
			if isShardedVolumeDir(sp, vdir) {
				return "", status.Errorf(codes.NotFound, "source snapshot %s metadata does not exist", sid)
			}
			srcFS := resolveSourceFS(srcImg, VolModeFilesystem, false, "")
			if err := validateContentSourceCompatibility(VolModeFilesystem, false, srcFS, params, hasExplicitFS, "snapshot", sid.String()); err != nil {
				return "", err
			}
		} else {
			return "", status.Error(codes.Internal, mErr.Error())
		}
	}
	if params.VolumeMode != VolModeBlock {
		if err := validateCapabilitiesMountFlagsForFS(caps, params.FSType); err != nil {
			return "", err
		}
	}
	start := time.Now()
	var method CopyMethod
	if sid.Kind == SnapshotFile {
		// Hold a shared OFD lock on the snapshot image while copying so a
		// concurrent DeleteSnapshot on another HA replica cannot remove it.
		method, err = copyImageLocked(ctx, srcImg, img, c.stagingFor(img), StrategyAuto, c.CopyBandwidthLimit, nil)
	} else {
		method, err = copyImageWithContext(ctx, srcImg, img, c.stagingFor(img), StrategyAuto, c.CopyBandwidthLimit)
	}
	if err != nil {
		c.Metrics.ObserveSnapshot(string(StrategyAuto), false, snapResultError, time.Since(start))
		return "", mapCopyError(err, false)
	}
	if err := growImageWithPrealloc(img, size, params.Preallocate); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	c.Metrics.ObserveSnapshot(string(method), false, snapResultSuccess, time.Since(start))
	return method, nil
}

func (c *ControllerServer) validateCloneSourceMeta(vp Pool, vid VolumeID, srcImg string, caps []*csi.VolumeCapability, params *VolumeParams, hasExplicitFS bool) (VolMode, error) {
	srcVolMode := VolModeFilesystem
	if vm, mErr := readJSON[volumeMeta](volumeMetaPath(vp, vid.Name)); mErr == nil {
		srcVolMode = normalizeVolMode(vm.VolumeMode)
		srcFS := resolveSourceFS(srcImg, vm.VolumeMode, vm.Encrypted, vm.FSType)
		if err := validateContentSourceCompatibility(vm.VolumeMode, vm.Encrypted, srcFS, params, hasExplicitFS, "volume", vid.String()); err != nil {
			return "", err
		}
	} else if errors.Is(mErr, os.ErrNotExist) {
		if isShardedVolumeDir(vp, volumeDir(vp, vid.Name)) {
			return "", status.Errorf(codes.NotFound, "source volume %s metadata does not exist", vid)
		}
		srcFS := resolveSourceFS(srcImg, VolModeFilesystem, false, "")
		if err := validateContentSourceCompatibility(VolModeFilesystem, false, srcFS, params, hasExplicitFS, "volume", vid.String()); err != nil {
			return "", err
		}
	} else {
		return "", status.Error(codes.Internal, mErr.Error())
	}
	if params.VolumeMode != VolModeBlock {
		if err := validateCapabilitiesMountFlagsForFS(caps, params.FSType); err != nil {
			return "", err
		}
	}
	return srcVolMode, nil
}

func (c *ControllerServer) cloneVolume(ctx context.Context, dstPool Pool, vid VolumeID, img string, size, reqBytes, limitBytes int64, caps []*csi.VolumeCapability, params *VolumeParams, hasExplicitFS bool) (CopyMethod, error) {
	vp, err := c.pool(vid.Pool, codes.NotFound)
	if err != nil {
		return "", err
	}
	srcImg := imagePath(vp, vid.Name)
	if err := ensurePoolPathSafe(vp.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	initialSize := size
	size, err = validateCopySource(srcImg, size, reqBytes, limitBytes)
	if err != nil {
		return "", err
	}
	if params.Preallocate && size > initialSize {
		if err := c.checkPoolReserveForBytes(dstPool, size); err != nil {
			return "", err
		}
	}
	srcVolMode, err := c.validateCloneSourceMeta(vp, vid, srcImg, caps, params, hasExplicitFS)
	if err != nil {
		return "", err
	}
	use, err := c.inUse(vp, vid.Name)
	if err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	strategy := params.CloneStrategy
	if strategy == "" {
		strategy = StrategyAuto
	}
	start := time.Now()

	var method CopyMethod
	switch {
	case !use.writer:
		method, err = copyImageLocked(ctx, srcImg, img, c.stagingFor(img), strategy, c.CopyBandwidthLimit, func() error {
			return c.verifyNoLiveWriterLease(vp, vid.Name)
		})
		if err != nil {
			if errors.Is(err, ErrLocked) {
				c.Metrics.IncLockConflict(lockRoleController)
				c.Metrics.ObserveSnapshot(string(strategy), true, snapResultRefused, time.Since(start))
				return "", status.Errorf(codes.FailedPrecondition,
					"source volume %s became active read-write during clone; retry or set %s", vid, ParamAllowLiveClone)
			}
			c.Metrics.ObserveSnapshot(string(strategy), false, snapResultError, time.Since(start))
			return "", mapCopyError(err, false)
		}
	case !params.AllowLiveClone:
		if strategy == StrategyCopy {
			c.Metrics.IncLockConflict(lockRoleController)
			c.Metrics.ObserveSnapshot(string(strategy), true, snapResultRefused, time.Since(start))
			return "", status.Errorf(codes.FailedPrecondition,
				"source volume %s is %s; clone a stopped volume, use reflink, set %s, or create a snapshot first", vid, use.why, ParamAllowLiveClone)
		}
		method, err = copyImageWithContext(ctx, srcImg, img, c.stagingFor(img), StrategyReflink, c.CopyBandwidthLimit)
		if err != nil {
			if errors.Is(err, errReflinkUnsupported) {
				c.Metrics.IncLockConflict(lockRoleController)
				c.Metrics.ObserveSnapshot(string(StrategyReflink), true, snapResultRefused, time.Since(start))
				return "", status.Errorf(codes.FailedPrecondition,
					"source volume %s is %s and the filesystem has no reflink; stop the volume, set %s, or create a snapshot first", vid, use.why, ParamAllowLiveClone)
			}
			c.Metrics.ObserveSnapshot(string(StrategyReflink), true, snapResultError, time.Since(start))
			return "", mapCopyError(err, true)
		}
	default:
		if srcVolMode == VolModeBlock && !params.AllowUnfrozenLiveCopy {
			if strategy == StrategyCopy {
				c.Metrics.IncLockConflict(lockRoleController)
				c.Metrics.ObserveSnapshot(string(strategy), true, snapResultRefused, time.Since(start))
				return "", status.Errorf(codes.FailedPrecondition,
					"raw block volume %s cannot be host-frozen with FIFREEZE; stop the writer, use reflink, or set %s=true with external quiescing",
					vid, ParamAllowUnfrozenLiveCopy)
			}
			method, err = copyImageWithContext(ctx, srcImg, img, c.stagingFor(img), StrategyReflink, c.CopyBandwidthLimit)
			if err != nil {
				if errors.Is(err, errReflinkUnsupported) {
					c.Metrics.IncLockConflict(lockRoleController)
					c.Metrics.ObserveSnapshot(string(StrategyReflink), true, snapResultRefused, time.Since(start))
					return "", status.Errorf(codes.FailedPrecondition,
						"raw block volume %s cannot be host-frozen and the filesystem has no reflink; stop the writer or set %s=true with external quiescing",
						vid, ParamAllowUnfrozenLiveCopy)
				}
				c.Metrics.ObserveSnapshot(string(StrategyReflink), true, snapResultError, time.Since(start))
				return "", mapCopyError(err, true)
			}
			break
		}
		freezeStart := time.Now()
		var frozen bool
		frozen, err = c.withLiveFreezeOptions(ctx, vp, vid.Name, params.AllowUnfrozenLiveCopy, func(copyCtx context.Context) error {
			var copyErr error
			method, copyErr = copyImageWithContext(copyCtx, srcImg, img, c.stagingFor(img), strategy, c.CopyBandwidthLimit)
			return copyErr
		})
		c.observeFreezeResult(frozen, err, time.Since(freezeStart))
		if err != nil {
			if errors.Is(err, errReflinkUnsupported) {
				c.Metrics.IncLockConflict(lockRoleController)
			}
			c.Metrics.ObserveSnapshot(string(strategy), true, snapResultError, time.Since(start))
			return "", mapCopyError(err, true)
		}
		if !frozen {
			c.Log.Info("Live clone completed without node freeze acknowledgement (allowUnfrozenLiveCopy=true)", "sourceVolumeID", vid.String())
		}
	}

	if err := growImageWithPrealloc(img, size, params.Preallocate); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	c.Metrics.ObserveSnapshot(string(method), use.writer, snapResultSuccess, time.Since(start))
	return method, nil
}

// DeleteVolume removes the volume directory. It refuses while the image is
// in use or while CephFS snapshots of it exist.
func (c *ControllerServer) DeleteVolume(_ context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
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
	tok := c.volLock.lock(volNameLockKey(id.Name))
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
	checkUnused := func() error {
		if held, pErr := probeCreateLock(dir); pErr != nil {
			return pErr
		} else if held {
			return status.Errorf(codes.Aborted, "volume %s creation is currently in progress", id)
		}
		if l, lErr := readLease(filepath.Join(dir, LeaseName)); lErr != nil {
			return lErr
		} else if leaseAliveWithClock(pool.Path, l, c.now(), c.leaseTTL(), nil, c.Now == nil) {
			c.Metrics.IncLockConflict(lockRoleController)
			return status.Errorf(codes.FailedPrecondition, "volume %s is leased by node %s", id, l.Node)
		}
		if snaps := cephSnapshots(dir); len(snaps) > 0 {
			return status.Errorf(codes.FailedPrecondition, "volume %s still has CephFS snapshots %v", id, snaps)
		}
		return nil
	}
	var trashEntry string
	if c.TrashRetention > 0 {
		trashEntry, err = moveLockedVolumeDirToTrash(pool.Path, dir, id.Name, c.now(), checkUnused)
	} else {
		err = removeLockedVolumeDir(pool.Path, dir, id.Name, checkUnused)
	}
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		if errors.Is(err, ErrLocked) {
			c.Metrics.IncLockConflict(lockRoleController)
			use, _ := c.inUse(pool, id.Name)
			why := use.why
			if why == "" {
				why = "in use"
			}
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is %s", id, why)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !reservedPoolEntries[id.Name] {
		legacyDir := filepath.Join(pool.Path, id.Name)
		if legacyDir != dir && isRealDir(legacyDir) && ensurePoolPathSafe(pool.Path, legacyDir) == nil {
			_ = removeLockedVolumeDir(pool.Path, legacyDir, "legacy-"+id.Name, func() error {
				if l, lErr := readLease(filepath.Join(legacyDir, LeaseName)); lErr != nil {
					return lErr
				} else if leaseAliveWithClock(pool.Path, l, c.now(), c.leaseTTL(), nil, c.Now == nil) {
					return ErrLocked
				}
				if len(cephSnapshots(legacyDir)) > 0 {
					return ErrLocked
				}
				return nil
			})
		}
	}
	c.volumeIndex().remove(pool.Name, id.Name)
	if trashEntry != "" {
		c.Log.Info("Moved volume to trash", "volumeID", id.String(), "trashEntry", trashEntry, "retention", c.TrashRetention.String())
	} else {
		c.Log.Info("Deleted volume", "volumeID", id.String())
	}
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
func (c *ControllerServer) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if req.GetCapacityRange() == nil {
		return nil, status.Error(codes.InvalidArgument, "capacity_range is required")
	}
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	pool, err := c.pool(id.Pool, codes.NotFound)
	if err != nil {
		return nil, err
	}
	reqBytes, limitBytes := req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes()
	if reqBytes < 0 || limitBytes < 0 {
		return nil, status.Error(codes.InvalidArgument, "capacity_range must not be negative")
	}
	size, err := RoundSize(reqBytes, limitBytes)
	if err != nil {
		return nil, status.Error(codes.OutOfRange, err.Error())
	}
	tok := c.volLock.lock(volNameLockKey(id.Name))
	defer c.volLock.unlock(tok)
	dir := volumeDir(pool, id.Name)
	img := filepath.Join(dir, ImageName)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if _, err := os.Lstat(img); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	// Hold cross-replica .meta.lock across size inspection, growImageWithPrealloc,
	// and volume.json update so concurrent HA expand requests can never shrink
	// disk.img via a delayed f.Truncate or overwrite a larger capacityBytes.
	metaLock, lockErr := acquireMetaLock(ctx, dir)
	if lockErr != nil {
		if errors.Is(lockErr, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, mapMetaLockError(lockErr)
	}
	defer func() { _ = metaLock.Close() }()

	cur, err := os.Lstat(img)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if limitBytes > 0 && cur.Size() > limitBytes {
		return nil, status.Errorf(codes.OutOfRange, "volume %s already has %d bytes, exceeding limit %d", id, cur.Size(), limitBytes)
	}
	prealloc, err := c.validateExpandVolumeMeta(pool, id, dir, img, req.GetVolumeCapability())
	if err != nil {
		return nil, err
	}
	if cur.Size() < size {
		// Growing a sparse file is free now but commits the pool to back the
		// new size; apply the same reserve floor as CreateVolume (plus the
		// exact delta when preallocated).
		needBytes := int64(0)
		if prealloc {
			needBytes = size - cur.Size()
		}
		if err := c.checkPoolReserveForBytes(pool, needBytes); err != nil {
			return nil, err
		}
	}
	if err := growImageWithPrealloc(img, size, prealloc); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(img)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := c.recordCapacityLocked(pool, id, st.Size()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	c.Log.Info("Expanded image", "volumeID", id.String(), "bytes", st.Size())
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: st.Size(), NodeExpansionRequired: true}, nil
}

func (c *ControllerServer) validateExpandVolumeMeta(pool Pool, id VolumeID, dir, img string, vc *csi.VolumeCapability) (bool, error) {
	volMode, volFS, _, mErr := c.existingVolumeModeAndFS(pool, id.Name, img)
	if mErr != nil {
		if errors.Is(mErr, os.ErrNotExist) {
			return false, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return false, status.Error(codes.Internal, mErr.Error())
	}
	if vc != nil {
		capRes, capErr := validateControllerCapabilities([]*csi.VolumeCapability{vc}, volFS, volMode)
		if capErr != nil {
			return false, capErr
		}
		if volMode == VolModeFilesystem && capRes.hasBlock {
			return false, status.Error(codes.InvalidArgument, "volume has filesystem mode, incompatible with block capability")
		}
	}
	vm, vmErr := readJSON[volumeMeta](filepath.Join(dir, VolumeMetaName))
	if vmErr == nil {
		return vm.Preallocate, nil
	}
	if errors.Is(vmErr, os.ErrNotExist) {
		return false, nil
	}
	return false, status.Error(codes.Internal, vmErr.Error())
}

// recordCapacityLocked keeps volume.json's CapacityBytes in step with the image
// size so ListVolumes and capacity accounting report the expanded size.
// Callers must hold .meta.lock.
func (c *ControllerServer) recordCapacityLocked(pool Pool, id VolumeID, size int64) error {
	mp := volumeMetaPath(pool, id.Name)
	if ensurePoolPathSafe(pool.Path, filepath.Dir(mp)) != nil {
		return fmt.Errorf("unsafe volume directory %s", filepath.Dir(mp))
	}
	m, err := readJSON[volumeMeta](mp)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if m.CapacityBytes == size {
		return nil
	}
	m.CapacityBytes = size
	return writeJSON(mp, m)
}

func (c *ControllerServer) existingVolumeModeAndFS(pool Pool, name, img string) (VolMode, FSType, bool, error) {
	var volMode VolMode
	var volFS FSType
	meta, mErr := readJSON[volumeMeta](volumeMetaPath(pool, name))
	if mErr == nil {
		volMode = normalizeVolMode(meta.VolumeMode)
		if volMode != VolModeBlock {
			volFS = meta.FSType
		}
		return volMode, volFS, meta.Encrypted, nil
	}
	if !errors.Is(mErr, os.ErrNotExist) {
		return "", "", false, mErr
	}
	if isShardedVolumeDir(pool, volumeDir(pool, name)) {
		return "", "", false, os.ErrNotExist
	}
	if detected, dErr := detectFSType(img); dErr == nil {
		volMode = VolModeFilesystem
		volFS = detected
	}
	return volMode, volFS, false, nil
}

func checkValidateParamsMatch(poolName string, volMode VolMode, volFS FSType, encrypted bool, raw map[string]string, strict bool) string {
	if len(raw) == 0 {
		return ""
	}
	var p VolumeParams
	var err error
	if strict {
		p, err = ParseVolumeParams(raw)
	} else {
		p, err = parseVolumeContext(raw)
	}
	if err != nil {
		return err.Error()
	}
	if p.Pool != "" && p.Pool != poolName {
		return "parameter pool does not match volume pool"
	}
	if raw[ParamVolumeMode] != "" && normalizeVolMode(p.VolumeMode) != normalizeVolMode(volMode) {
		return "parameter volumeMode does not match existing volume"
	}
	if raw[ParamEncrypted] != "" && p.Encrypted != encrypted {
		return "parameter encrypted does not match existing volume"
	}
	if (raw[ParamFsType] != "" || raw[csiParamFsType] != "") && volMode != VolModeBlock && volFS != "" && p.FSType != volFS {
		return "parameter fsType does not match existing volume"
	}
	return ""
}

// ValidateVolumeCapabilities confirms capabilities this driver supports.
func (c *ControllerServer) ValidateVolumeCapabilities(_ context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgCapabilitiesRequired)
	}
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
	if st, statErr := os.Lstat(img); statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, statErr.Error())
	} else if !st.Mode().IsRegular() {
		return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
	}

	volMode, volFS, encrypted, mErr := c.existingVolumeModeAndFS(pool, id.Name, img)
	if mErr != nil {
		if errors.Is(mErr, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, mErr.Error())
	}
	if msg := checkValidateParamsMatch(pool.Name, volMode, volFS, encrypted, req.GetParameters(), true); msg != "" {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: msg}, nil
	}
	if msg := checkValidateParamsMatch(pool.Name, volMode, volFS, encrypted, req.GetVolumeContext(), false); msg != "" {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: msg}, nil
	}

	capRes, err := validateControllerCapabilities(req.GetVolumeCapabilities(), volFS, volMode)
	if err != nil {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: err.Error()}, nil //nolint:nilerr // reported in Message per CSI.
	}
	if volMode == VolModeFilesystem && capRes.hasBlock {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: "volume has filesystem mode, incompatible with block capability"}, nil
	}
	return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeContext:      req.GetVolumeContext(),
		VolumeCapabilities: req.GetVolumeCapabilities(),
		Parameters:         req.GetParameters(),
	}}, nil
}

// ListVolumes returns deterministic sorted volumes across all usable pools
// ListVolumes lists volumes in volume ID order with keyset pagination: the
// next_token is the last returned volume ID and a page starts after it, so
// tokens stay valid while volumes are created and deleted. Only the returned
// page is read from the pools; the name set comes from the in-memory index.
func (c *ControllerServer) ListVolumes(_ context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	if req.GetMaxEntries() < 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgNegativeMaxEntries)
	}
	token := req.GetStartingToken()
	if token != "" {
		if _, err := ParseVolumeID(token); err != nil {
			return nil, status.Errorf(codes.Aborted, "invalid starting_token %q", token)
		}
	}
	limit := int(req.GetMaxEntries())
	pools := c.usablePools()
	nlCache := make(nodeLeaseCache)
	var entries []*csi.ListVolumesResponse_Entry
	for {
		want := 0
		if limit > 0 {
			want = limit - len(entries)
		}
		refs, more, err := c.volumeIndex().page(pools, func(pool string) string { return pool + "/" }, token, want, c.now(), nil)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		type poolGenKey struct {
			pool string
			gen  uint64
		}
		var vanished map[poolGenKey][]string
		for _, r := range refs {
			token = VolumeID{Pool: r.Pool.Name, Name: r.Name}.String()
			if e := c.buildVolumeEntry(r.Pool, r.Name, nlCache); e != nil {
				entries = append(entries, e)
			} else {
				if vanished == nil {
					vanished = make(map[poolGenKey][]string)
				}
				k := poolGenKey{pool: r.Pool.Name, gen: r.Gen}
				vanished[k] = append(vanished[k], r.Name)
			}
		}
		for k, names := range vanished {
			c.volumeIndex().removeBatchIfGen(k.pool, names, k.gen)
		}
		if !more {
			return &csi.ListVolumesResponse{Entries: entries}, nil
		}
		if limit > 0 && len(entries) >= limit {
			return &csi.ListVolumesResponse{Entries: entries, NextToken: token}, nil
		}
	}
}

// usablePools returns the pools ordered by ID prefix (name + "/"), skipping
// pools whose shared filesystem is missing.
func (c *ControllerServer) usablePools() []Pool {
	out := make([]Pool, 0, len(c.Pools))
	for _, name := range c.sortedPoolNames() {
		p := c.Pools[name]
		if CheckPool(p, c.AllowUnsharedPools) != nil {
			continue
		}
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b Pool) int { return strings.Compare(a.Name+"/", b.Name+"/") })
	return out
}

func (c *ControllerServer) volumeIndex() *nameIndex {
	c.indexOnce.Do(c.initIndexes)
	return c.volIdx
}

func (c *ControllerServer) snapshotIndex() *nameIndex {
	c.indexOnce.Do(c.initIndexes)
	return c.snapIdx
}

func (c *ControllerServer) initIndexes() {
	c.volIdx = newNameIndex(VolumesDir, c.IndexTTL)
	c.snapIdx = newNameIndex(ShardSnapshotsDir, c.IndexTTL)
}

func (c *ControllerServer) buildVolumeEntry(p Pool, name string, nlCache nodeLeaseCache) *csi.ListVolumesResponse_Entry {
	vp := pathsOf(p, name)
	if ensurePoolPathSafe(p.Path, vp.Dir) != nil {
		return nil
	}
	meta, mErr := readJSON[volumeMeta](vp.Meta)
	if errors.Is(mErr, os.ErrNotExist) {
		isLegacyDir := filepath.Dir(vp.Dir) == filepath.Clean(p.Path)
		if !isLegacyDir {
			return nil
		}
		st, stErr := os.Lstat(vp.Image)
		if stErr != nil || !st.Mode().IsRegular() {
			return nil
		}
		mErr = nil
		meta = volumeMeta{
			Name:          name,
			Pool:          p.Name,
			CapacityBytes: st.Size(),
			VolumeMode:    VolModeFilesystem,
		}
		if detected, dErr := detectFSType(vp.Image); dErr == nil {
			meta.FSType = detected
		}
	}

	id := VolumeID{Pool: p.Name, Name: name}
	capBytes := meta.CapacityBytes
	cond := &csi.VolumeCondition{Abnormal: false, Message: condMsgHealthy}
	switch {
	case mErr != nil:
		cond = &csi.VolumeCondition{Abnormal: true, Message: mErr.Error()}
	default:
		st, stErr := os.Lstat(vp.Image)
		if stErr != nil {
			cond = &csi.VolumeCondition{Abnormal: true, Message: stErr.Error()}
		} else if st.Mode()&os.ModeSymlink != 0 {
			cond = &csi.VolumeCondition{Abnormal: true, Message: "volume image path is unsafe"}
		} else if !st.Mode().IsRegular() {
			cond = &csi.VolumeCondition{Abnormal: true, Message: "volume image is not a regular file"}
		} else {
			capBytes = st.Size()
		}
	}

	var published []string
	if l, lErr := readLease(vp.Lease); lErr == nil && l != nil && l.Node != "" && leaseAliveWithClock(p.Path, l, c.now(), c.leaseTTL(), nlCache, c.Now == nil) {
		published = []string{l.Node}
	}
	vol := &csi.Volume{
		VolumeId:      id.String(),
		CapacityBytes: capBytes,
		VolumeContext: volumeContextFromMeta(p, meta),
		ContentSource: volumeContentSourceFromMeta(meta),
	}
	if c.EnableTopology {
		vol.AccessibleTopology = []*csi.Topology{
			{Segments: map[string]string{TopologyKey(c.DriverName, p.Name): topologySegmentTrue}},
		}
	}
	return &csi.ListVolumesResponse_Entry{
		Volume: vol,
		Status: &csi.ListVolumesResponse_VolumeStatus{
			PublishedNodeIds: published,
			VolumeCondition:  cond,
		},
	}
}

func volumeContextFromMeta(p Pool, meta volumeMeta) map[string]string {
	if len(meta.Context) > 0 {
		return maps.Clone(meta.Context)
	}
	vp := VolumeParams{
		Pool:          p.Name,
		DirectIO:      loopdev.DirectIORequired,
		TrimOnUnmount: true,
		TrimMinLength: 1 << 20,
		MMP:           true,
		ReadOnlyMode:  ReadOnlyMount,
		FSType:        meta.FSType,
		VolumeMode:    meta.VolumeMode,
		Encrypted:     meta.Encrypted,
	}
	if vp.FSType == "" {
		vp.FSType = FSTypeExt4
	}
	if vp.VolumeMode == "" {
		vp.VolumeMode = VolModeFilesystem
	}
	return vp.Context()
}

func volumeContentSourceFromMeta(meta volumeMeta) *csi.VolumeContentSource {
	switch {
	case meta.SourceSnapshot != "":
		return &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: meta.SourceSnapshot},
			},
		}
	case meta.SourceVolume != "":
		return &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: meta.SourceVolume},
			},
		}
	default:
		return nil
	}
}

// ControllerModifyVolume validates and persists mutable volume parameters in
// attrs.json so running node heartbeats pick them up live.
func (c *ControllerServer) ControllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	mp, err := ParseMutableParams(req.GetMutableParameters())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	pool, err := c.pool(id.Pool, codes.NotFound)
	if err != nil {
		return nil, err
	}

	tok := c.volLock.lock(volNameLockKey(id.Name))
	defer c.volLock.unlock(tok)

	img := imagePath(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(img)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !st.Mode().IsRegular() {
		return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
	}

	attrsPath := attrsFilePath(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, attrsPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	lf, lErr := acquireMetaLock(ctx, filepath.Dir(attrsPath))
	if lErr != nil {
		if errors.Is(lErr, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, mapMetaLockError(lErr)
	}
	defer func() { _ = lf.Close() }()
	attrs, err := readVolumeAttrs(attrsPath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if attrs == nil {
		attrs = &VolumeAttrs{}
	}
	mergeMutableParams(attrs, mp, req.GetMutableParameters(), c.now().UTC())
	if err := writeVolumeAttrs(attrsPath, attrs); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	c.notifyAttrsChanged(pool, id.Name)
	c.Log.Info("Modified volume attributes", "volumeID", id.String())
	return &csi.ControllerModifyVolumeResponse{}, nil
}

func setAttrPtr[T any](dst **T, val T) {
	*dst = &val
}

func mergeMutableParams(attrs *VolumeAttrs, mp MutableVolumeParams, raw map[string]string, now time.Time) {
	if mp.TrimOnUnmount != nil {
		setAttrPtr(&attrs.TrimOnUnmount, *mp.TrimOnUnmount)
	}
	if mp.TrimMinLength != nil {
		setAttrPtr(&attrs.TrimMinLength, *mp.TrimMinLength)
	}
	if mp.TrimInterval != nil {
		setAttrPtr(&attrs.TrimInterval, mp.TrimInterval.String())
	}
	if mp.QoS != nil {
		if _, hasAll := raw[ParamIOPSLimit]; hasAll {
			setAttrPtr(&attrs.ReadIOPSLimit, mp.QoS.ReadIOPS)
			setAttrPtr(&attrs.WriteIOPSLimit, mp.QoS.WriteIOPS)
		} else {
			if _, ok := raw[ParamReadIOPSLimit]; ok {
				setAttrPtr(&attrs.ReadIOPSLimit, mp.QoS.ReadIOPS)
			}
			if _, ok := raw[ParamWriteIOPSLimit]; ok {
				setAttrPtr(&attrs.WriteIOPSLimit, mp.QoS.WriteIOPS)
			}
		}
		if _, hasAll := raw[ParamBPSLimit]; hasAll {
			setAttrPtr(&attrs.ReadBPSLimit, mp.QoS.ReadBPS)
			setAttrPtr(&attrs.WriteBPSLimit, mp.QoS.WriteBPS)
		} else {
			if _, ok := raw[ParamReadBPSLimit]; ok {
				setAttrPtr(&attrs.ReadBPSLimit, mp.QoS.ReadBPS)
			}
			if _, ok := raw[ParamWriteBPSLimit]; ok {
				setAttrPtr(&attrs.WriteBPSLimit, mp.QoS.WriteBPS)
			}
		}
	}
	attrs.Updated = now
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
	if req.GetSourceVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "source_volume_id is required")
	}
	vid, err := ParseVolumeID(req.GetSourceVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	pool, err := c.pool(vid.Pool, codes.NotFound)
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

func (c *ControllerServer) checkSnapshotNameConflict(name, wantSourceVol string, wantKind SnapshotKind) error {
	for _, p := range c.usablePools() {
		metaPath := filepath.Join(fileSnapshotDir(p, name), SnapshotMetaName)
		if ensurePoolPathSafe(p.Path, metaPath) == nil {
			if m, err := readJSON[snapshotMeta](metaPath); err == nil {
				if m.SourceVolume != wantSourceVol || wantKind == SnapshotCephDir {
					return status.Errorf(codes.AlreadyExists, "snapshot %s already exists for volume %s", name, m.SourceVolume)
				}
			}
		}
		if !c.probeCephSnapshots(p) {
			continue
		}
		refs, _, err := c.volumeIndex().page([]Pool{p}, func(pool string) string { return pool + "/" }, "", 0, c.now(), nil)
		if err != nil {
			continue
		}
		for _, r := range refs {
			volID := VolumeID{Pool: p.Name, Name: r.Name}.String()
			if volID == wantSourceVol && wantKind == SnapshotCephDir {
				continue
			}
			if cephSnapshotEntry(p, r.Name, name) != nil {
				return status.Errorf(codes.AlreadyExists, "snapshot %s already exists for volume %s", name, volID)
			}
		}
	}
	return nil
}

func (c *ControllerServer) createCephSnapshot(pool Pool, vid VolumeID, name string) (*csi.CreateSnapshotResponse, error) {
	sid := SnapshotID{Pool: pool.Name, Kind: SnapshotCephDir, Volume: vid.Name, Name: name}
	if len(sid.String()) > maxIDLength {
		return nil, status.Errorf(codes.InvalidArgument, "snapshot id %q is longer than %d bytes", sid, maxIDLength)
	}
	i1, i2, two := c.volLock.lock2(volNameLockKey(vid.Name), snapNameLockKey(sid.Name))
	defer c.volLock.unlock2(i1, i2, two)
	if err := c.checkSnapshotNameConflict(name, vid.String(), SnapshotCephDir); err != nil {
		return nil, err
	}
	if _, err := c.verifySourceImage(pool, vid); err != nil {
		return nil, err
	}
	if _, vmErr := readJSON[volumeMeta](volumeMetaPath(pool, vid.Name)); vmErr != nil {
		if errors.Is(vmErr, os.ErrNotExist) {
			if isShardedVolumeDir(pool, volumeDir(pool, vid.Name)) {
				return nil, status.Errorf(codes.NotFound, "source volume %s metadata does not exist", vid)
			}
		} else {
			return nil, status.Error(codes.Internal, vmErr.Error())
		}
	}
	start := time.Now()
	dir := filepath.Join(volumeDir(pool, vid.Name), CephSnapDir, name)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	createdSnapDir := false
	if err := os.Mkdir(dir, 0o755); err == nil {
		createdSnapDir = true
	} else if !errors.Is(err, os.ErrExist) {
		c.Metrics.ObserveSnapshot(string(StrategyCephSnapDir), false, snapResultError, time.Since(start))
		return nil, status.Errorf(codes.Internal, "create CephFS snapshot %s: %v", dir, err)
	}
	snapImg := filepath.Join(dir, ImageName)
	if err := ensurePoolPathSafe(pool.Path, snapImg); err != nil {
		if createdSnapDir {
			_ = os.Remove(dir)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(snapImg)
	if err != nil {
		if createdSnapDir {
			_ = os.Remove(dir)
		}
		c.Metrics.ObserveSnapshot(string(StrategyCephSnapDir), false, snapResultError, time.Since(start))
		return nil, status.Errorf(codes.Internal, "CephFS snapshot %s has no image (is this CephFS with snapshots enabled?): %v", dir, err)
	}
	c.Metrics.ObserveSnapshot(string(StrategyCephSnapDir), false, snapResultSuccess, time.Since(start))
	c.Log.Info("Created CephFS snapshot", "sourceVolumeID", vid.String(), "snapshot", name, "strategy", StrategyCephSnapDir)
	return snapshotResponse(sid, vid, st.Size(), st.ModTime()), nil
}

func (c *ControllerServer) createFileSnapshot(ctx context.Context, pool Pool, vid VolumeID, name string, sp SnapshotParams) (*csi.CreateSnapshotResponse, error) {
	sid := SnapshotID{Pool: pool.Name, Kind: SnapshotFile, Name: name}
	if len(sid.String()) > maxIDLength {
		return nil, status.Errorf(codes.InvalidArgument, "snapshot id %q is longer than %d bytes", sid, maxIDLength)
	}
	i1, i2, two := c.volLock.lock2(volNameLockKey(vid.Name), snapNameLockKey(sid.Name))
	defer c.volLock.unlock2(i1, i2, two)

	if err := c.checkSnapshotNameConflict(name, vid.String(), SnapshotFile); err != nil {
		return nil, err
	}

	sdir := fileSnapshotDir(pool, name)
	if err := ensurePoolPathSafe(pool.Path, sdir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	metaPath := filepath.Join(sdir, SnapshotMetaName)
	// Check existing snapshot BEFORE source volume lookup so CSI idempotency
	// retries succeed even after the source volume has been deleted.
	if m, mErr := readJSON[snapshotMeta](metaPath); mErr == nil {
		if m.SourceVolume != vid.String() {
			return nil, status.Errorf(codes.AlreadyExists, "snapshot %s exists for volume %s", name, m.SourceVolume)
		}
		return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
	} else if !errors.Is(mErr, os.ErrNotExist) {
		return nil, status.Error(codes.Internal, mErr.Error())
	}

	srcImg, err := c.verifySourceImage(pool, vid)
	if err != nil {
		return nil, err
	}
	// Read source volume metadata BEFORE copying so concurrent deletion on
	// another HA replica can never cause a raw Block or Encrypted volume to be
	// recorded as an unencrypted Filesystem snapshot.
	var (
		srcVolMode   VolMode
		srcFSType    FSType
		srcEncrypted bool
	)
	if vm, vmErr := readJSON[volumeMeta](volumeMetaPath(pool, vid.Name)); vmErr == nil {
		srcVolMode = normalizeVolMode(vm.VolumeMode)
		srcFSType = vm.FSType
		srcEncrypted = vm.Encrypted
	} else if errors.Is(vmErr, os.ErrNotExist) {
		if isShardedVolumeDir(pool, volumeDir(pool, vid.Name)) {
			return nil, status.Errorf(codes.NotFound, "source volume %s metadata does not exist", vid)
		}
	} else {
		return nil, status.Error(codes.Internal, vmErr.Error())
	}
	log := c.Log.WithValues("sourceVolumeID", vid.String(), "snapshot", name, "strategy", sp.Strategy)

	start := time.Now()
	strategy, use, err := c.resolveSnapshotStrategy(pool, vid, sp)
	if err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			c.Metrics.ObserveSnapshot(string(sp.Strategy), true, snapResultRefused, time.Since(start))
		}
		return nil, err
	}
	if err := c.checkPoolReserve(pool); err != nil {
		return nil, err
	}
	createdDir, err := ensureVolumeDir(sdir, false)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	createLock, lockErr := tryAcquireCreateLock(sdir)
	if lockErr != nil {
		if errors.Is(lockErr, ErrLocked) {
			return nil, status.Errorf(codes.Aborted, "snapshot %s creation is already in progress on another replica", name)
		}
		if createdDir {
			_ = tombstoneUncommittedDir(pool.Path, sdir, "snap-fail-"+name, nil)
		}
		return nil, status.Error(codes.Internal, lockErr.Error())
	}
	releaseCreateLock := func() {
		if createLock != nil {
			_ = createLock.Close()
			createLock = nil
		}
	}
	// Re-check after acquiring .create.lock in case another HA replica finished
	// committing meta.json before we entered.
	if !createdDir {
		if m, mErr := readJSON[snapshotMeta](metaPath); mErr == nil {
			releaseCreateLock()
			if m.SourceVolume != vid.String() {
				return nil, status.Errorf(codes.AlreadyExists, "snapshot %s exists for volume %s", name, m.SourceVolume)
			}
			return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
		}
	}
	cleanupOnErr := func() {
		if !createdDir {
			releaseCreateLock()
			return
		}
		if _, mErr := os.Lstat(metaPath); mErr == nil {
			releaseCreateLock()
			return
		}
		_ = tombstoneUncommittedDir(pool.Path, sdir, "snap-abort-"+name, createLock)
		createLock = nil
	}
	snapImg := filepath.Join(sdir, ImageName)
	method, frozen, err := c.copySnapshotImage(ctx, pool, vid, srcImg, snapImg, strategy, srcVolMode, use.writer, sp.AllowLiveCopy, sp.AllowUnfrozenLiveCopy, log)
	if err != nil {
		cleanupOnErr()
		return nil, c.handleSnapshotCopyError(err, strategy, vid, use, time.Since(start))
	}
	st, err := os.Lstat(snapImg)
	if err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	m := snapshotMeta{
		Name:         name,
		SourceVolume: vid.String(),
		SizeBytes:    st.Size(),
		Created:      c.now().UTC(),
		CopyMethod:   string(method),
		VolumeMode:   srcVolMode,
		FSType:       srcFSType,
		Encrypted:    srcEncrypted,
	}
	if err := writeJSON(metaPath, m); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	_ = os.Remove(filepath.Join(sdir, createLockName))
	releaseCreateLock()
	c.Metrics.ObserveSnapshot(string(method), use.writer, snapResultSuccess, time.Since(start))
	c.snapshotIndex().add(pool.Name, name)
	log.Info("Created snapshot", "copyMethod", method, "bytes", st.Size(), "live", use.writer, "frozen", frozen)
	return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
}

func (c *ControllerServer) handleSnapshotCopyError(err error, strategy SnapshotStrategy, vid VolumeID, use volumeUse, elapsed time.Duration) error {
	if status.Code(err) != codes.Unknown {
		c.Metrics.IncLockConflict(lockRoleController)
		c.Metrics.ObserveSnapshot(string(strategy), use.writer, snapResultRefused, elapsed)
		return err
	}
	if errors.Is(err, ErrLocked) {
		c.Metrics.IncLockConflict(lockRoleController)
		c.Metrics.ObserveSnapshot(string(strategy), true, snapResultRefused, elapsed)
		return status.Errorf(codes.FailedPrecondition,
			"volume %s became active read-write during snapshot; retry or set %s", vid, ParamAllowLiveCopy)
	}
	if errors.Is(err, errReflinkUnsupported) && use.writer {
		c.Metrics.IncLockConflict(lockRoleController)
		c.Metrics.ObserveSnapshot(string(strategy), true, snapResultRefused, elapsed)
		return status.Errorf(codes.FailedPrecondition,
			"volume %s is %s, the filesystem has no reflink, and %s is not set", vid, use.why, ParamAllowLiveCopy)
	}
	c.Metrics.ObserveSnapshot(string(strategy), use.writer, snapResultError, elapsed)
	return mapCopyError(err, use.writer)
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
			c.Metrics.IncLockConflict(lockRoleController)
			return "", volumeUse{}, status.Errorf(codes.FailedPrecondition,
				"volume %s is %s and a copy would be torn; use reflink/cephfs-snapdir, stop the volume, or set %s with a filesystem freeze",
				vid, use.why, ParamAllowLiveCopy)
		}
		strategy = StrategyReflink // atomic or nothing
	}
	return strategy, use, nil
}

func (c *ControllerServer) copySnapshotImage(ctx context.Context, pool Pool, vid VolumeID, srcImg, snapImg string, strategy SnapshotStrategy, srcVolMode VolMode, liveWriter, allowLiveCopy, allowUnfrozen bool, log logr.Logger) (CopyMethod, bool, error) {
	if !liveWriter {
		method, err := copyImageLocked(ctx, srcImg, snapImg, c.stagingFor(snapImg), strategy, c.CopyBandwidthLimit, func() error {
			return c.verifyNoLiveWriterLease(pool, vid.Name)
		})
		return method, false, err
	}
	if !allowLiveCopy {
		method, err := copyImageWithContext(ctx, srcImg, snapImg, c.stagingFor(snapImg), strategy, c.CopyBandwidthLimit)
		return method, false, err
	}
	if normalizeVolMode(srcVolMode) == VolModeBlock && !allowUnfrozen {
		if strategy == StrategyCopy {
			return "", false, status.Errorf(codes.FailedPrecondition,
				"raw block volume %s cannot be host-frozen with FIFREEZE; stop the writer, use reflink/cephfs-snapdir, or set %s=true with external quiescing",
				vid, ParamAllowUnfrozenLiveCopy)
		}
		method, err := copyImageWithContext(ctx, srcImg, snapImg, c.stagingFor(snapImg), StrategyReflink, c.CopyBandwidthLimit)
		return method, false, err
	}
	freezeStart := time.Now()
	var method CopyMethod
	frozen, err := c.withLiveFreezeOptions(ctx, pool, vid.Name, allowUnfrozen, func(copyCtx context.Context) error {
		var copyErr error
		method, copyErr = copyImageWithContext(copyCtx, srcImg, snapImg, c.stagingFor(snapImg), strategy, c.CopyBandwidthLimit)
		return copyErr
	})
	c.observeFreezeResult(frozen, err, time.Since(freezeStart))
	if err == nil && !frozen {
		log.Info("Live snapshot completed without node freeze acknowledgement (allowUnfrozenLiveCopy=true)")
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
	if req.GetSnapshotId() == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot_id is required")
	}
	sid, err := ParseSnapshotID(req.GetSnapshotId())
	if err != nil {
		return &csi.DeleteSnapshotResponse{}, nil //nolint:nilerr // CSI: deleting an unknown snapshot succeeds.
	}
	pool, err := c.pool(sid.Pool, codes.FailedPrecondition)
	if err != nil {
		return nil, err
	}
	if sid.Kind == SnapshotCephDir {
		i1, i2, two := c.volLock.lock2(volNameLockKey(sid.Volume), snapNameLockKey(sid.Name))
		defer c.volLock.unlock2(i1, i2, two)
		dir := filepath.Join(volumeDir(pool, sid.Volume), CephSnapDir, sid.Name)
		if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.Internal, "remove CephFS snapshot %s: %v", dir, err)
		}
	} else {
		tok := c.volLock.lock(snapNameLockKey(sid.Name))
		defer c.volLock.unlock(tok)
		sdir := fileSnapshotDir(pool, sid.Name)
		if err := ensurePoolPathSafe(pool.Path, sdir); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if _, stErr := os.Lstat(sdir); stErr == nil {
			checkSnapUnused := func() error {
				if held, pErr := probeCreateLock(sdir); pErr != nil {
					return pErr
				} else if held {
					return status.Errorf(codes.Aborted, "snapshot %s creation is currently in progress", sid)
				}
				return nil
			}
			if rmErr := removeLockedVolumeDir(pool.Path, sdir, "snap-"+sid.Name, checkSnapUnused); rmErr != nil {
				if status.Code(rmErr) != codes.Unknown {
					return nil, rmErr
				}
				if errors.Is(rmErr, ErrLocked) {
					c.Metrics.IncLockConflict(lockRoleController)
					return nil, status.Errorf(codes.FailedPrecondition, "snapshot %s is currently in use by a restore", sid)
				}
				return nil, status.Error(codes.Internal, rmErr.Error())
			}
		} else if !errors.Is(stErr, os.ErrNotExist) {
			return nil, status.Error(codes.Internal, stErr.Error())
		}
		legacyDir := filepath.Join(pool.Path, LegacySnapshotsDir, sid.Name)
		if legacyDir != sdir && isRealDir(legacyDir) && ensurePoolPathSafe(pool.Path, legacyDir) == nil {
			_ = removeLockedVolumeDir(pool.Path, legacyDir, "legacy-snap-"+sid.Name, nil)
		}
	}
	if sid.Kind == SnapshotFile {
		c.snapshotIndex().remove(pool.Name, sid.Name)
	}
	c.Log.Info("Deleted snapshot", "snapshotID", sid.String())
	return &csi.DeleteSnapshotResponse{}, nil
}

// ListSnapshots lists file and CephFS snapshots in snapshot ID order with
// keyset pagination (next_token = last returned snapshot ID). A snapshot_id
// filter is a direct lookup; a source_volume_id filter only inspects that
// volume's CephFS snapshots and uses the cached source of file snapshots.
func (c *ControllerServer) ListSnapshots(_ context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if req.GetMaxEntries() < 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgNegativeMaxEntries)
	}
	if id := req.GetSnapshotId(); id != "" {
		s := c.lookupSnapshot(id)
		if s == nil || (req.GetSourceVolumeId() != "" && s.GetSourceVolumeId() != req.GetSourceVolumeId()) {
			return &csi.ListSnapshotsResponse{}, nil
		}
		return &csi.ListSnapshotsResponse{Entries: []*csi.ListSnapshotsResponse_Entry{{Snapshot: s}}}, nil
	}
	token := req.GetStartingToken()
	if token != "" {
		if _, err := ParseSnapshotID(token); err != nil {
			return nil, status.Errorf(codes.Aborted, "invalid starting_token %q", token)
		}
	}
	srcFilter := req.GetSourceVolumeId()
	var srcVID VolumeID
	if srcFilter != "" {
		v, err := ParseVolumeID(srcFilter)
		if err != nil {
			return &csi.ListSnapshotsResponse{}, nil
		}
		srcVID = v
	}
	limit := int(req.GetMaxEntries())
	var out []*csi.Snapshot
	full := func() bool { return limit > 0 && len(out) >= limit }
	ix := c.snapshotIndex()
	for _, p := range c.usablePools() {
		if srcFilter != "" && p.Name != srcVID.Pool {
			continue
		}
		prefix := func(pool string) string { return pool + "/" + string(SnapshotFile) + "/" }
		var keep func(Pool, string) bool
		if srcFilter != "" {
			keep = func(p Pool, name string) bool {
				src, ok := ix.source(p.Name, name, func() (string, bool) {
					m, err := readJSON[snapshotMeta](filepath.Join(fileSnapshotDir(p, name), SnapshotMetaName))
					return m.SourceVolume, err == nil
				})
				return ok && src == srcFilter
			}
		}
		// File snapshots ("<pool>/snap/...") sort before CephFS snapshots
		// ("<pool>/snapdir/...") of the same pool.
		var (
			hasMore bool
			pageErr error
		)
		out, token, hasMore, pageErr = c.appendPoolFileSnapshots(ix, p, prefix, token, limit, out, keep)
		if pageErr != nil {
			return nil, status.Error(codes.Internal, pageErr.Error())
		}
		if hasMore {
			return snapshotsPage(out, true)
		}
		cephSnaps, cephErr := c.cephSnapshotsOf(p, srcVID, srcFilter != "")
		if cephErr != nil {
			return nil, status.Error(codes.Internal, cephErr.Error())
		}
		for _, snap := range cephSnaps {
			if token != "" && snap.GetSnapshotId() <= token {
				continue
			}
			if full() {
				return snapshotsPage(out, true)
			}
			out = append(out, snap)
			token = snap.GetSnapshotId()
		}
	}
	return snapshotsPage(out, false)
}

func (c *ControllerServer) appendPoolFileSnapshots(
	ix *nameIndex,
	p Pool,
	prefix idPrefixFunc,
	token string,
	limit int,
	out []*csi.Snapshot,
	keep func(Pool, string) bool,
) ([]*csi.Snapshot, string, bool, error) {
	pools := []Pool{p}
	if limit > 0 && len(out) >= limit {
		for {
			probeRefs, more, err := ix.page(pools, prefix, token, 1, c.now(), keep)
			if err != nil {
				return out, token, false, err
			}
			for _, r := range probeRefs {
				token = SnapshotID{Pool: p.Name, Kind: SnapshotFile, Name: r.Name}.String()
				if fileSnapshotEntry(p, r.Name) != nil {
					return out, token, true, nil
				}
				ix.removeIfGen(p.Name, r.Name, r.Gen)
			}
			if !more {
				return out, token, false, nil
			}
		}
	}
	hasMoreFile := false
	for limit == 0 || len(out) < limit {
		want := 0
		if limit > 0 {
			want = limit - len(out)
		}
		refs, more, err := ix.page(pools, prefix, token, want, c.now(), keep)
		if err != nil {
			return out, token, false, err
		}
		hasMoreFile = more
		var (
			vanished    []string
			vanishedGen uint64
		)
		for _, r := range refs {
			token = SnapshotID{Pool: p.Name, Kind: SnapshotFile, Name: r.Name}.String()
			if snap := fileSnapshotEntry(p, r.Name); snap != nil {
				out = append(out, snap)
			} else {
				vanished = append(vanished, r.Name)
				vanishedGen = r.Gen
			}
		}
		ix.removeBatchIfGen(p.Name, vanished, vanishedGen)
		if !more {
			break
		}
	}
	return out, token, limit > 0 && len(out) >= limit && hasMoreFile, nil
}

func snapshotsPage(snaps []*csi.Snapshot, more bool) (*csi.ListSnapshotsResponse, error) {
	entries := make([]*csi.ListSnapshotsResponse_Entry, 0, len(snaps))
	for _, s := range snaps {
		entries = append(entries, &csi.ListSnapshotsResponse_Entry{Snapshot: s})
	}
	resp := &csi.ListSnapshotsResponse{Entries: entries}
	if more && len(snaps) > 0 {
		resp.NextToken = snaps[len(snaps)-1].GetSnapshotId()
	}
	return resp, nil
}

// lookupSnapshot returns one snapshot by ID, or nil.
func (c *ControllerServer) lookupSnapshot(raw string) *csi.Snapshot {
	sid, err := ParseSnapshotID(raw)
	if err != nil {
		return nil
	}
	p, ok := c.Pools[sid.Pool]
	if !ok || CheckPool(p, c.AllowUnsharedPools) != nil {
		return nil
	}
	if sid.Kind == SnapshotFile {
		return fileSnapshotEntry(p, sid.Name)
	}
	return cephSnapshotEntry(p, sid.Volume, sid.Name)
}

func fileSnapshotEntry(p Pool, name string) *csi.Snapshot {
	sdir := fileSnapshotDir(p, name)
	if ensurePoolPathSafe(p.Path, sdir) != nil {
		return nil
	}
	m, err := readJSON[snapshotMeta](filepath.Join(sdir, SnapshotMetaName))
	if err != nil {
		return nil
	}
	ready := false
	if ist, iErr := os.Lstat(filepath.Join(sdir, ImageName)); iErr == nil && ist.Mode().IsRegular() {
		ready = true
	}
	return &csi.Snapshot{
		SnapshotId:     SnapshotID{Pool: p.Name, Kind: SnapshotFile, Name: name}.String(),
		SourceVolumeId: m.SourceVolume,
		SizeBytes:      m.SizeBytes,
		CreationTime:   timestamppb.New(m.Created),
		ReadyToUse:     ready,
	}
}

func cephSnapshotEntry(p Pool, volName, snapName string) *csi.Snapshot {
	if ValidateName(volName) != nil || ValidateName(snapName) != nil {
		return nil
	}
	snapImg := filepath.Join(volumeDir(p, volName), CephSnapDir, snapName, ImageName)
	if ensurePoolPathSafe(p.Path, snapImg) != nil {
		return nil
	}
	ist, err := os.Lstat(snapImg)
	if err != nil || !ist.Mode().IsRegular() {
		return nil
	}
	return &csi.Snapshot{
		SnapshotId:     SnapshotID{Pool: p.Name, Kind: SnapshotCephDir, Volume: volName, Name: snapName}.String(),
		SourceVolumeId: VolumeID{Pool: p.Name, Name: volName}.String(),
		SizeBytes:      ist.Size(),
		CreationTime:   timestamppb.New(ist.ModTime()),
		ReadyToUse:     true,
	}
}

// isCephFSPool reports whether the pool is on CephFS, the only filesystem
// with .snap snapshot directories. Other pools skip the per-volume probe.
func isCephFSPool(p Pool) bool {
	magic, err := fsMagic(p.Path)
	return err == nil && magic == cephSuperMagic
}

// cephSnapshotsOf lists a CephFS pool's volume snapshots in ID order,
// restricted to one volume when only is set.
func (c *ControllerServer) cephSnapshotsOf(p Pool, vid VolumeID, only bool) ([]*csi.Snapshot, error) {
	if !c.probeCephSnapshots(p) {
		return nil, nil
	}
	var vols []string
	if only {
		vols = []string{vid.Name}
	} else {
		refs, _, err := c.volumeIndex().page([]Pool{p}, func(pool string) string { return pool + "/" }, "", 0, c.now(), nil)
		if err != nil {
			return nil, err
		}
		for _, r := range refs {
			vols = append(vols, r.Name)
		}
	}
	var out []*csi.Snapshot
	for _, vol := range vols {
		names := cephSnapshots(volumeDir(p, vol))
		slices.Sort(names)
		for _, n := range names {
			if s := cephSnapshotEntry(p, vol, n); s != nil {
				out = append(out, s)
			}
		}
	}
	slices.SortFunc(out, func(a, b *csi.Snapshot) int {
		return strings.Compare(a.GetSnapshotId(), b.GetSnapshotId())
	})
	return out, nil
}

func (c *ControllerServer) probeCephSnapshots(p Pool) bool {
	if c.ProbeCephSnapshots != nil {
		return c.ProbeCephSnapshots(p)
	}
	return isCephFSPool(p)
}

// StartGC periodically cleans stale temporary image/metadata files, expired
// soft-deleted volumes in .trash, and abandoned ephemeral volumes across
// usable pools until ctx is cancelled. It returns immediately when
// OrphanCleanupInterval <= 0 and TrashRetention <= 0.
func (c *ControllerServer) StartGC(ctx context.Context) {
	cleanOrphans := c.OrphanCleanupInterval > 0
	interval := c.OrphanCleanupInterval
	if !cleanOrphans {
		if c.TrashRetention <= 0 {
			return
		}
		// Keep purging expired .trash entries even when orphan temp cleanup
		// is disabled (--orphan-cleanup-interval=0 --trash-retention=...).
		interval = min(max(c.TrashRetention/4, time.Minute), time.Hour)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.runGCPass(cleanOrphans)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.runGCPass(cleanOrphans)
		}
	}
}

func (c *ControllerServer) runGCPass(cleanOrphans bool) {
	minAge := max(c.OrphanMinAge, time.Second)
	now := c.now()
	for _, name := range c.sortedPoolNames() {
		p := c.Pools[name]
		if CheckPool(p, c.AllowUnsharedPools) != nil {
			continue
		}
		if cleanOrphans {
			c.gcPool(p, minAge, now)
		} else {
			c.gcPoolMode(p, minAge, now, false)
		}
	}
}

// gcPool runs one full GC pass over a pool if this replica wins its .gc.lock.
func (c *ControllerServer) gcPool(p Pool, minAge time.Duration, now time.Time) {
	c.gcPoolMode(p, minAge, now, true)
}

func (c *ControllerServer) gcPoolMode(p Pool, minAge time.Duration, now time.Time, cleanOrphans bool) {
	release, ok, err := tryGCLeader(filepath.Clean(p.Path))
	if err != nil {
		c.Log.Error(err, "Failed to take the pool GC lock", "pool", p.Name)
		return
	}
	if !ok {
		c.Log.V(1).Info("Another controller replica holds the pool GC lock; skipping", "pool", p.Name)
		return
	}
	defer release()
	if cleanOrphans {
		n, err := CleanPoolTempFiles(p, minAge, now, nil)
		if n > 0 {
			c.Metrics.AddOrphansCleaned(n)
			c.Log.Info("Cleaned orphaned temporary files", "pool", p.Name, "count", n)
		}
		if err != nil {
			c.Log.Error(err, "Orphan temporary file cleanup failed", "pool", p.Name)
		}
	}
	if c.TrashRetention > 0 {
		purged, tErr := CleanPoolTrash(p, c.TrashRetention, now)
		if purged > 0 {
			c.Log.Info("Purged expired soft-deleted volumes from trash", "pool", p.Name, "count", purged)
		}
		if tErr != nil {
			c.Log.Error(tErr, "Trash cleanup failed", "pool", p.Name)
		}
	}
	if !cleanOrphans {
		return
	}
	grace := c.OrphanEphemeralGrace
	if grace == 0 {
		grace = orphanEphemeralGrace
	}
	if grace < 0 {
		return
	}
	n, err := cleanOrphanEphemeralWithClock(p, grace, now, c.Now == nil)
	if n > 0 {
		c.Metrics.AddOrphanEphemeralDeleted(n)
		c.Log.Info("Deleted orphaned ephemeral volumes", "pool", p.Name, "count", n)
	}
	if err != nil {
		c.Log.Error(err, "Orphan ephemeral volume cleanup failed", "pool", p.Name)
	}
}

// PoolMetricSamples collects point-in-time capacity and usability samples for
// every configured pool in sorted order.
func (c *ControllerServer) PoolMetricSamples() []PoolMetricSample {
	names := c.sortedPoolNames()
	samples := make([]PoolMetricSample, 0, len(names))
	for _, name := range names {
		p := c.Pools[name]
		sample := PoolMetricSample{Pool: p.Name}
		if CheckPool(p, c.AllowUnsharedPools) == nil {
			sample.Usable = true
			if total, avail, err := statfsCapacity(p.Path); err == nil {
				sample.TotalBytes = total
				sample.AvailableBytes = avail
			}
		}
		samples = append(samples, sample)
	}
	return samples
}

// stagingFor returns the .staging directory of the pool containing path, or
// "" when there is none (the temporary then goes next to path).
func (c *ControllerServer) stagingFor(path string) string {
	return stagingDir(poolRootFor(c.Pools, path))
}
