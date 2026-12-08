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
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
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
}

// snapshotMeta is meta.json of a file snapshot.
type snapshotMeta struct {
	Name         string    `json:"name"`
	SourceVolume string    `json:"sourceVolume"`
	SizeBytes    int64     `json:"sizeBytes"`
	Created      time.Time `json:"created"`
	CopyMethod   string    `json:"copyMethod"`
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
	Metrics               *Metrics
	Log                   logr.Logger
	Now                   func() time.Time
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

// validateControllerCapability checks a CSI VolumeCapability for controller
// RPCs. Empty fsType allows "", "ext4", or "xfs" from vc.GetMount(); non-empty
// fsType requires compatibility.
func validateControllerCapability(vc *csi.VolumeCapability, fsType FSType) error {
	if vc == nil {
		return status.Error(codes.InvalidArgument, "volume_capability is required")
	}
	var expectedFS FSType
	if fsType != "" {
		parsed, err := ParseFSType(string(fsType))
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		expectedFS = parsed
	}
	switch {
	case vc.GetBlock() != nil:
	case vc.GetMount() != nil:
		m := vc.GetMount()
		effFS := expectedFS
		if m.GetFsType() != "" {
			mFS, err := ParseFSType(m.GetFsType())
			if err != nil {
				return status.Error(codes.InvalidArgument, err.Error())
			}
			if expectedFS != "" && mFS != expectedFS {
				return status.Errorf(codes.InvalidArgument,
					"capability fsType %q conflicts with volume fsType %q", mFS, expectedFS)
			}
			effFS = mFS
		}
		if _, err := ValidateMountFlags(string(effFS), m.GetMountFlags()); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
	default:
		return status.Error(codes.InvalidArgument, "volume_capability access_type (mount or block) is required")
	}
	switch vc.GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		return nil
	}
	return status.Errorf(codes.InvalidArgument,
		"access mode %s is not supported: volume has a single writer", vc.GetAccessMode().GetMode())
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
		if _, err := validateControllerCapabilities(req.GetVolumeCapabilities(), expectedFS, params.VolumeMode); err != nil {
			return nil, err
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
	if ratio <= 0 {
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
		if existingFS != wantFS {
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
	resp, err := c.volumeResponse(id, pool, params, req.GetVolumeContentSource())
	return resp, true, err
}

func (c *ControllerServer) prepareCreateVolume(req *csi.CreateVolumeRequest) (VolumeID, Pool, VolumeParams, int64, error) {
	name := req.GetName()
	if err := ValidateName(name); err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, status.Error(codes.InvalidArgument, errMsgCapabilitiesRequired)
	}
	rawParams := req.GetParameters()
	params, err := ParseVolumeParams(rawParams)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, status.Error(codes.InvalidArgument, err.Error())
	}
	hasExplicitFS := rawParams[ParamFsType] != "" || rawParams[csiParamFsType] != ""
	expectedFS := params.FSType
	if !hasExplicitFS {
		expectedFS = ""
	}
	capRes, err := validateControllerCapabilities(req.GetVolumeCapabilities(), expectedFS, params.VolumeMode)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, err
	}
	if capRes.hasBlock {
		params.VolumeMode = VolModeBlock
	}
	if !hasExplicitFS && capRes.capFS != "" && params.FSType == FSTypeExt4 {
		params.FSType = capRes.capFS
	}

	pool, err := c.pool(params.Pool, codes.InvalidArgument)
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, err
	}
	params.Pool = pool.Name
	if c.EnableTopology {
		if reqs := req.GetAccessibilityRequirements().GetRequisite(); len(reqs) > 0 {
			if !topologyMatchesPool(reqs, c.DriverName, pool.Name) {
				return VolumeID{}, Pool{}, VolumeParams{}, 0, status.Errorf(codes.ResourceExhausted,
					"pool %s does not satisfy accessibility requirements", pool.Name)
			}
		}
	}
	size, err := RoundSize(req.GetCapacityRange().GetRequiredBytes(), req.GetCapacityRange().GetLimitBytes())
	if err != nil {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, status.Error(codes.OutOfRange, err.Error())
	}
	id := VolumeID{Pool: pool.Name, Name: name}
	if len(id.String()) > maxIDLength {
		return VolumeID{}, Pool{}, VolumeParams{}, 0, status.Errorf(codes.InvalidArgument, "volume id %q is longer than %d bytes", id, maxIDLength)
	}
	return id, pool, params, size, nil
}

func (c *ControllerServer) checkPoolReserve(pool Pool) error {
	if c.PoolReservePercent <= 0 {
		return nil
	}
	totalBytes, availBytes, err := statfsCapacity(pool.Path)
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	reserveBytes := poolReserveBytes(totalBytes, c.PoolReservePercent)
	if availBytes <= reserveBytes {
		return status.Errorf(codes.ResourceExhausted,
			"pool %s available space (%d bytes) is at or below reserve floor (%d bytes)", pool.Name, availBytes, reserveBytes)
	}
	return nil
}

// CreateVolume creates an empty image or copies a snapshot or volume.
func (c *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	id, pool, params, size, err := c.prepareCreateVolume(req)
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
	}
	if resp, found, err := c.checkExistingVolume(id, pool, params, req, meta); err != nil || found {
		return resp, err
	}
	if err := c.checkPoolReserve(pool); err != nil {
		return nil, err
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
	img := imagePath(pool, id.Name)
	if err := ensurePoolPathSafe(pool.Path, img); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := c.populateVolumeImage(ctx, img, size, params, parsedSrc, &meta); err != nil {
		cleanupOnErr()
		return nil, err
	}
	st, err := os.Lstat(img)
	if err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	meta.CapacityBytes = st.Size()
	if err := writeJSON(volumeMetaPath(pool, id.Name), meta); err != nil {
		cleanupOnErr()
		return nil, status.Error(codes.Internal, err.Error())
	}
	log.Info("Created volume", "bytes", meta.CapacityBytes, "fsType", meta.FSType, "volumeMode", meta.VolumeMode,
		"encrypted", meta.Encrypted, "sourceSnapshot", meta.SourceSnapshot, "sourceVolume", meta.SourceVolume, "copyMethod", meta.CopyMethod)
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

func (c *ControllerServer) populateVolumeImage(ctx context.Context, img string, size int64, params VolumeParams, src parsedContentSource, meta *volumeMeta) error {
	switch {
	case src.rawSnap != "":
		method, err := c.restoreSnapshot(ctx, src.snapID, img, size)
		if err != nil {
			return err
		}
		meta.CopyMethod = string(method)
	case src.rawVol != "":
		method, err := c.cloneVolume(ctx, src.volID, img, size, params)
		if err != nil {
			return err
		}
		meta.CopyMethod = string(method)
	default:
		err := createImageWithOptions(ctx, c.runner(), img, CreateImageOptions{
			Size:              size,
			FSType:            params.FSType,
			MMP:               params.MMP,
			BytesPerInode:     params.BytesPerInode,
			ReservedBlocksPct: params.ReservedBlocksPct,
			SkipFormat:        params.VolumeMode == VolModeBlock || params.Encrypted,
		})
		if err != nil {
			return status.Errorf(codes.Internal, "create image: %v", err)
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

func (c *ControllerServer) volumeResponse(id VolumeID, pool Pool, params VolumeParams, src *csi.VolumeContentSource) (*csi.CreateVolumeResponse, error) {
	st, err := os.Lstat(imagePath(pool, id.Name))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	vol := &csi.Volume{
		VolumeId:      id.String(),
		CapacityBytes: st.Size(),
		VolumeContext: params.Context(),
		ContentSource: src,
	}
	if c.EnableTopology {
		vol.AccessibleTopology = []*csi.Topology{
			{Segments: map[string]string{TopologyKey(c.DriverName, pool.Name): topologySegmentTrue}},
		}
	}
	return &csi.CreateVolumeResponse{Volume: vol}, nil
}

func validateCopySource(srcImg string, size int64) error {
	st, err := os.Lstat(srcImg)
	if errors.Is(err, os.ErrNotExist) {
		return status.Errorf(codes.NotFound, "source image %s does not exist", srcImg)
	}
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return status.Errorf(codes.Internal, "source image %s: %v", srcImg, ErrSymlink)
	}
	if st.Size() > size {
		return status.Errorf(codes.OutOfRange, "requested %d bytes is smaller than the source (%d bytes)", size, st.Size())
	}
	return nil
}

func mapCopyError(err error, live bool) error {
	switch {
	case errors.Is(err, ErrFreezeExpired), errors.Is(err, ErrFreezeFailed):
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

func (c *ControllerServer) restoreSnapshot(ctx context.Context, sid SnapshotID, img string, size int64) (CopyMethod, error) {
	sp, err := c.pool(sid.Pool, codes.NotFound)
	if err != nil {
		return "", err
	}
	srcImg := snapshotImagePath(sp, sid)
	if err := ensurePoolPathSafe(sp.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if err := validateCopySource(srcImg, size); err != nil {
		return "", err
	}
	start := time.Now()
	method, err := copyImageWithContext(ctx, srcImg, img, StrategyAuto, c.CopyBandwidthLimit)
	if err != nil {
		c.Metrics.ObserveSnapshot(string(StrategyAuto), false, snapResultError, time.Since(start))
		return "", mapCopyError(err, false)
	}
	if err := growImage(img, size); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	c.Metrics.ObserveSnapshot(string(method), false, snapResultSuccess, time.Since(start))
	return method, nil
}

func (c *ControllerServer) cloneVolume(ctx context.Context, vid VolumeID, img string, size int64, params VolumeParams) (CopyMethod, error) {
	vp, err := c.pool(vid.Pool, codes.NotFound)
	if err != nil {
		return "", err
	}
	srcImg := imagePath(vp, vid.Name)
	if err := ensurePoolPathSafe(vp.Path, srcImg); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if err := validateCopySource(srcImg, size); err != nil {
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
		method, err = copyImageWithContext(ctx, srcImg, img, strategy, c.CopyBandwidthLimit)
		if err != nil {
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
		method, err = copyImageWithContext(ctx, srcImg, img, StrategyReflink, c.CopyBandwidthLimit)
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
		freezeStart := time.Now()
		var frozen bool
		frozen, err = c.withLiveFreezeCtx(ctx, vp, vid.Name, func(copyCtx context.Context) error {
			var copyErr error
			method, copyErr = copyImageWithContext(copyCtx, srcImg, img, strategy, c.CopyBandwidthLimit)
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
			c.Log.Info("Live clone completed without node freeze acknowledgement; proceeding with allowLiveClone", "sourceVolumeID", vid.String())
		}
	}

	if err := growImage(img, size); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	c.Metrics.ObserveSnapshot(string(method), use.writer, snapResultSuccess, time.Since(start))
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
		c.Metrics.IncLockConflict(lockRoleController)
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
	cur, err := os.Lstat(img)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if cur.Size() < size {
		// Growing a sparse file is free now but commits the pool to back the
		// new size; apply the same reserve floor as CreateVolume.
		if err := c.checkPoolReserve(pool); err != nil {
			return nil, err
		}
	}
	if err := growImage(img, size); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(img)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := c.recordCapacity(pool, id, st.Size()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	c.Log.Info("Expanded image", "volumeID", id.String(), "bytes", st.Size())
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: st.Size(), NodeExpansionRequired: true}, nil
}

// recordCapacity keeps volume.json's CapacityBytes in step with the image
// size so ListVolumes and capacity accounting report the expanded size.
// Volumes without metadata (pre-metadata layouts) are left alone.
func (c *ControllerServer) recordCapacity(pool Pool, id VolumeID, size int64) error {
	mp := volumeMetaPath(pool, id.Name)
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
	if st, statErr := os.Lstat(img); statErr != nil || !st.Mode().IsRegular() {
		return nil, status.Errorf(codes.NotFound, errFmtVolumeNotFound, id)
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgCapabilitiesRequired)
	}

	var volMode VolMode
	var volFS FSType
	if meta, mErr := readJSON[volumeMeta](volumeMetaPath(pool, id.Name)); mErr == nil {
		volMode = meta.VolumeMode
		if volMode == "" {
			volMode = VolModeFilesystem
		}
		if volMode != VolModeBlock && !meta.Encrypted {
			volFS = meta.FSType
		}
	} else if errors.Is(mErr, os.ErrNotExist) {
		if detected, dErr := detectFSType(img); dErr == nil {
			volFS = detected
		}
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
// along with published node IDs and volume condition.
func (c *ControllerServer) ListVolumes(_ context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	if req.GetMaxEntries() < 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgNegativeMaxEntries)
	}
	var all []*csi.ListVolumesResponse_Entry
	for _, poolName := range c.sortedPoolNames() {
		p := c.Pools[poolName]
		if CheckPool(p, c.AllowUnsharedPools) != nil {
			continue
		}
		entries, err := c.collectPoolVolumes(p)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		all = append(all, entries...)
	}
	slices.SortFunc(all, func(a, b *csi.ListVolumesResponse_Entry) int {
		return strings.Compare(a.GetVolume().GetVolumeId(), b.GetVolume().GetVolumeId())
	})
	page, nextToken, err := paginateSlice(all, func(e *csi.ListVolumesResponse_Entry) string {
		return e.GetVolume().GetVolumeId()
	}, req.GetStartingToken(), req.GetMaxEntries())
	if err != nil {
		return nil, err
	}
	return &csi.ListVolumesResponse{Entries: page, NextToken: nextToken}, nil
}

func (c *ControllerServer) collectPoolVolumes(p Pool) ([]*csi.ListVolumesResponse_Entry, error) {
	cleanRoot := filepath.Clean(p.Path)
	st, err := os.Lstat(cleanRoot)
	if err != nil {
		return nil, err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return nil, fmt.Errorf("pool %s path %s is not a valid directory", p.Name, p.Path)
	}
	dirEntries, err := os.ReadDir(cleanRoot)
	if err != nil {
		return nil, err
	}
	out := make([]*csi.ListVolumesResponse_Entry, 0, len(dirEntries))
	for _, de := range dirEntries {
		name := de.Name()
		if name == SnapshotsDir || name == EphemeralDir || strings.HasPrefix(name, ".") {
			continue
		}
		if ValidateName(name) != nil || de.Type()&os.ModeSymlink != 0 {
			continue
		}
		dir := volumeDir(p, name)
		vst, lErr := os.Lstat(dir)
		if lErr != nil || vst.Mode()&os.ModeSymlink != 0 || !vst.IsDir() {
			continue
		}
		if entry := c.buildVolumeEntry(p, name); entry != nil {
			out = append(out, entry)
		}
	}
	return out, nil
}

func (c *ControllerServer) buildVolumeEntry(p Pool, name string) *csi.ListVolumesResponse_Entry {
	metaPath := volumeMetaPath(p, name)
	if ensurePoolPathSafe(p.Path, metaPath) != nil {
		return nil
	}
	meta, mErr := readJSON[volumeMeta](metaPath)
	if errors.Is(mErr, os.ErrNotExist) {
		return nil
	}

	id := VolumeID{Pool: p.Name, Name: name}
	img := imagePath(p, name)
	capBytes := meta.CapacityBytes
	cond := &csi.VolumeCondition{Abnormal: false, Message: condMsgHealthy}
	switch {
	case mErr != nil:
		cond = &csi.VolumeCondition{Abnormal: true, Message: mErr.Error()}
	case ensurePoolPathSafe(p.Path, img) != nil:
		cond = &csi.VolumeCondition{Abnormal: true, Message: "volume image path is unsafe"}
	default:
		st, stErr := os.Lstat(img)
		if stErr != nil {
			cond = &csi.VolumeCondition{Abnormal: true, Message: stErr.Error()}
		} else if !st.Mode().IsRegular() {
			cond = &csi.VolumeCondition{Abnormal: true, Message: "volume image is not a regular file"}
		} else {
			capBytes = st.Size()
		}
	}

	var published []string
	if l, lErr := readLease(leasePath(p, name)); lErr == nil && l != nil && l.Fresh(c.now(), c.leaseTTL()) && l.Node != "" {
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
	vp := VolumeParams{
		Pool:          p.Name,
		DirectIO:      loopdev.DirectIORequired,
		TrimOnUnmount: true,
		TrimMinLength: 1 << 20,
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
func (c *ControllerServer) ControllerModifyVolume(_ context.Context, req *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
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

	tok := c.volLock.lock(id.String())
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
	start := time.Now()
	dir := filepath.Join(volumeDir(pool, vid.Name), CephSnapDir, name)
	if err := ensurePoolPathSafe(pool.Path, dir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		c.Metrics.ObserveSnapshot(string(StrategyCephSnapDir), false, snapResultError, time.Since(start))
		return nil, status.Errorf(codes.Internal, "create CephFS snapshot %s: %v", dir, err)
	}
	snapImg := filepath.Join(dir, ImageName)
	if err := ensurePoolPathSafe(pool.Path, snapImg); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := os.Lstat(snapImg)
	if err != nil {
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
	if m, mErr := readJSON[snapshotMeta](metaPath); mErr == nil {
		if m.SourceVolume != vid.String() {
			return nil, status.Errorf(codes.AlreadyExists, "snapshot %s exists for volume %s", name, m.SourceVolume)
		}
		return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
	} else if !errors.Is(mErr, os.ErrNotExist) {
		return nil, status.Error(codes.Internal, mErr.Error())
	}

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
	if err := os.MkdirAll(sdir, 0o750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	snapImg := filepath.Join(sdir, ImageName)
	method, frozen, err := c.copySnapshotImage(ctx, pool, vid, srcImg, snapImg, strategy, use.writer && sp.AllowLiveCopy, log)
	if err != nil {
		_ = os.RemoveAll(sdir)
		return nil, c.handleSnapshotCopyError(err, strategy, vid, use, time.Since(start))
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
	c.Metrics.ObserveSnapshot(string(method), use.writer, snapResultSuccess, time.Since(start))
	log.Info("Created snapshot", "copyMethod", method, "bytes", st.Size(), "live", use.writer, "frozen", frozen)
	return snapshotResponse(sid, vid, m.SizeBytes, m.Created), nil
}

func (c *ControllerServer) handleSnapshotCopyError(err error, strategy SnapshotStrategy, vid VolumeID, use volumeUse, elapsed time.Duration) error {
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

func (c *ControllerServer) copySnapshotImage(ctx context.Context, pool Pool, vid VolumeID, srcImg, snapImg string, strategy SnapshotStrategy, freeze bool, log logr.Logger) (CopyMethod, bool, error) {
	if !freeze {
		method, err := copyImageWithContext(ctx, srcImg, snapImg, strategy, c.CopyBandwidthLimit)
		return method, false, err
	}
	freezeStart := time.Now()
	var method CopyMethod
	frozen, err := c.withLiveFreezeCtx(ctx, pool, vid.Name, func(copyCtx context.Context) error {
		var copyErr error
		method, copyErr = copyImageWithContext(copyCtx, srcImg, snapImg, strategy, c.CopyBandwidthLimit)
		return copyErr
	})
	c.observeFreezeResult(frozen, err, time.Since(freezeStart))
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

// ListSnapshots lists file and CephFS snapshots deterministically with
// optional snapshot/source-volume filtering and token pagination.
func (c *ControllerServer) ListSnapshots(_ context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if req.GetMaxEntries() < 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgNegativeMaxEntries)
	}
	filterSnapID := req.GetSnapshotId()
	filterSourceVolID := req.GetSourceVolumeId()

	var all []*csi.Snapshot
	for _, poolName := range c.sortedPoolNames() {
		p := c.Pools[poolName]
		if CheckPool(p, c.AllowUnsharedPools) != nil {
			continue
		}
		fileSnaps, err := collectPoolFileSnapshots(p)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		cephSnaps, err := collectPoolCephSnapshots(p)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		all = append(all, fileSnaps...)
		all = append(all, cephSnaps...)
	}

	filtered := make([]*csi.Snapshot, 0, len(all))
	for _, s := range all {
		if filterSnapID != "" && s.GetSnapshotId() != filterSnapID {
			continue
		}
		if filterSourceVolID != "" && s.GetSourceVolumeId() != filterSourceVolID {
			continue
		}
		filtered = append(filtered, s)
	}
	slices.SortFunc(filtered, func(a, b *csi.Snapshot) int {
		return strings.Compare(a.GetSnapshotId(), b.GetSnapshotId())
	})

	page, nextToken, err := paginateSlice(filtered, func(s *csi.Snapshot) string {
		return s.GetSnapshotId()
	}, req.GetStartingToken(), req.GetMaxEntries())
	if err != nil {
		return nil, err
	}
	entries := make([]*csi.ListSnapshotsResponse_Entry, 0, len(page))
	for _, s := range page {
		entries = append(entries, &csi.ListSnapshotsResponse_Entry{Snapshot: s})
	}
	return &csi.ListSnapshotsResponse{Entries: entries, NextToken: nextToken}, nil
}

func collectPoolFileSnapshots(p Pool) ([]*csi.Snapshot, error) {
	snapsRoot := filepath.Join(p.Path, SnapshotsDir)
	st, err := os.Lstat(snapsRoot)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return nil, nil
	}
	entries, err := os.ReadDir(snapsRoot)
	if err != nil {
		return nil, err
	}
	out := make([]*csi.Snapshot, 0, len(entries))
	for _, de := range entries {
		name := de.Name()
		if strings.HasPrefix(name, ".") || ValidateName(name) != nil || de.Type()&os.ModeSymlink != 0 {
			continue
		}
		sdir := filepath.Join(snapsRoot, name)
		if ensurePoolPathSafe(p.Path, sdir) != nil {
			continue
		}
		sst, lErr := os.Lstat(sdir)
		if lErr != nil || sst.Mode()&os.ModeSymlink != 0 || !sst.IsDir() {
			continue
		}
		metaPath := filepath.Join(sdir, SnapshotMetaName)
		m, mErr := readJSON[snapshotMeta](metaPath)
		if mErr != nil {
			continue
		}
		snapImg := filepath.Join(sdir, ImageName)
		ready := false
		if ensurePoolPathSafe(p.Path, snapImg) == nil {
			if ist, iErr := os.Lstat(snapImg); iErr == nil && ist.Mode().IsRegular() {
				ready = true
			}
		}
		sid := SnapshotID{Pool: p.Name, Kind: SnapshotFile, Name: name}
		out = append(out, &csi.Snapshot{
			SnapshotId:     sid.String(),
			SourceVolumeId: m.SourceVolume,
			SizeBytes:      m.SizeBytes,
			CreationTime:   timestamppb.New(m.Created),
			ReadyToUse:     ready,
		})
	}
	return out, nil
}

func collectPoolCephSnapshots(p Pool) ([]*csi.Snapshot, error) {
	dirEntries, err := os.ReadDir(p.Path)
	if err != nil {
		return nil, err
	}
	var out []*csi.Snapshot
	for _, de := range dirEntries {
		volName := de.Name()
		if volName == SnapshotsDir || volName == EphemeralDir || strings.HasPrefix(volName, ".") ||
			ValidateName(volName) != nil || de.Type()&os.ModeSymlink != 0 {
			continue
		}
		vdir := volumeDir(p, volName)
		if ensurePoolPathSafe(p.Path, vdir) != nil {
			continue
		}
		vst, lErr := os.Lstat(vdir)
		if lErr != nil || vst.Mode()&os.ModeSymlink != 0 || !vst.IsDir() {
			continue
		}
		snapRoot := filepath.Join(vdir, CephSnapDir)
		rst, rErr := os.Lstat(snapRoot)
		if rErr != nil || rst.Mode()&os.ModeSymlink != 0 || !rst.IsDir() {
			continue
		}
		for _, snapName := range cephSnapshots(vdir) {
			if strings.HasPrefix(snapName, ".") || ValidateName(snapName) != nil {
				continue
			}
			snapImg := filepath.Join(snapRoot, snapName, ImageName)
			if ensurePoolPathSafe(p.Path, snapImg) != nil {
				continue
			}
			ist, iErr := os.Lstat(snapImg)
			if iErr != nil || !ist.Mode().IsRegular() {
				continue
			}
			sid := SnapshotID{Pool: p.Name, Kind: SnapshotCephDir, Volume: volName, Name: snapName}
			vid := VolumeID{Pool: p.Name, Name: volName}
			out = append(out, &csi.Snapshot{
				SnapshotId:     sid.String(),
				SourceVolumeId: vid.String(),
				SizeBytes:      ist.Size(),
				CreationTime:   timestamppb.New(ist.ModTime()),
				ReadyToUse:     true,
			})
		}
	}
	return out, nil
}

func paginateSlice[T any](items []T, idFn func(T) string, startingToken string, maxEntries int32) ([]T, string, error) {
	startIdx := 0
	if startingToken != "" {
		if idx, err := strconv.Atoi(startingToken); err == nil {
			if idx < 0 || idx > len(items) {
				return nil, "", status.Errorf(codes.Aborted, "starting_token %q is out of range", startingToken)
			}
			startIdx = idx
		} else {
			found := -1
			for i, item := range items {
				if idFn(item) == startingToken {
					found = i
					break
				}
			}
			if found < 0 {
				return nil, "", status.Errorf(codes.Aborted, "invalid starting_token %q", startingToken)
			}
			startIdx = found + 1
		}
	}
	if startIdx >= len(items) {
		return nil, "", nil
	}
	end := len(items)
	if maxEntries > 0 {
		end = min(startIdx+int(maxEntries), len(items))
	}
	var nextToken string
	if end < len(items) {
		nextToken = strconv.Itoa(end)
	}
	return items[startIdx:end], nextToken, nil
}

// StartGC periodically cleans stale temporary image/metadata files across usable
// pools until ctx is cancelled. It returns immediately when
// OrphanCleanupInterval <= 0.
func (c *ControllerServer) StartGC(ctx context.Context) {
	if c.OrphanCleanupInterval <= 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.runGCPass()
	ticker := time.NewTicker(c.OrphanCleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.runGCPass()
		}
	}
}

func (c *ControllerServer) runGCPass() {
	minAge := max(c.OrphanMinAge, 0)
	now := c.now()
	for _, name := range c.sortedPoolNames() {
		p := c.Pools[name]
		if CheckPool(p, c.AllowUnsharedPools) != nil {
			continue
		}
		n, err := CleanPoolTempFiles(p, minAge, now, nil)
		if n > 0 {
			c.Metrics.AddOrphansCleaned(n)
			c.Log.Info("Cleaned orphaned temporary files", "pool", p.Name, "count", n)
		}
		if err != nil {
			c.Log.Error(err, "Orphan temporary file cleanup failed", "pool", p.Name)
		}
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
