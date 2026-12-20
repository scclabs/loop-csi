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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"text/tabwriter"
	"time"

	"golang.org/x/sys/unix"
)

const (
	inspectNone     = "none"
	inspectDash     = "-"
	inspectUnknown  = "unknown"
	lockStateShared = "shared"
	lockStateExcl   = "exclusive"
)

// PoolReport summarizes usability, capacity, and volume states for one pool.
type PoolReport struct {
	Pool           string         `json:"pool"`
	Path           string         `json:"path"`
	FSType         string         `json:"fsType,omitempty"`
	Usable         bool           `json:"usable"`
	Error          string         `json:"error,omitempty"`
	TotalBytes     int64          `json:"totalBytes"`
	AvailableBytes int64          `json:"availableBytes"`
	Volumes        []VolumeReport `json:"volumes"`
	Trash          []TrashEntry   `json:"trash,omitempty"`
}

// VolumeReport summarizes on-disk size, lock state, lease, freeze state, and
// temporary files for one volume directory inside a pool.
type VolumeReport struct {
	Name           string   `json:"name"`
	Pool           string   `json:"pool"`
	VolumeID       string   `json:"volumeID"`
	LogicalBytes   int64    `json:"logicalBytes"`
	AllocatedBytes int64    `json:"allocatedBytes"`
	SparsityPct    float64  `json:"sparsityPct"`
	LockState      string   `json:"lockState"`
	Lease          *Lease   `json:"lease,omitempty"`
	LeaseFresh     bool     `json:"leaseFresh"`
	HasFreezeReq   bool     `json:"hasFreezeReq"`
	HasFreezeAck   bool     `json:"hasFreezeAck"`
	TempFiles      []string `json:"tempFiles,omitempty"`
}

// InspectPools inspects every configured pool and reports health, capacity,
// and per-volume lock, lease, freeze, and orphan temp file status.
func InspectPools(pools Pools, leaseTTL time.Duration, allowUnshared bool, now time.Time) ([]PoolReport, error) {
	if now.IsZero() {
		now = time.Now()
	}
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	names := make([]string, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	slices.Sort(names)

	reports := make([]PoolReport, 0, len(names))
	for _, name := range names {
		reports = append(reports, inspectOnePool(pools[name], leaseTTL, allowUnshared, now))
	}
	return reports, nil
}

func inspectOnePool(p Pool, leaseTTL time.Duration, allowUnshared bool, now time.Time) PoolReport {
	rep := PoolReport{
		Pool:    p.Name,
		Path:    p.Path,
		Volumes: []VolumeReport{},
	}
	if err := CheckPool(p, allowUnshared); err != nil {
		rep.Error = err.Error()
	} else {
		rep.Usable = true
	}

	cleanRoot := filepath.Clean(p.Path)
	st, err := os.Lstat(cleanRoot)
	if err != nil {
		if rep.Error == "" {
			rep.Error = err.Error()
		}
		return rep
	}
	if st.Mode()&os.ModeSymlink != 0 {
		rep.Usable = false
		rep.Error = fmt.Errorf("pool %s path %s: %w", p.Name, p.Path, ErrSymlink).Error()
		return rep
	}
	if !st.IsDir() {
		return rep
	}

	if magic, err := fsMagic(cleanRoot); err == nil {
		rep.FSType = fsTypeName(magic)
	}
	if total, avail, err := statfsCapacity(cleanRoot); err == nil {
		rep.TotalBytes = total
		rep.AvailableBytes = avail
	}

	entries, err := enumerateLayout(cleanRoot, VolumesDir)
	if err != nil {
		if rep.Error == "" {
			rep.Error = err.Error()
		}
		return rep
	}
	nlCache := make(nodeLeaseCache)
	for _, e := range entries {
		if e.Name == "lost+found" && !hasVolumeArtifacts(e.Dir) {
			continue
		}
		rep.Volumes = append(rep.Volumes, inspectVolume(p, cleanRoot, e.Name, leaseTTL, now, nlCache))
	}
	if trash, tErr := ListPoolTrash(p); tErr == nil && len(trash) > 0 {
		rep.Trash = trash
	}
	return rep
}

func hasVolumeArtifacts(volPath string) bool {
	for _, name := range []string{ImageName, VolumeMetaName, LeaseName} {
		if _, err := os.Lstat(filepath.Join(volPath, name)); err == nil {
			return true
		}
	}
	return false
}

func inspectVolume(p Pool, poolRoot, volName string, leaseTTL time.Duration, now time.Time, nlCache nodeLeaseCache) VolumeReport {
	vp := pathsOf(p, volName)
	volPath := vp.Dir
	vr := VolumeReport{
		Name:      volName,
		Pool:      p.Name,
		VolumeID:  VolumeID{Pool: p.Name, Name: volName}.String(),
		LockState: inspectNone,
	}
	if ensurePoolPathSafe(poolRoot, volPath) != nil {
		return vr
	}

	img := vp.Image
	if ensurePoolPathSafe(poolRoot, img) == nil {
		if st, err := os.Lstat(img); err == nil && st.Mode().IsRegular() {
			vr.LogicalBytes = st.Size()
			if sys, ok := st.Sys().(*syscall.Stat_t); ok {
				vr.AllocatedBytes = min(int64(sys.Blocks)*512, vr.LogicalBytes) //nolint:unconvert // Blocks width differs across platforms.
			}
			if vr.LogicalBytes > 0 {
				vr.SparsityPct = float64(vr.LogicalBytes-vr.AllocatedBytes) * 100 / float64(vr.LogicalBytes)
			}
			vr.LockState = probeVolumeLockState(img)
		}
	}

	if l, err := readLease(vp.Lease); err == nil && l != nil {
		vr.Lease = l
		vr.LeaseFresh = leaseAliveCached(p.Path, l, now, leaseTTL, nlCache)
		if validNodeName(l.Node) {
			inboxReq := inboxFreezePath(p.Path, l.Node, volName)
			if ensurePoolPathSafe(poolRoot, inboxReq) == nil {
				if st, sErr := os.Lstat(inboxReq); sErr == nil && st.Mode().IsRegular() {
					vr.HasFreezeReq = true
				}
			}
		}
	}
	if st, err := os.Lstat(freezeReqPath(volPath)); err == nil && st.Mode().IsRegular() {
		vr.HasFreezeReq = true
	}
	if st, err := os.Lstat(freezeAckPath(volPath)); err == nil && st.Mode().IsRegular() {
		vr.HasFreezeAck = true
	}
	if entries, err := os.ReadDir(volPath); err == nil {
		for _, entry := range entries {
			if !isOrphanTempName(entry.Name()) || entry.Type()&os.ModeSymlink != 0 {
				continue
			}
			if st, err := os.Lstat(filepath.Join(volPath, entry.Name())); err == nil && st.Mode().IsRegular() {
				vr.TempFiles = append(vr.TempFiles, entry.Name())
			}
		}
		slices.Sort(vr.TempFiles)
	}
	return vr
}

func probeVolumeLockState(img string) string {
	held, excl, err := probeLock(img)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return inspectNone
		}
		return inspectUnknown
	}
	if held && excl {
		return lockStateExcl
	}
	if held {
		return lockStateShared
	}
	return inspectNone
}

func clampMulBytes(blocks uint64, blockSize uint64) int64 {
	hi, lo := bits.Mul64(blocks, blockSize)
	if hi != 0 || lo > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(lo)
}

func statfsCapacity(path string) (totalBytes, availableBytes int64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := uint64(st.Bsize)    //nolint:unconvert // Bsize width differs across platforms.
	if int64(st.Bsize) <= 0 { //nolint:unconvert // Bsize is unsigned on darwin/arm64 and signed on linux.
		bs = 0
	}
	return clampMulBytes(st.Blocks, bs), clampMulBytes(st.Bavail, bs), nil
}

func fsTypeName(magic int64) string {
	if name, ok := sharedFSNames[magic]; ok {
		return name
	}
	switch magic {
	case 0:
		return inspectUnknown
	case 0xef53:
		return "ext4"
	case 0x58465342:
		return "xfs"
	case 0x01021994:
		return "tmpfs"
	case 0x9123683e:
		return "btrfs"
	case 0x794c7630:
		return "overlay"
	case 0x65735546:
		return "fuse"
	default:
		return fmt.Sprintf("0x%x", magic)
	}
}

// FormatInspectTable writes reports as human-readable aligned tables to w.
func FormatInspectTable(w io.Writer, reports []PoolReport) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "POOL\tPATH\tFSTYPE\tUSABLE\tTOTAL\tAVAILABLE\tVOLUMES\tTRASH\tERROR"); err != nil {
		return err
	}
	var allVols []VolumeReport
	for _, r := range reports {
		fsType := r.FSType
		if fsType == "" {
			fsType = inspectDash
		}
		errStr := r.Error
		if errStr == "" {
			errStr = inspectDash
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%d\t%d\t%d\t%d\t%s\n",
			r.Pool, r.Path, fsType, r.Usable, r.TotalBytes, r.AvailableBytes, len(r.Volumes), len(r.Trash), errStr); err != nil {
			return err
		}
		allVols = append(allVols, r.Volumes...)
	}
	if len(allVols) > 0 {
		if _, err := fmt.Fprintln(tw, ""); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(tw, "VOLUME\tPOOL\tLOGICAL\tALLOCATED\tSPARSITY\tLOCK\tLEASE\tFRESH\tFREEZE\tTEMP_FILES"); err != nil {
			return err
		}
		for _, v := range allVols {
			leaseNode := inspectDash
			leaseFresh := inspectDash
			if v.Lease != nil {
				leaseNode = v.Lease.Node
				leaseFresh = strconv.FormatBool(v.LeaseFresh)
			}
			if _, err := fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%.1f%%\t%s\t%s\t%s\t%s\t%d\n",
				v.VolumeID, v.Pool, v.LogicalBytes, v.AllocatedBytes, v.SparsityPct,
				v.LockState, leaseNode, leaseFresh, formatFreezeState(v.HasFreezeReq, v.HasFreezeAck), len(v.TempFiles)); err != nil {
				return err
			}
		}
	}
	return tw.Flush()
}

func formatFreezeState(hasReq, hasAck bool) string {
	switch {
	case hasReq && hasAck:
		return "req+ack"
	case hasReq:
		return "req"
	case hasAck:
		return "ack"
	default:
		return inspectNone
	}
}

// FormatInspectJSON writes reports as indented JSON to w.
func FormatInspectJSON(w io.Writer, reports []PoolReport) error {
	if reports == nil {
		reports = []PoolReport{}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(reports)
}
