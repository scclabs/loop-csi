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
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
)

func mountCap(fs string, flags ...string) *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: fs, MountFlags: flags}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER},
	}
}

func publishCap(n *NodeServer, vol *csi.Volume, target string, readOnly bool, c *csi.VolumeCapability) error {
	_, err := n.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: target, VolumeCapability: c,
		Readonly: readOnly, VolumeContext: vol.GetVolumeContext(),
	})
	return err
}

func TestNodePublishReentryCompatibility(t *testing.T) {
	e := newEnv(t)
	vol, err := e.create("pvc-reentry", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := e.node(testNodeA)
	t1 := filepath.Join(t.TempDir(), "t1")
	t2 := filepath.Join(t.TempDir(), "t2")

	if err := publishCap(a, vol, t1, false, mountCap("ext4", "noatime")); err != nil {
		t.Fatal(err)
	}
	// Identical repeat (flags in any order/duplicated) is idempotent.
	if err := publishCap(a, vol, t1, false, mountCap("ext4", "noatime", "noatime")); err != nil {
		t.Fatalf("idempotent repeat: %v", err)
	}
	// Same target, different mount flags -> ALREADY_EXISTS.
	wantCode(t, publishCap(a, vol, t1, false, mountCap("ext4", "nodev")), codes.AlreadyExists, "same target, different flags")
	// Different target with a different fsType -> FAILED_PRECONDITION.
	wantCode(t, publishCap(a, vol, t2, false, mountCap("xfs")), codes.FailedPrecondition, "second target with other fsType")
	// A second compatible target works and is recorded.
	if err := publishCap(a, vol, t2, false, mountCap("ext4")); err != nil {
		t.Fatal(err)
	}
	id, _ := ParseVolumeID(vol.GetVolumeId())
	v := a.get(id)
	if v == nil || len(v.TargetOpts) != 2 || v.TargetOpts[t1].MountFlags[0] != optNoatime {
		t.Fatalf("TargetOpts = %+v", v)
	}
	if err := unpublish(a, vol, t1); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.get(id).TargetOpts[t1]; ok {
		t.Fatal("TargetOpts kept an unpublished target")
	}
	if err := unpublish(a, vol, t2); err != nil {
		t.Fatal(err)
	}
}

func TestNodeBlockPublishRejectsMixedReadOnly(t *testing.T) {
	e := newEnv(t)
	resp, err := e.ctrl.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-blk-mixed",
		VolumeCapabilities: []*csi.VolumeCapability{blockCapRW},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatal(err)
	}
	vol := resp.GetVolume()
	a, _ := e.node(testNodeA)
	dir := t.TempDir()
	if err := publishCap(a, vol, filepath.Join(dir, "rw"), false, blockCapRW); err != nil {
		t.Fatal(err)
	}
	wantCode(t, publishCap(a, vol, filepath.Join(dir, "ro"), true, blockCapRW), codes.FailedPrecondition, "RO target on RW block")
}

var blockCapRW = &csi.VolumeCapability{
	AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
	AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER},
}

func TestNodeUnpublishTeardownFailureIsResumable(t *testing.T) {
	e := newEnv(t)
	vol, err := e.create("pvc-teardown", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	a, ha := e.node(testNodeA)
	t1 := filepath.Join(t.TempDir(), "t1")
	if err := publish(a, vol, t1, false); err != nil {
		t.Fatal(err)
	}
	id, _ := ParseVolumeID(vol.GetVolumeId())
	mnt := a.get(id).Mount
	busy := true
	ha.unmountHook = func(target string) error {
		if busy && target == mnt {
			return syscall.EBUSY
		}
		return nil
	}
	if err := unpublish(a, vol, t1); err == nil {
		t.Fatal("unpublish succeeded although the volume mount is busy")
	}
	v := a.get(id)
	if v == nil || !v.TearingDown || len(v.Targets) != 0 {
		t.Fatalf("state after failed teardown = %+v", v)
	}
	// The persisted state matches memory: no stale target, tearing down.
	b, err := os.ReadFile(a.stateFile(id))
	if err != nil {
		t.Fatal(err)
	}
	var saved nodeVolume
	if err := json.Unmarshal(b, &saved); err != nil {
		t.Fatal(err)
	}
	if !saved.TearingDown || len(saved.Targets) != 0 {
		t.Fatalf("persisted state = %s", b)
	}
	// A new publish while still busy reports Unavailable instead of binding
	// to the half-destroyed volume.
	t2 := filepath.Join(t.TempDir(), "t2")
	err = publish(a, vol, t2, false)
	wantCode(t, err, codes.Unavailable, "publish onto tearing-down volume")
	if !strings.Contains(err.Error(), "torn down") {
		t.Fatalf("error = %v", err)
	}
	// Once the mount frees up, the publish completes the teardown and then
	// publishes from scratch.
	busy = false
	if err := publish(a, vol, t2, false); err != nil {
		t.Fatalf("publish after teardown recovered: %v", err)
	}
	if v := a.get(id); v == nil || v.TearingDown || len(v.Targets) != 1 {
		t.Fatalf("state after re-publish = %+v", v)
	}
	if err := unpublish(a, vol, t2); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}
