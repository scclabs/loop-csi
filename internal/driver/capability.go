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
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// validateVolumeCapability is the one capability check shared by the
// controller and the node: a mount or block access type, a single-writer
// access mode, a supported filesystem compatible with fsType, and mount
// flags allowed for the effective filesystem.
//
// On the controller fsType is the StorageClass parameter: empty accepts any
// filesystem and a set one must match. On the node (nodeSide) fsType comes
// from the volume context, where ext4 may be the default rather than a
// choice, so a capability may name another filesystem when fsType is ext4.
func validateVolumeCapability(vc *csi.VolumeCapability, fsType FSType, nodeSide bool) error {
	if vc == nil {
		return status.Error(codes.InvalidArgument, "volume_capability is required")
	}
	switch vc.GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
	default:
		if vc.GetBlock() == nil && vc.GetMount() == nil {
			return status.Error(codes.InvalidArgument, "volume_capability access_type (mount or block) is required")
		}
		return status.Errorf(codes.InvalidArgument,
			"access mode %s is not supported: a volume has a single writer", vc.GetAccessMode().GetMode())
	}
	if vc.GetBlock() != nil {
		return nil
	}
	m := vc.GetMount()
	if m == nil {
		return status.Error(codes.InvalidArgument, "volume_capability access_type (mount or block) is required")
	}
	if fsType != "" {
		parsed, err := ParseFSType(string(fsType))
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		fsType = parsed
	}
	effFS := fsType
	if effFS == "" && nodeSide {
		effFS = FSTypeExt4
	}
	if m.GetFsType() != "" {
		capFS, err := ParseFSType(m.GetFsType())
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		strict := fsType != "" && (!nodeSide || fsType != FSTypeExt4)
		if strict && capFS != fsType {
			return status.Errorf(codes.InvalidArgument,
				"capability fsType %q conflicts with volume fsType %q", capFS, fsType)
		}
		effFS = capFS
	}
	if effFS == "" {
		// Controller-side call where fsType is omitted (e.g. inherited from a
		// snapshot/volume source or GetCapacity): accept flags valid for any
		// supported filesystem; exact-FS validation runs once fsType is known.
		if _, err := validateAnyFSMountFlags(m.GetMountFlags()); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		return nil
	}
	if _, err := ValidateMountFlags(string(effFS), m.GetMountFlags()); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}
