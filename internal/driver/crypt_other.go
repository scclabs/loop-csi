//go:build !linux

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

import "context"

type unsupportedCryptManager struct {
	driverName string
}

// NewCryptManager returns a CryptManager reporting ErrCryptUnsupported outside Linux.
func NewCryptManager() CryptManager {
	return unsupportedCryptManager{}
}

// NewCryptManagerForDriver returns a CryptManager reporting ErrCryptUnsupported outside Linux.
func NewCryptManagerForDriver(driverName string) CryptManager {
	return unsupportedCryptManager{driverName: driverName}
}

func (m unsupportedCryptManager) MapperName(id VolumeID) string {
	return mapperNameForDriverVolume(m.driverName, id)
}

func (unsupportedCryptManager) DevicePath(mapperName string) string {
	return mapperDevicePath(mapperName)
}

func (unsupportedCryptManager) IsLuks(context.Context, string) (bool, error) {
	return false, ErrCryptUnsupported
}

func (unsupportedCryptManager) Format(context.Context, string, []byte) error {
	return ErrCryptUnsupported
}

func (unsupportedCryptManager) Open(context.Context, string, string, []byte, bool) (string, error) {
	return "", ErrCryptUnsupported
}

func (unsupportedCryptManager) VerifyPassphrase(context.Context, string, []byte) error {
	return ErrCryptUnsupported
}

func (unsupportedCryptManager) Close(context.Context, string) error {
	return ErrCryptUnsupported
}

func (unsupportedCryptManager) Resize(context.Context, string) error {
	return ErrCryptUnsupported
}

func (unsupportedCryptManager) IsOpen(string) bool {
	return false
}

func readBlockSectorsByMajMin(_, _ uint32) (uint64, bool) {
	return 0, false
}
