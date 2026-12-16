//go:build linux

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

// NewCryptManager returns a LUKS2 CryptManager backed by cryptsetup on Linux.
func NewCryptManager() CryptManager {
	return NewCryptManagerForDriver("")
}

// NewCryptManagerForDriver returns a LUKS2 CryptManager whose mapper names are
// isolated per non-default CSI driver name.
func NewCryptManagerForDriver(driverName string) CryptManager {
	return cryptManager{
		driverName: driverName,
		runner:     execCryptRunner{},
		mapperDir:  devMapperDir,
	}
}
