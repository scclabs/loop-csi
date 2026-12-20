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

package nbddev

import (
	"errors"
	"os"
)

var errUnsupported = errors.New("nbd devices are only supported on Linux")

// Available reports whether NBD devices are supported on this OS.
func Available() error { return errUnsupported }

// OpenBacking is only supported on Linux.
func OpenBacking(string, bool, bool) (*os.File, error) { return nil, errUnsupported }

// Manager is a non-Linux stub.
type Manager struct{}

// NewManager returns a stub manager on non-Linux systems.
func NewManager() *Manager { return &Manager{} }

// AttachFile is only supported on Linux.
func (*Manager) AttachFile(*os.File, Options) (*Device, error) { return nil, errUnsupported }

// Reconnect is only supported on Linux.
func (*Manager) Reconnect(string, *os.File, Options) (*Device, error) { return nil, errUnsupported }

// Resize is only supported on Linux.
func (*Manager) Resize(string, int64) error { return errUnsupported }

// Detach is only supported on Linux.
func (*Manager) Detach(string) error { return errUnsupported }

// DetachMatching is only supported on Linux.
func (*Manager) DetachMatching(string, string, string) error { return errUnsupported }

// Close is a no-op on non-Linux systems.
func (*Manager) Close() {}

// Fence is a no-op on non-Linux systems.
func (*Manager) Fence(string) error { return errUnsupported }

// SetCoalesceMemoryLimit is a no-op on non-Linux systems.
func (*Manager) SetCoalesceMemoryLimit(int64) {}

// IsBackingFile is only supported on Linux.
func (*Manager) IsBackingFile(string, string) (bool, error) { return false, errUnsupported }

// FindByBackingFile is only supported on Linux.
func (*Manager) FindByBackingFile(string) ([]Device, error) { return nil, errUnsupported }
