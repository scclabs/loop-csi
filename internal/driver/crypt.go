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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"time"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

const (
	devMapperDir     = "/dev/mapper"
	mapperNamePrefix = "loop-csi-"
	cryptsetupBin    = "cryptsetup"
	cryptArgEnd      = "--"
	cryptTypeFlag    = "--type"
	cryptLuks2       = "luks2"
	cryptKeyFileFlag = "--key-file"
	cryptKeyStdin    = "-"
)

var validMapperNameRe = regexp.MustCompile("^" + mapperNamePrefix + "[a-f0-9]{16}$")

// ErrCryptUnsupported indicates LUKS2 encryption via cryptsetup is unavailable
// on this host.
var ErrCryptUnsupported = errors.New("LUKS2 encryption is not supported")

// CryptManager manages LUKS2 block device encryption above attached loop devices.
type CryptManager interface {
	MapperName(id VolumeID) string
	DevicePath(mapperName string) string
	IsLuks(ctx context.Context, devPath string) (bool, error)
	Format(ctx context.Context, devPath string, passphrase []byte) error
	Open(ctx context.Context, devPath, mapperName string, passphrase []byte) (string, error)
	Close(ctx context.Context, mapperName string) error
	Resize(ctx context.Context, mapperName string) error
	IsOpen(mapperName string) bool
}

func mapperNameForVolume(id VolumeID) string {
	sum := sha256.Sum256([]byte(id.String()))
	return mapperNamePrefix + hex.EncodeToString(sum[:8])
}

func mapperDevicePath(mapperName string) string {
	return devMapperDir + "/" + mapperName
}

func validateMapperName(mapperName string) error {
	if !validMapperNameRe.MatchString(mapperName) {
		return fmt.Errorf("invalid mapper name %q", mapperName)
	}
	return nil
}

func validateCryptDevice(devPath string) error {
	if !loopdev.IsLoopDevicePath(devPath) {
		return fmt.Errorf("invalid loop device %q", devPath)
	}
	return nil
}

func validatePassphrase(passphrase []byte) error {
	if len(passphrase) == 0 {
		return errors.New("passphrase must not be empty")
	}
	return nil
}

type cryptRunner interface {
	run(ctx context.Context, stdin []byte, args ...string) error
}

type execCryptRunner struct {
	cmdFactory func(ctx context.Context, name string, args ...string) *exec.Cmd
}

func (r execCryptRunner) buildCommand(ctx context.Context, stdin []byte, name string, args ...string) (*exec.Cmd, context.CancelFunc, error) {
	if name != cryptsetupBin {
		return nil, nil, fmt.Errorf("command %q is not allowlisted", name)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cancel := func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, DefaultExecTimeout)
	}
	factory := exec.CommandContext
	if r.cmdFactory != nil {
		factory = r.cmdFactory
	}
	cmd := factory(ctx, name, args...)
	cmd.WaitDelay = 5 * time.Second
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	return cmd, cancel, nil
}

func (r execCryptRunner) run(ctx context.Context, stdin []byte, args ...string) error {
	cmd, cancel, err := r.buildCommand(ctx, stdin, cryptsetupBin, args...)
	if err != nil {
		return err
	}
	defer cancel()
	out, err := cmd.CombinedOutput()
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return fmt.Errorf("%w: %w", ErrCryptUnsupported, err)
		}
		sanitized := sanitizeCryptOutput(out, stdin)
		if len(sanitized) > 0 {
			return fmt.Errorf("%s %v: %w: %s", cryptsetupBin, args, err, sanitized)
		}
		return fmt.Errorf("%s %v: %w", cryptsetupBin, args, err)
	}
	return nil
}

func sanitizeCryptOutput(out, secret []byte) []byte {
	trimmed := bytes.TrimSpace(out)
	if len(secret) > 0 && bytes.Contains(trimmed, secret) {
		return bytes.ReplaceAll(trimmed, secret, []byte("[REDACTED]"))
	}
	return trimmed
}

type cryptExitCoder interface {
	error
	ExitCode() int
}

func cryptExitCode(err error) int {
	if err == nil {
		return 0
	}
	if ec, ok := errors.AsType[cryptExitCoder](err); ok {
		return ec.ExitCode()
	}
	return -1
}

type cryptManager struct {
	runner    cryptRunner
	mapperDir string
}

func (cryptManager) MapperName(id VolumeID) string {
	return mapperNameForVolume(id)
}

func (cryptManager) DevicePath(mapperName string) string {
	return mapperDevicePath(mapperName)
}

func (m cryptManager) IsLuks(ctx context.Context, devPath string) (bool, error) {
	if err := validateCryptDevice(devPath); err != nil {
		return false, err
	}
	err := m.runner.run(ctx, nil, "isLuks", cryptArgEnd, devPath)
	if err == nil {
		return true, nil
	}
	if cryptExitCode(err) == 1 {
		return false, nil
	}
	return false, err
}

func (m cryptManager) Format(ctx context.Context, devPath string, passphrase []byte) error {
	if err := validateCryptDevice(devPath); err != nil {
		return err
	}
	if err := validatePassphrase(passphrase); err != nil {
		return err
	}
	return m.runner.run(
		ctx,
		passphrase,
		"luksFormat", cryptTypeFlag, cryptLuks2, "--batch-mode", cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath,
	)
}

func (m cryptManager) Open(ctx context.Context, devPath, mapperName string, passphrase []byte) (string, error) {
	if err := validateCryptDevice(devPath); err != nil {
		return "", err
	}
	if err := validateMapperName(mapperName); err != nil {
		return "", err
	}
	if err := validatePassphrase(passphrase); err != nil {
		return "", err
	}
	if err := m.runner.run(
		ctx,
		passphrase,
		"open", cryptTypeFlag, cryptLuks2, cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath, mapperName,
	); err != nil {
		return "", err
	}
	return m.DevicePath(mapperName), nil
}

func (m cryptManager) Close(ctx context.Context, mapperName string) error {
	if err := validateMapperName(mapperName); err != nil {
		return err
	}
	return m.runner.run(ctx, nil, "close", cryptArgEnd, mapperName)
}

func (m cryptManager) Resize(ctx context.Context, mapperName string) error {
	if err := validateMapperName(mapperName); err != nil {
		return err
	}
	return m.runner.run(ctx, nil, "resize", cryptArgEnd, mapperName)
}

func (m cryptManager) IsOpen(mapperName string) bool {
	if err := validateMapperName(mapperName); err != nil {
		return false
	}
	dir := m.mapperDir
	if dir == "" {
		dir = devMapperDir
	}
	_, err := os.Stat(filepath.Join(dir, mapperName))
	return err == nil
}
