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
	"strconv"
	"strings"
	"time"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

const (
	devMapperDir        = "/dev/mapper"
	mapperNamePrefix    = "loop-csi-"
	cryptsetupBin       = "cryptsetup"
	dmsetupBin          = "dmsetup"
	cryptArgEnd         = "--"
	cryptTypeFlag       = "--type"
	cryptLuks2          = "luks2"
	cryptDisableKeyring = "--disable-keyring"
	cryptKeyFileFlag    = "--key-file"
	cryptKeyStdin       = "-"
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
	runBin(ctx context.Context, bin string, stdin []byte, args ...string) ([]byte, error)
}

type execCryptRunner struct {
	cmdFactory func(ctx context.Context, name string, args ...string) *exec.Cmd
}

func (r execCryptRunner) buildCommand(ctx context.Context, stdin []byte, name string, args ...string) (*exec.Cmd, context.CancelFunc, error) {
	if name != cryptsetupBin && name != dmsetupBin {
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

func (r execCryptRunner) runBin(ctx context.Context, bin string, stdin []byte, args ...string) ([]byte, error) {
	cmd, cancel, err := r.buildCommand(ctx, stdin, bin, args...)
	if err != nil {
		return nil, err
	}
	defer cancel()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, fmt.Errorf("%w: %w", ErrCryptUnsupported, err)
		}
		if bin == dmsetupBin {
			return nil, fmt.Errorf("%s %s: %w", bin, dmSafeSummary(args), err)
		}
		sanitized := sanitizeCryptOutput(stderr.Bytes(), stdin)
		if len(sanitized) > 0 {
			return nil, fmt.Errorf("%s %v: %w: %s", bin, args, err, sanitized)
		}
		return nil, fmt.Errorf("%s %v: %w", bin, args, err)
	}
	return out, nil
}

func dmSafeSummary(args []string) string {
	if len(args) > 0 {
		return args[0]
	}
	return ""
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
	runner      cryptRunner
	mapperDir   string
	readSectors func(majMin string) (uint64, error)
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
	_, err := m.runner.runBin(ctx, cryptsetupBin, nil, "isLuks", cryptArgEnd, devPath)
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
	_, err := m.runner.runBin(
		ctx,
		cryptsetupBin,
		passphrase,
		"luksFormat", cryptTypeFlag, cryptLuks2, "--batch-mode", cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath,
	)
	return err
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
	// Disable kernel keyring so online NodeExpandVolume (which receives no CSI
	// secrets) can safely reload the active dm-crypt table size via dmsetup.
	if _, err := m.runner.runBin(
		ctx,
		cryptsetupBin,
		passphrase,
		"open", cryptTypeFlag, cryptLuks2, cryptDisableKeyring, cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath, mapperName,
	); err != nil {
		return "", err
	}
	return m.DevicePath(mapperName), nil
}

func (m cryptManager) Close(ctx context.Context, mapperName string) error {
	if err := validateMapperName(mapperName); err != nil {
		return err
	}
	_, err := m.runner.runBin(ctx, cryptsetupBin, nil, "close", cryptArgEnd, mapperName)
	return err
}

func (m cryptManager) Resize(ctx context.Context, mapperName string) error {
	if err := validateMapperName(mapperName); err != nil {
		return err
	}
	tableBytes, err := m.runner.runBin(ctx, dmsetupBin, nil, "table", "--showkeys", cryptArgEnd, mapperName)
	if err != nil {
		return err
	}
	defer clear(tableBytes)

	newTable, changed, err := buildResizedDMTable(tableBytes, m.backingSectors)
	if err != nil || !changed {
		return err
	}
	defer clear(newTable)

	if _, err := m.runner.runBin(ctx, dmsetupBin, newTable, "reload", cryptArgEnd, mapperName); err != nil {
		return err
	}
	_, err = m.runner.runBin(ctx, dmsetupBin, nil, "resume", cryptArgEnd, mapperName)
	return err
}

func (m cryptManager) backingSectors(majMin string) (uint64, error) {
	if m.readSectors != nil {
		return m.readSectors(majMin)
	}
	return readSysfsBlockSectors(majMin)
}

func buildResizedDMTable(tableBytes []byte, readSectors func(string) (uint64, error)) ([]byte, bool, error) {
	line := strings.TrimSpace(string(tableBytes))
	if line == "" || strings.ContainsRune(line, '\n') {
		return nil, false, errors.New("unexpected dmsetup table output")
	}
	fields := strings.Fields(line)
	if len(fields) < 8 || fields[2] != "crypt" {
		return nil, false, errors.New("unexpected dm-crypt table format")
	}
	oldSectors, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return nil, false, fmt.Errorf("parse dm-crypt sectors: %w", err)
	}
	majMin := fields[6]
	if !isValidMajorMinor(majMin) {
		return nil, false, fmt.Errorf("invalid backing major:minor %q", majMin)
	}
	dataOffset, err := strconv.ParseUint(fields[7], 10, 64)
	if err != nil {
		return nil, false, fmt.Errorf("parse dm-crypt data offset: %w", err)
	}
	totalSectors, err := readSectors(majMin)
	if err != nil {
		return nil, false, err
	}
	if totalSectors <= dataOffset {
		return nil, false, fmt.Errorf("backing sectors %d <= LUKS data offset %d", totalSectors, dataOffset)
	}
	newSectors := totalSectors - dataOffset
	if newSectors <= oldSectors {
		return nil, false, nil
	}
	fields[1] = strconv.FormatUint(newSectors, 10)
	return []byte(strings.Join(fields, " ") + "\n"), true, nil
}

func isValidMajorMinor(s string) bool {
	maj, minStr, ok := strings.Cut(s, ":")
	if !ok || maj == "" || minStr == "" {
		return false
	}
	return isASCIIUint(maj) && isASCIIUint(minStr)
}

func isASCIIUint(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func readSysfsBlockSectors(majMin string) (uint64, error) {
	if !isValidMajorMinor(majMin) {
		return 0, fmt.Errorf("invalid major:minor %q", majMin)
	}
	b, err := os.ReadFile("/sys/dev/block/" + majMin + "/size")
	if err != nil {
		return 0, fmt.Errorf("read backing block size for %s: %w", majMin, err)
	}
	return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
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
