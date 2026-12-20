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
	"github.com/scclabs/loop-csi/pkg/nbddev"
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

// LUKS2 key-derivation parameters. argon2id with a bounded memory cost keeps
// luksOpen fast and predictable on busy nodes (cryptsetup's default
// benchmark-derived cost can reach 1 GiB and several seconds) while remaining
// a memory-hard KDF.
const (
	cryptPBKDF         = "argon2id"
	cryptPBKDFMemoryKB = "65536"
	cryptPBKDFParallel = "1"
	cryptIterTimeMS    = "200"

	// defaultMaxConcurrentCrypt caps concurrent Argon2id cryptsetup invocations
	// (luksFormat/open) to prevent memory spikes on nodes under burst publishes.
	defaultMaxConcurrentCrypt = 2
)

var defaultCryptSem = make(chan struct{}, defaultMaxConcurrentCrypt)

func acquireCryptSlot(ctx context.Context, sem chan struct{}) (func(), error) {
	if sem == nil {
		sem = defaultCryptSem
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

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
	Open(ctx context.Context, devPath, mapperName string, passphrase []byte, readOnly bool) (string, error)
	VerifyPassphrase(ctx context.Context, devPath string, passphrase []byte) error
	Close(ctx context.Context, mapperName string) error
	Resize(ctx context.Context, mapperName string) error
	IsOpen(mapperName string) bool
}

func mapperNameForVolume(id VolumeID) string {
	return mapperNameForDriverVolume("", id)
}

func mapperNameForDriverVolume(driverName string, id VolumeID) string {
	key := id.String()
	if driverName != "" && driverName != DefaultDriverName {
		key = driverName + "\x00" + key
	}
	sum := sha256.Sum256([]byte(key))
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
	if !loopdev.IsLoopDevicePath(devPath) && !nbddev.IsNBDDevicePath(devPath) {
		return fmt.Errorf("invalid backing block device %q", devPath)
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
	var cmd *exec.Cmd
	if r.cmdFactory != nil {
		cmd = r.cmdFactory(ctx, name, args...)
	} else {
		bin, err := resolveTrustedBinary(name)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		cmd = exec.CommandContext(ctx, bin, args...)
		cmd.Env = cleanExecEnv
	}
	cmd.WaitDelay = 5 * time.Second
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	return cmd, cancel, nil
}

func (r execCryptRunner) runBin(ctx context.Context, bin string, stdin []byte, args ...string) ([]byte, error) {
	cmd, cancel, err := r.buildCommand(ctx, stdin, bin, args...)
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, fmt.Errorf("%w: %w", ErrCryptUnsupported, err)
		}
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
	driverName  string
	runner      cryptRunner
	mapperDir   string
	sem         chan struct{}
	readSectors func(majMin string) (uint64, error)
}

func (m cryptManager) MapperName(id VolumeID) string {
	return mapperNameForDriverVolume(m.driverName, id)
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
	release, err := acquireCryptSlot(ctx, m.sem)
	if err != nil {
		return err
	}
	defer release()
	_, err = m.runner.runBin(
		ctx,
		cryptsetupBin,
		passphrase,
		"luksFormat", cryptTypeFlag, cryptLuks2, "--batch-mode",
		"--pbkdf", cryptPBKDF, "--pbkdf-memory", cryptPBKDFMemoryKB, "--pbkdf-parallel", cryptPBKDFParallel,
		"--iter-time", cryptIterTimeMS,
		cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath,
	)
	return err
}

func (m cryptManager) Open(ctx context.Context, devPath, mapperName string, passphrase []byte, readOnly bool) (string, error) {
	if err := validateCryptDevice(devPath); err != nil {
		return "", err
	}
	if err := validateMapperName(mapperName); err != nil {
		return "", err
	}
	if err := validatePassphrase(passphrase); err != nil {
		return "", err
	}
	release, err := acquireCryptSlot(ctx, m.sem)
	if err != nil {
		return "", err
	}
	defer release()
	// Disable kernel keyring so online NodeExpandVolume (which receives no CSI
	// secrets) can safely reload the active dm-crypt table size via dmsetup.
	args := []string{"open", cryptTypeFlag, cryptLuks2, cryptDisableKeyring}
	if readOnly {
		args = append(args, "--readonly")
	}
	args = append(args, cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath, mapperName)
	if _, err := m.runner.runBin(ctx, cryptsetupBin, passphrase, args...); err != nil {
		return "", err
	}
	return m.DevicePath(mapperName), nil
}

func (m cryptManager) VerifyPassphrase(ctx context.Context, devPath string, passphrase []byte) error {
	if err := validateCryptDevice(devPath); err != nil {
		return err
	}
	if err := validatePassphrase(passphrase); err != nil {
		return err
	}
	release, err := acquireCryptSlot(ctx, m.sem)
	if err != nil {
		return err
	}
	defer release()
	_, err = m.runner.runBin(
		ctx,
		cryptsetupBin,
		passphrase,
		"open", cryptTypeFlag, cryptLuks2, "--test-passphrase",
		cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, devPath,
	)
	return err
}

func (m cryptManager) Close(ctx context.Context, mapperName string) error {
	if err := validateMapperName(mapperName); err != nil {
		return err
	}
	if m.mapperDir != "" && !m.IsOpen(mapperName) {
		return nil
	}
	_, err := m.runner.runBin(ctx, cryptsetupBin, nil, "close", cryptArgEnd, mapperName)
	if err != nil && m.mapperDir != "" && !m.IsOpen(mapperName) {
		return nil
	}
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
	if _, err := m.runner.runBin(ctx, dmsetupBin, nil, "resume", cryptArgEnd, mapperName); err != nil {
		_, _ = m.runner.runBin(context.WithoutCancel(ctx), dmsetupBin, nil, "clear", cryptArgEnd, mapperName)
		return err
	}
	return nil
}

func (m cryptManager) backingSectors(majMin string) (uint64, error) {
	if m.readSectors != nil {
		return m.readSectors(majMin)
	}
	return readSysfsBlockSectors(majMin)
}

// buildResizedDMTable rewrites the length field of a single-target dm-crypt
// table line. The table contains the volume master key (--showkeys), so the
// parser operates purely on the caller's byte slice: no string conversions,
// no fmt of key material. Only the length/device/offset fields are copied out.
// The returned slice must be cleared by the caller.
func buildResizedDMTable(tableBytes []byte, readSectors func(string) (uint64, error)) ([]byte, bool, error) {
	line := bytes.TrimSpace(tableBytes)
	if len(line) == 0 || bytes.IndexByte(line, '\n') >= 0 {
		return nil, false, errors.New("unexpected dmsetup table output")
	}
	// Locate field boundaries without allocating per-field copies.
	var bounds [9][2]int
	n := 0
	for i := 0; i < len(line) && n < len(bounds); {
		for i < len(line) && isDMSpace(line[i]) {
			i++
		}
		if i >= len(line) {
			break
		}
		j := i
		for j < len(line) && !isDMSpace(line[j]) {
			j++
		}
		bounds[n] = [2]int{i, j}
		n++
		i = j
	}
	if n < 8 || !bytes.Equal(line[bounds[2][0]:bounds[2][1]], []byte("crypt")) {
		return nil, false, errors.New("unexpected dm-crypt table format")
	}
	field := func(k int) []byte { return line[bounds[k][0]:bounds[k][1]] }
	oldSectors, ok := parseASCIIUint(field(1))
	if !ok {
		return nil, false, errors.New("parse dm-crypt sectors")
	}
	majMin := string(field(6)) // major:minor, never key material
	if !isValidMajorMinor(majMin) {
		return nil, false, fmt.Errorf("invalid backing major:minor %q", majMin)
	}
	dataOffset, ok := parseASCIIUint(field(7))
	if !ok {
		return nil, false, errors.New("parse dm-crypt data offset")
	}
	totalSectors, err := readSectors(majMin)
	if err != nil {
		return nil, false, err
	}
	if totalSectors <= dataOffset {
		return nil, false, fmt.Errorf("backing sectors %d <= LUKS data offset %d", totalSectors, dataOffset)
	}
	newSectors := totalSectors - dataOffset
	if bytes.Contains(line, []byte("sector_size:4096")) {
		const sectorsPer4K = loopdev.DefaultBlockSize / 512
		newSectors &^= sectorsPer4K - 1
	}
	if newSectors <= oldSectors {
		return nil, false, nil
	}
	var num [20]byte
	newLen := strconv.AppendUint(num[:0], newSectors, 10)
	out := make([]byte, 0, len(line)+len(newLen)+1)
	out = append(out, line[:bounds[1][0]]...)
	out = append(out, newLen...)
	out = append(out, line[bounds[1][1]:]...)
	out = append(out, '\n')
	return out, true, nil
}

func isDMSpace(c byte) bool { return c == ' ' || c == '\t' }

func parseASCIIUint(b []byte) (uint64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	var v uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if v > (^uint64(0)-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return v, true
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
	if err == nil {
		return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	}
	// Fallback when /sys/dev/block hides loop/nbd devices (e.g. virtualized /sys).
	// Always verify major:minor via fstat so strided minor numbers (max_part>0)
	// can never read the size of a different block device.
	if majStr, minStr, ok := strings.Cut(majMin, ":"); ok {
		maj, mErr1 := strconv.ParseUint(majStr, 10, 32)
		minVal, mErr2 := strconv.ParseUint(minStr, 10, 32)
		if mErr1 == nil && mErr2 == nil {
			if sectors, found := readBlockSectorsByMajMin(uint32(maj), uint32(minVal)); found {
				return sectors, nil
			}
		}
	}
	return 0, fmt.Errorf("read backing block size for %s: %w", majMin, err)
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
