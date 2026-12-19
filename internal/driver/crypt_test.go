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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	testCryptLoopDev    = "/dev/loop0"
	testCryptPassphrase = "correct-horse-battery-staple"
	testCryptPool       = "shared"
	testCryptVolName    = "pvc-crypt"
	testCryptBadMapper  = "bad-name"
)

type recordedCryptCall struct {
	bin   string
	args  []string
	stdin []byte
}

type fakeCryptRunner struct {
	calls []recordedCryptCall
	fn    func(ctx context.Context, bin string, stdin []byte, args ...string) ([]byte, error)
}

func (f *fakeCryptRunner) runBin(ctx context.Context, bin string, stdin []byte, args ...string) ([]byte, error) {
	f.calls = append(f.calls, recordedCryptCall{
		bin:   bin,
		args:  slices.Clone(args),
		stdin: slices.Clone(stdin),
	})
	if f.fn != nil {
		return f.fn(ctx, bin, stdin, args...)
	}
	return nil, nil
}

type fakeExitError struct {
	code int
	msg  string
}

func (e fakeExitError) Error() string { return e.msg }
func (e fakeExitError) ExitCode() int { return e.code }

func TestCryptMapperNameAndValidation(t *testing.T) {
	mgr := cryptManager{}
	idA := VolumeID{Pool: testCryptPool, Name: "pvc-1"}
	idB := VolumeID{Pool: testCryptPool, Name: "pvc-2"}

	m1 := mgr.MapperName(idA)
	m2 := mgr.MapperName(idA)
	m3 := mgr.MapperName(idB)

	if m1 != m2 {
		t.Fatalf("MapperName not deterministic: %q != %q", m1, m2)
	}
	if m1 == m3 {
		t.Fatalf("MapperName collided for distinct volumes: %q", m1)
	}
	if !validMapperNameRe.MatchString(m1) {
		t.Fatalf("MapperName %q does not match %s", m1, validMapperNameRe)
	}
	if got := mgr.DevicePath(m1); got != "/dev/mapper/"+m1 {
		t.Fatalf("DevicePath = %q, want %q", got, "/dev/mapper/"+m1)
	}

	if err := validateMapperName(m1); err != nil {
		t.Fatalf("valid mapperName %q rejected: %v", m1, err)
	}
	for _, bad := range []string{
		"",
		"loop-csi-",
		"loop-csi-1234",
		"loop-csi-0123456789abcdef0",
		"loop-csi-0123456789ABCEDF",
		"loop-csi-0123456789abcdeg",
		"../loop-csi-0123456789abcdef",
		"other-0123456789abcdef",
	} {
		if err := validateMapperName(bad); err == nil {
			t.Errorf("validateMapperName(%q) succeeded", bad)
		}
		if mgr.IsOpen(bad) {
			t.Errorf("IsOpen(%q) returned true for invalid mapper name", bad)
		}
	}
}

func TestCryptManagerIsLuks(t *testing.T) {
	ctx := t.Context()
	runner := &fakeCryptRunner{}
	mgr := cryptManager{runner: runner}

	ok, err := mgr.IsLuks(ctx, testCryptLoopDev)
	if err != nil || !ok {
		t.Fatalf("IsLuks(0) = %v, %v; want true, nil", ok, err)
	}
	wantArgs := []string{"isLuks", cryptArgEnd, testCryptLoopDev}
	if len(runner.calls) != 1 || !slices.Equal(runner.calls[0].args, wantArgs) {
		t.Fatalf("IsLuks args = %+v, want %v", runner.calls, wantArgs)
	}

	runner.fn = func(context.Context, string, []byte, ...string) ([]byte, error) {
		return nil, fmt.Errorf("not luks: %w", fakeExitError{code: 1, msg: "exit status 1"})
	}
	ok, err = mgr.IsLuks(ctx, testCryptLoopDev)
	if err != nil || ok {
		t.Fatalf("IsLuks(1) = %v, %v; want false, nil", ok, err)
	}

	runner.fn = func(context.Context, string, []byte, ...string) ([]byte, error) {
		return nil, fmt.Errorf("io err: %w", fakeExitError{code: 4, msg: "exit status 4"})
	}
	if ok, err = mgr.IsLuks(ctx, testCryptLoopDev); err == nil || ok {
		t.Fatalf("IsLuks(4) = %v, %v; want false, error", ok, err)
	}
}

func TestCryptManagerFormatAndOpen(t *testing.T) {
	mapperName := mapperNameForVolume(VolumeID{Pool: testCryptPool, Name: testCryptVolName})
	pass := []byte(testCryptPassphrase)
	ctx := t.Context()
	runner := &fakeCryptRunner{}
	mgr := cryptManager{runner: runner}

	if err := mgr.Format(ctx, testCryptLoopDev, pass); err != nil {
		t.Fatalf("Format: %v", err)
	}
	wantFormatArgs := []string{"luksFormat", cryptTypeFlag, cryptLuks2, "--batch-mode",
		"--pbkdf", cryptPBKDF, "--pbkdf-memory", cryptPBKDFMemoryKB, "--pbkdf-parallel", cryptPBKDFParallel, "--iter-time", cryptIterTimeMS,
		cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, testCryptLoopDev}
	if !slices.Equal(runner.calls[0].args, wantFormatArgs) {
		t.Fatalf("Format args = %v, want %v", runner.calls[0].args, wantFormatArgs)
	}
	if !bytes.Equal(runner.calls[0].stdin, pass) {
		t.Fatalf("Format stdin mismatch")
	}
	for _, arg := range runner.calls[0].args {
		if strings.Contains(arg, testCryptPassphrase) {
			t.Fatalf("passphrase leaked into Format CLI args: %q", arg)
		}
	}

	devPath, err := mgr.Open(ctx, testCryptLoopDev, mapperName, pass, false)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if devPath != "/dev/mapper/"+mapperName {
		t.Fatalf("Open devPath = %q, want %q", devPath, "/dev/mapper/"+mapperName)
	}
	wantOpenArgs := []string{"open", cryptTypeFlag, cryptLuks2, cryptDisableKeyring, cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, testCryptLoopDev, mapperName}
	if !slices.Equal(runner.calls[1].args, wantOpenArgs) {
		t.Fatalf("Open args = %v, want %v", runner.calls[1].args, wantOpenArgs)
	}
	if !bytes.Equal(runner.calls[1].stdin, pass) {
		t.Fatalf("Open stdin mismatch")
	}
	for _, arg := range runner.calls[1].args {
		if strings.Contains(arg, testCryptPassphrase) {
			t.Fatalf("passphrase leaked into Open CLI args: %q", arg)
		}
	}

	// Read-only open passes --readonly to cryptsetup.
	if _, err := mgr.Open(ctx, testCryptLoopDev, mapperName, pass, true); err != nil {
		t.Fatalf("Open readOnly: %v", err)
	}
	wantROArgs := []string{"open", cryptTypeFlag, cryptLuks2, cryptDisableKeyring, "--readonly", cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, testCryptLoopDev, mapperName}
	if !slices.Equal(runner.calls[2].args, wantROArgs) {
		t.Fatalf("Open readOnly args = %v, want %v", runner.calls[2].args, wantROArgs)
	}
}

func TestCryptManagerCloseAndResize(t *testing.T) {
	mapperName := mapperNameForVolume(VolumeID{Pool: testCryptPool, Name: testCryptVolName})
	ctx := t.Context()
	const sampleKey = "0123456789abcdef0123456789abcdef"
	runner := &fakeCryptRunner{
		fn: func(_ context.Context, bin string, _ []byte, args ...string) ([]byte, error) {
			if bin == dmsetupBin && len(args) > 0 && args[0] == "table" {
				return []byte("0 2064384 crypt aes-xts-plain64 " + sampleKey + " 0 7:1 32768 1 sector_size:4096\n"), nil
			}
			return nil, nil
		},
	}
	var sectors uint64 = 4194304 // 2 GiB
	mgr := cryptManager{
		runner:      runner,
		readSectors: func(majMin string) (uint64, error) { return sectors, nil },
	}

	if err := mgr.Resize(ctx, mapperName); err != nil {
		t.Fatalf("Resize: %v", err)
	}
	if len(runner.calls) != 3 {
		t.Fatalf("Resize expected 3 dmsetup calls (table/reload/resume), got %d: %+v", len(runner.calls), runner.calls)
	}
	if runner.calls[0].bin != dmsetupBin || !slices.Equal(runner.calls[0].args, []string{"table", "--showkeys", cryptArgEnd, mapperName}) {
		t.Fatalf("Resize table call = %+v", runner.calls[0])
	}
	if runner.calls[1].bin != dmsetupBin || !slices.Equal(runner.calls[1].args, []string{"reload", cryptArgEnd, mapperName}) {
		t.Fatalf("Resize reload call = %+v", runner.calls[1])
	}
	wantTable := "0 4161536 crypt aes-xts-plain64 " + sampleKey + " 0 7:1 32768 1 sector_size:4096\n"
	if string(runner.calls[1].stdin) != wantTable {
		t.Fatalf("Resize reload stdin = %q, want %q", string(runner.calls[1].stdin), wantTable)
	}
	if runner.calls[2].bin != dmsetupBin || !slices.Equal(runner.calls[2].args, []string{"resume", cryptArgEnd, mapperName}) {
		t.Fatalf("Resize resume call = %+v", runner.calls[2])
	}

	// Idempotent when already at or above target size.
	runner.calls = nil
	sectors = 2097152 // 1 GiB -> 2064384 data sectors
	if err := mgr.Resize(ctx, mapperName); err != nil {
		t.Fatalf("idempotent Resize: %v", err)
	}
	if len(runner.calls) != 1 {
		t.Fatalf("expected only table call when size unchanged, got %d", len(runner.calls))
	}

	runner.calls = nil
	if err := mgr.Close(ctx, mapperName); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !slices.Equal(runner.calls[0].args, []string{"close", cryptArgEnd, mapperName}) {
		t.Fatalf("Close args = %v", runner.calls[0].args)
	}
}

func TestCryptManagerRejectsInvalidInputs(t *testing.T) {
	mapperName := mapperNameForVolume(VolumeID{Pool: testCryptPool, Name: testCryptVolName})
	pass := []byte(testCryptPassphrase)
	ctx := t.Context()
	runner := &fakeCryptRunner{}
	mgr := cryptManager{runner: runner}

	for _, badDev := range []string{"", "/dev/nvme0n1", "/dev/loopx", "/dev/loop1p1", "/tmp/loop1"} {
		if _, err := mgr.IsLuks(ctx, badDev); err == nil {
			t.Errorf("IsLuks accepted %q", badDev)
		}
		if err := mgr.Format(ctx, badDev, pass); err == nil {
			t.Errorf("Format accepted %q", badDev)
		}
		if _, err := mgr.Open(ctx, badDev, mapperName, pass, false); err == nil {
			t.Errorf("Open accepted %q", badDev)
		}
	}
	if err := mgr.Format(ctx, testCryptLoopDev, nil); err == nil {
		t.Error("Format accepted empty passphrase")
	}
	if _, err := mgr.Open(ctx, testCryptLoopDev, mapperName, []byte{}, false); err == nil {
		t.Error("Open accepted empty passphrase")
	}
	if _, err := mgr.Open(ctx, testCryptLoopDev, testCryptBadMapper, pass, false); err == nil {
		t.Error("Open accepted bad mapperName")
	}
	if err := mgr.Close(ctx, testCryptBadMapper); err == nil {
		t.Error("Close accepted bad mapperName")
	}
	if err := mgr.Resize(ctx, testCryptBadMapper); err == nil {
		t.Error("Resize accepted bad mapperName")
	}
	if len(runner.calls) != 0 {
		t.Fatalf("runner invoked on invalid inputs: %+v", runner.calls)
	}
}

func TestCryptManagerIsOpen(t *testing.T) {
	mapperName := mapperNameForVolume(VolumeID{Pool: testCryptPool, Name: testCryptVolName})
	mapperDir := t.TempDir()
	mgr := cryptManager{mapperDir: mapperDir}
	if mgr.IsOpen(mapperName) {
		t.Fatal("IsOpen returned true for absent mapper")
	}
	dmTarget := filepath.Join(t.TempDir(), "dm-0")
	if err := os.WriteFile(dmTarget, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(mapperDir, mapperName)
	if err := os.Symlink(dmTarget, link); err != nil {
		t.Fatal(err)
	}
	if !mgr.IsOpen(mapperName) {
		t.Fatal("IsOpen returned false for symlink to existing dm device")
	}
	_ = os.Remove(dmTarget)
	if mgr.IsOpen(mapperName) {
		t.Fatal("IsOpen returned true for dangling symlink")
	}
}

func TestExecCryptRunnerBuildAndRedaction(t *testing.T) {
	ctx := t.Context()
	pass := []byte(testCryptPassphrase)
	r := execCryptRunner{}

	if _, _, err := r.buildCommand(ctx, pass, "rm", "-rf", "/"); err == nil {
		t.Fatal("expected non-allowlisted command to fail")
	}

	if _, err := resolveTrustedBinary(cryptsetupBin); err != nil {
		if _, _, bErr := r.buildCommand(ctx, pass, cryptsetupBin, "isLuks"); !errors.Is(bErr, exec.ErrNotFound) {
			t.Fatalf("buildCommand without trusted cryptsetup = %v, want ErrNotFound", bErr)
		}
		r = execCryptRunner{cmdFactory: func(c context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(c, name, args...)
		}}
	}
	cmd, cancel, err := r.buildCommand(ctx, pass, cryptsetupBin, "luksFormat", cryptTypeFlag, cryptLuks2, cryptKeyFileFlag, cryptKeyStdin, cryptArgEnd, testCryptLoopDev)
	if err != nil {
		t.Fatalf("buildCommand: %v", err)
	}
	defer cancel()

	if cmd.WaitDelay != 5*time.Second {
		t.Errorf("WaitDelay = %s, want 5s", cmd.WaitDelay)
	}
	if cmd.Stdin == nil {
		t.Fatal("expected cmd.Stdin to be populated")
	}
	stdinBytes, err := io.ReadAll(cmd.Stdin)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stdinBytes, pass) {
		t.Fatalf("cmd.Stdin = %q, want %q", stdinBytes, pass)
	}
	for _, arg := range cmd.Args {
		if strings.Contains(arg, testCryptPassphrase) {
			t.Fatalf("passphrase found in cmd.Args: %q", arg)
		}
	}

	// Execute subprocess helper to verify real Stdin delivery, exit code 1, and error redaction.
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	helperRunner := func(exitCode int, echoSecret bool) execCryptRunner {
		return execCryptRunner{
			cmdFactory: func(c context.Context, _ string, args ...string) *exec.Cmd {
				helperArgs := append([]string{"-test.run=TestCryptHelperProcess", cryptArgEnd}, args...)
				hc := exec.CommandContext(c, exe, helperArgs...)
				hc.Env = append(os.Environ(),
					"GO_WANT_HELPER_PROCESS=1",
					"GO_HELPER_EXIT_CODE="+strconv.Itoa(exitCode),
					"GO_HELPER_ECHO_SECRET="+strconv.FormatBool(echoSecret),
				)
				return hc
			},
		}
	}

	// Missing binary translates to ErrCryptUnsupported.
	missingRunner := execCryptRunner{
		cmdFactory: func(c context.Context, _ string, args ...string) *exec.Cmd {
			return exec.CommandContext(c, "nonexistent-cryptsetup-binary-xyz", args...)
		},
	}
	if _, err := (cryptManager{runner: missingRunner}).IsLuks(ctx, testCryptLoopDev); !errors.Is(err, ErrCryptUnsupported) {
		t.Errorf("missing cryptsetup = %v, want ErrCryptUnsupported", err)
	}

	// Subprocess IsLuks exit 1 -> (false, nil).
	ok, err := (cryptManager{runner: helperRunner(1, false)}).IsLuks(ctx, testCryptLoopDev)
	if err != nil || ok {
		t.Errorf("helper IsLuks(1) = %v, %v; want false, nil", ok, err)
	}

	// Subprocess failure echoing secret -> secret redacted from error!
	err = (cryptManager{runner: helperRunner(2, true)}).Format(ctx, testCryptLoopDev, pass)
	if err == nil {
		t.Fatal("expected Format error on exit code 2")
	}
	if strings.Contains(err.Error(), testCryptPassphrase) {
		t.Fatalf("passphrase leaked into error string: %v", err)
	}
	if !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected redacted marker in error: %v", err)
	}

	// Non-Linux NewCryptManager returns ErrCryptUnsupported.
	if runtime.GOOS != "linux" {
		m := NewCryptManager()
		sampleMapper := mapperNameForVolume(VolumeID{Pool: testCryptPool, Name: "v"})
		if _, err := m.IsLuks(ctx, testCryptLoopDev); !errors.Is(err, ErrCryptUnsupported) {
			t.Errorf("non-Linux IsLuks = %v", err)
		}
		if err := m.Format(ctx, testCryptLoopDev, pass); !errors.Is(err, ErrCryptUnsupported) {
			t.Errorf("non-Linux Format = %v", err)
		}
		if _, err := m.Open(ctx, testCryptLoopDev, sampleMapper, pass, false); !errors.Is(err, ErrCryptUnsupported) {
			t.Errorf("non-Linux Open = %v", err)
		}
		if err := m.Close(ctx, sampleMapper); !errors.Is(err, ErrCryptUnsupported) {
			t.Errorf("non-Linux Close = %v", err)
		}
		if err := m.Resize(ctx, sampleMapper); !errors.Is(err, ErrCryptUnsupported) {
			t.Errorf("non-Linux Resize = %v", err)
		}
		if m.IsOpen(sampleMapper) {
			t.Error("non-Linux IsOpen returned true")
		}
	}
}

func TestCryptHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
	}
	code, _ := strconv.Atoi(os.Getenv("GO_HELPER_EXIT_CODE"))
	stdinBytes, _ := io.ReadAll(os.Stdin)
	if os.Getenv("GO_HELPER_ECHO_SECRET") == "true" {
		_, _ = fmt.Fprintf(os.Stderr, "failed key: %s\n", string(stdinBytes))
	}
	os.Exit(code)
}

func TestBuildResizedDMTableBytes(t *testing.T) {
	key := "aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899"
	table := []byte("0 2048 crypt aes-xts-plain64 " + key + " 0 7:3 32768 1 allow_discards\n")
	read := func(string) (uint64, error) { return 1 << 20, nil }
	out, changed, err := buildResizedDMTable(table, read)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	want := "0 1015808 crypt aes-xts-plain64 " + key + " 0 7:3 32768 1 allow_discards\n"
	if string(out) != want {
		t.Fatalf("table = %q, want %q", out, want)
	}
	if _, changed, err := buildResizedDMTable(table, func(string) (uint64, error) { return 2048 + 32768, nil }); err != nil || changed {
		t.Fatalf("same size changed=%v err=%v", changed, err)
	}
	for _, bad := range []string{"", "0 x crypt a b 0 7:3 1", "0 1 linear a b 0 7:3 1", "0 1 crypt a b 0 bad 1", "0 1 crypt a b 0 7:3 1\n0 1 crypt"} {
		if _, _, err := buildResizedDMTable([]byte(bad), read); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func FuzzBuildResizedDMTable(f *testing.F) {
	f.Add([]byte("0 2048 crypt aes-xts-plain64 :64:logon:k 0 7:3 32768\n"), uint64(1<<20))
	f.Add([]byte("0 1 crypt a b 0 7:3 18446744073709551615"), uint64(5))
	f.Fuzz(func(t *testing.T, table []byte, total uint64) {
		out, changed, err := buildResizedDMTable(table, func(string) (uint64, error) { return total, nil })
		if err != nil {
			return
		}
		if changed && (len(out) == 0 || out[len(out)-1] != '\n') {
			t.Fatalf("changed table must be newline-terminated: %q", out)
		}
	})
}
