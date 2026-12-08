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
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPollFreezeEBUSYReportsError(t *testing.T) {
	dir := t.TempDir()
	h := &fakeHost{freezeErr: syscall.EBUSY}
	n := &NodeServer{NodeID: "node-a", Host: h, Log: logr.Discard()}
	v := &nodeVolume{VolumeID: "p/v", Mount: filepath.Join(dir, "mnt"), Lease: filepath.Join(dir, LeaseName)}
	req, _ := json.Marshal(freezeRequest{ID: testFreezeReqID, DurationMs: 1000})
	if err := os.WriteFile(freezeReqPath(dir), req, 0o600); err != nil {
		t.Fatal(err)
	}
	w := &freezeWatcher{}
	n.pollFreeze(v, w)
	if w.id != "" {
		t.Fatalf("watcher took ownership of a foreign freeze: %q", w.id)
	}
	ack, err := readFreezeAck(freezeAckPath(dir))
	if err != nil || ack == nil || ack.ID != testFreezeReqID || ack.Error == "" {
		t.Fatalf("ack = %+v, %v; want error ack", ack, err)
	}
	frozen, managed, err := waitForFreezeAck(t.Context(), freezeAckPath(dir), testFreezeReqID, 100*time.Millisecond)
	if frozen || managed || !errors.Is(err, ErrFreezeFailed) {
		t.Fatalf("waitForFreezeAck = %v, %v, %v; want ErrFreezeFailed", frozen, managed, err)
	}
	if code := status.Code(mapCopyError(err, true)); code != codes.Aborted {
		t.Fatalf("mapCopyError code = %v, want Aborted", code)
	}
}

const testFreezeReqID = "req-ebusy"
