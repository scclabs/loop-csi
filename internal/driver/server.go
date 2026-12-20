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
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime/debug"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// IdentityServer implements the CSI identity service.
type IdentityServer struct {
	csi.UnimplementedIdentityServer
	// Name is the CSI driver name returned by GetPluginInfo. Empty defaults to
	// DefaultDriverName.
	Name    string
	Version string
	// Ready, when set, is checked by Probe; an error reports the plugin not
	// ready (and fails the livenessprobe sidecar).
	Ready func() error
	// EnableTopology advertises VOLUME_ACCESSIBILITY_CONSTRAINTS in
	// GetPluginCapabilities when true.
	EnableTopology bool
}

// GetPluginInfo returns the driver name.
func (i *IdentityServer) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	name := i.Name
	if name == "" {
		name = DefaultDriverName
	}
	return &csi.GetPluginInfoResponse{Name: name, VendorVersion: i.Version}, nil
}

// GetPluginCapabilities advertises the controller service, online expansion,
// and optionally volume accessibility constraints (topology).
func (i *IdentityServer) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	caps := []*csi.PluginCapability{
		{Type: &csi.PluginCapability_Service_{Service: &csi.PluginCapability_Service{Type: csi.PluginCapability_Service_CONTROLLER_SERVICE}}},
		{Type: &csi.PluginCapability_VolumeExpansion_{VolumeExpansion: &csi.PluginCapability_VolumeExpansion{Type: csi.PluginCapability_VolumeExpansion_ONLINE}}},
	}
	if i.EnableTopology {
		caps = append(caps, &csi.PluginCapability{
			Type: &csi.PluginCapability_Service_{
				Service: &csi.PluginCapability_Service{Type: csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS},
			},
		})
	}
	return &csi.GetPluginCapabilitiesResponse{Capabilities: caps}, nil
}

// Probe reports readiness.
func (i *IdentityServer) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	if i.Ready != nil {
		if err := i.Ready(); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	return &csi.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}

// ServeOptions configures optional CSI server instrumentation.
type ServeOptions struct {
	Metrics *Metrics
}

// ServeWithOptions listens on a unix:// endpoint and serves the given services
// until ctx is cancelled, applying opts. The logger is read from ctx via
// logr.FromContextOrDiscard.
func ServeWithOptions(ctx context.Context, endpoint string, identity csi.IdentityServer,
	controller csi.ControllerServer, node csi.NodeServer, opts ServeOptions) error {
	log := logr.FromContextOrDiscard(ctx)
	if ctx.Err() != nil {
		return nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "unix" {
		return fmt.Errorf("endpoint %q must be unix:///path", endpoint)
	}
	if u.Host != "" && u.Path != "" {
		return fmt.Errorf("endpoint %q must use unix:///path (unexpected host %q)", endpoint, u.Host)
	}
	path := u.Path
	if path == "" {
		path = u.Host
	}
	if path == "" {
		return fmt.Errorf("endpoint %q must specify a socket path", endpoint)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	if st, err := os.Lstat(path); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("endpoint path %q exists and is not a unix socket", path)
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	lis, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = lis.Close()
		return err
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(logInterceptor(log, opts.Metrics)))
	csi.RegisterIdentityServer(srv, identity)
	if controller != nil {
		csi.RegisterControllerServer(srv, controller)
	}
	if node != nil {
		csi.RegisterNodeServer(srv, node)
	}
	const (
		grpcGracefulStopTimeout = 15 * time.Second
		grpcForceStopDrain      = 2 * time.Second
	)
	serveDone := make(chan struct{})
	stopDone := make(chan struct{})
	defer close(serveDone)
	go func() {
		defer close(stopDone)
		select {
		case <-ctx.Done():
		case <-serveDone:
			return
		}
		stopped := make(chan struct{})
		go func() {
			srv.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(grpcGracefulStopTimeout):
			log.Info("GracefulStop timed out; forcing gRPC server stop", "timeout", grpcGracefulStopTimeout)
			srv.Stop()
			timer := time.NewTimer(grpcForceStopDrain)
			select {
			case <-stopped:
				timer.Stop()
			case <-timer.C:
			}
		}
	}()
	log.Info("Serving CSI", "endpoint", endpoint)
	serveErr := srv.Serve(lis)
	if ctx.Err() != nil {
		<-stopDone
		if errors.Is(serveErr, grpc.ErrServerStopped) {
			return nil
		}
	}
	return serveErr
}

func logInterceptor(log logr.Logger, metrics *Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		defer func() {
			if r := recover(); r != nil {
				elapsed := time.Since(start)
				err = status.Error(codes.Internal, "internal server error")
				resp = nil
				metrics.ObserveRPC(info.FullMethod, codes.Internal.String(), elapsed)
				log.Error(fmt.Errorf("panic: %v", r), "Recovered panic in CSI handler",
					"method", info.FullMethod, "stack", string(debug.Stack()))
			}
		}()
		resp, err = handler(ctx, req)
		elapsed := time.Since(start)
		metrics.ObserveRPC(info.FullMethod, status.Code(err).String(), elapsed)
		l := log.WithValues("method", info.FullMethod, "duration", elapsed.Round(time.Millisecond).String())
		switch {
		case expectedRefusal(err):
			// Kubelet and the sidecars retry these until the volume is free;
			// they are not failures of the driver.
			l.Info("CSI call refused", "code", status.Code(err).String(), "reason", status.Convert(err).Message())
		case err != nil:
			l.Error(err, "CSI call failed")
		case isQuiet(info.FullMethod):
			l.V(4).Info("CSI call")
		default:
			l.V(2).Info("CSI call")
		}
		return resp, err
	}
}

func expectedRefusal(err error) bool {
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.Aborted, codes.AlreadyExists:
		return true
	}
	return false
}

func isQuiet(method string) bool {
	switch method {
	case "/csi.v1.Identity/Probe", "/csi.v1.Node/NodeGetCapabilities", "/csi.v1.Node/NodeGetVolumeStats",
		"/csi.v1.Identity/GetPluginInfo", "/csi.v1.Identity/GetPluginCapabilities":
		return true
	}
	return false
}
