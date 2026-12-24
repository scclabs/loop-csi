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

package nbddev

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	nbdMajor = 43

	nbdRequestMagic = 0x25609513
	nbdReplyMagic   = 0x67446698

	nbdCmdRead        = 0
	nbdCmdWrite       = 1
	nbdCmdDisc        = 2
	nbdCmdFlush       = 3
	nbdCmdTrim        = 4
	nbdCmdWriteZeroes = 6

	nbdCmdFlagFUA    = 1 << 0
	nbdCmdFlagNoHole = 1 << 1

	// Standard NBD wire error codes (NBD protocol specification).
	nbdErrPerm     uint32 = 1
	nbdErrIO       uint32 = 5
	nbdErrNoMem    uint32 = 12
	nbdErrInval    uint32 = 22
	nbdErrNoSpc    uint32 = 28
	nbdErrOverflow uint32 = 75
	nbdErrNotSup   uint32 = 95
	nbdErrShutdown uint32 = 108

	nbdFlagHasFlags        = 1 << 0
	nbdFlagReadOnly        = 1 << 1
	nbdFlagSendFlush       = 1 << 2
	nbdFlagSendFUA         = 1 << 3
	nbdFlagSendTrim        = 1 << 5
	nbdFlagSendWriteZeroes = 1 << 6
	nbdFlagCanMultiConn    = 1 << 8

	// NBD ioctls (include/uapi/linux/nbd.h).
	nbdIoctlSetSock       = nbdIoctlNone | 0xab00
	nbdIoctlSetBlksize    = nbdIoctlNone | 0xab01
	nbdIoctlDoIt          = nbdIoctlNone | 0xab03
	nbdIoctlClearSock     = nbdIoctlNone | 0xab04
	nbdIoctlClearQue      = nbdIoctlNone | 0xab05
	nbdIoctlSetSizeBlocks = nbdIoctlNone | 0xab07
	nbdIoctlDisconnect    = nbdIoctlNone | 0xab08
	nbdIoctlSetTimeout    = nbdIoctlNone | 0xab09
	nbdIoctlSetFlags      = nbdIoctlNone | 0xab0a

	// NBD generic netlink commands (include/uapi/linux/nbd-netlink.h).
	nbdNLCmdConnect     = 1
	nbdNLCmdDisconnect  = 2
	nbdNLCmdReconfigure = 3

	// NBD generic netlink attributes.
	nbdAttrIndex           = 1
	nbdAttrSizeBytes       = 2
	nbdAttrBlockSizeBytes  = 3
	nbdAttrTimeout         = 4
	nbdAttrServerFlags     = 5
	nbdAttrClientFlags     = 6
	nbdAttrSockets         = 7
	nbdAttrDeadConnTimeout = 8
	nbdAttrBackendID       = 10

	nbdSockItem = 1
	nbdSockFD   = 1

	genlIDCtrl         = 0x10
	ctrlCmdGetFamily   = 3
	ctrlAttrFamilyID   = 1
	ctrlAttrFamilyName = 2

	nlaFNested = 1 << 15

	nbdSockBufBytes    = 16 << 20
	maxNBDRequestBytes = 32 << 20
)

// Available reports whether the Linux nbd backend can be used on this host
// (either Generic Netlink "nbd" family is reachable or /dev/nbd* nodes exist).
func Available() error {
	if _, err := resolveNBDFamily(); err == nil {
		return nil
	}
	if idxs, err := devNBDIndices("/dev"); err == nil && len(idxs) > 0 {
		return nil
	}
	return ErrNBDUnavailable
}

// OpenBacking opens an image file for serving over NBD. Unlike Linux kernel
// loop devices, NBD serves I/O from userspace (current->mm != NULL), so
// O_DIRECT is safe on IBM Storage Scale (GPFS). Filesystems that reject
// O_DIRECT with EINVAL (e.g. tmpfs) fall back to buffered I/O.
func OpenBacking(path string, readOnly, dio bool) (*os.File, error) {
	flags := unix.O_RDWR | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	if readOnly {
		flags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	}
	var f *os.File
	var err error
	if dio {
		f, err = os.OpenFile(path, flags|unix.O_DIRECT, 0)
		if err != nil && !errors.Is(err, unix.EINVAL) {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
	}
	if f == nil {
		f, err = os.OpenFile(path, flags, 0)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
	}
	st, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat %s: %w", path, statErr)
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("backing path %s is not a regular file", path)
	}
	return f, nil
}

// Manager tracks all active in-process NBD device servers in a node plugin.
type Manager struct {
	mu        sync.Mutex
	closed    bool
	sessions  map[string]*session      // devPath (/dev/nbdN) -> session
	pending   map[string]chan struct{} // in-flight attach/reconnect/detach per devPath
	pool      *alignedBufPool
	budget    *coalesceBudget
	ioLimiter *ioMemLimiter
}

// NewManager returns a new NBD device manager.
func NewManager() *Manager {
	return &Manager{
		sessions:  make(map[string]*session),
		pending:   make(map[string]chan struct{}),
		pool:      newAlignedBufPool(),
		budget:    newCoalesceBudget(DefaultGlobalCoalesceBudgetBytes),
		ioLimiter: newIOMemLimiter(DefaultGlobalInFlightBudgetBytes),
	}
}

// SetCoalesceMemoryLimit configures the process-wide dirty stripe memory cap
// and matching in-flight request buffer cap shared across all NBD sessions
// (<= 0 means unlimited).
func (m *Manager) SetCoalesceMemoryLimit(limitBytes int64) {
	if m.budget != nil {
		m.budget.setLimit(limitBytes)
	}
	if m.ioLimiter != nil {
		m.ioLimiter.setLimit(limitBytes)
	}
}

// Fence immediately blocks all mutating I/O (write, flush, trim, writeZeroes)
// on devPath without touching the backing file descriptor. Used for local
// self-fencing when a node fails to renew its lease before TTL expiry.
func (m *Manager) Fence(devPath string) error {
	m.mu.Lock()
	s := m.sessions[devPath]
	m.mu.Unlock()
	if s == nil {
		return nil
	}
	s.fenced.Store(true)
	return nil
}

func (m *Manager) tryReserve(devPath string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	if m.pending == nil {
		m.pending = make(map[string]chan struct{})
	}
	if _, active := m.sessions[devPath]; active {
		return false
	}
	if _, busy := m.pending[devPath]; busy {
		return false
	}
	m.pending[devPath] = make(chan struct{})
	return true
}

func (m *Manager) unreserve(devPath string) {
	m.mu.Lock()
	if ch, ok := m.pending[devPath]; ok {
		delete(m.pending, devPath)
		close(ch)
	}
	m.mu.Unlock()
}

func (m *Manager) waitAndClaimDetach(devPath string, match func(*session) bool) (*session, bool) {
	for {
		m.mu.Lock()
		if m.pending == nil {
			m.pending = make(map[string]chan struct{})
		}
		if ch, busy := m.pending[devPath]; busy {
			m.mu.Unlock()
			<-ch
			continue
		}
		s := m.sessions[devPath]
		if s != nil && match != nil && !match(s) {
			m.mu.Unlock()
			return nil, false
		}
		delete(m.sessions, devPath)
		m.pending[devPath] = make(chan struct{})
		m.mu.Unlock()
		return s, true
	}
}

type fdRef struct {
	fd      int
	refs    atomic.Int32
	retired atomic.Bool
}

func newFDRef(fd int) *fdRef {
	r := &fdRef{fd: fd}
	r.refs.Store(1) // initial ownership reference held by session
	return r
}

func (r *fdRef) release() {
	if r.refs.Add(-1) == 0 {
		_ = unix.Close(r.fd)
	}
}

type sessionBlockIO struct {
	s *session
}

func (b sessionBlockIO) withFD(mutating bool, fn func(fd int) error) error {
	if mutating && b.s.fenced.Load() {
		return unix.EROFS
	}
	ref := b.s.acquireFD()
	if ref == nil {
		return unix.EBADF
	}
	err := fn(ref.fd)
	if errors.Is(err, unix.ESTALE) && b.s.reopenBacking != nil && !b.s.fenced.Load() {
		if b.s.reopenOnStale(ref) {
			ref.release()
			if mutating && b.s.fenced.Load() {
				return unix.EROFS
			}
			ref = b.s.acquireFD()
			if ref == nil {
				return unix.EBADF
			}
			err = fn(ref.fd)
		}
	}
	ref.release()
	return err
}

func (b sessionBlockIO) pread(dst []byte, off int64) error {
	return b.withFD(false, func(fd int) error { return preadFull(fd, dst, off) })
}

func (b sessionBlockIO) pwrite(src []byte, off int64) error {
	return b.withFD(true, func(fd int) error { return pwriteFull(fd, src, off) })
}

func (b sessionBlockIO) fdatasync() error {
	return b.withFD(true, unix.Fdatasync)
}

func (b sessionBlockIO) punchHole(off, length int64, fua bool) error {
	if length <= 0 {
		return nil
	}
	return b.withFD(true, func(fd int) error {
		err := unix.Fallocate(fd, unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, length)
		if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
			return nil
		}
		if err != nil {
			return err
		}
		if fua {
			if b.s.fenced.Load() {
				return unix.EROFS
			}
			return unix.Fdatasync(fd)
		}
		return nil
	})
}

func (b sessionBlockIO) writeZeroes(off, length int64, fua, noHole bool) error {
	if length <= 0 {
		return nil
	}
	mode := uint32(unix.FALLOC_FL_PUNCH_HOLE | unix.FALLOC_FL_KEEP_SIZE)
	if noHole {
		mode = unix.FALLOC_FL_ZERO_RANGE | unix.FALLOC_FL_KEEP_SIZE
	}
	return b.withFD(true, func(fd int) error {
		err := unix.Fallocate(fd, mode, off, length)
		if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
			err = writeZeroesFallback(fd, b.s.pool, &b.s.fenced, off, length)
		}
		if err != nil {
			return err
		}
		if fua {
			if b.s.fenced.Load() {
				return unix.EROFS
			}
			return unix.Fdatasync(fd)
		}
		return nil
	})
}

func writeZeroesFallback(fd int, pool *alignedBufPool, fenced *atomic.Bool, off, length int64) error {
	chunkSize := int(min(length, int64(medBufSize)))
	var bp *[]byte
	var buf []byte
	if pool != nil {
		bp, buf = pool.get(chunkSize)
		defer pool.put(bp)
	} else {
		buf = allocAligned(chunkSize)
	}
	clear(buf)
	for remaining := length; remaining > 0; {
		if fenced != nil && fenced.Load() {
			return unix.EROFS
		}
		n := int(min(remaining, int64(len(buf))))
		if err := pwriteFull(fd, buf[:n], off); err != nil {
			return err
		}
		off += int64(n)
		remaining -= int64(n)
	}
	return nil
}

type session struct {
	devPath       string
	index         int
	backingPath   string
	backingDev    uint64
	backingIno    uint64
	backendID     string
	directIO      bool
	readOnly      bool
	blockSize     uint32
	conns         int
	workers       int
	deadTimeout   uint64
	reqTimeout    uint64
	netlink       bool
	nlFamily      uint16
	reopenBacking func() (*os.File, error)

	fdMu     sync.RWMutex
	curFD    *fdRef // dup'd OFD-locked backing file fd (refcounted for safe ESTALE reopen)
	reopenMu sync.Mutex
	fenced   atomic.Bool

	devFD     int // ioctl mode only (-1 in netlink mode)
	coalescer *writeCoalescer
	pool      *alignedBufPool
	ioLimiter *ioMemLimiter

	opMu     sync.RWMutex // serializes Resize against detach/close
	mu       sync.Mutex
	userFDs  map[int]struct{}
	wg       sync.WaitGroup
	doItDone chan error
	closed   bool
	closing  atomic.Bool
}

func (s *session) acquireFD() *fdRef {
	s.fdMu.RLock()
	ref := s.curFD
	if ref != nil {
		ref.refs.Add(1)
	}
	s.fdMu.RUnlock()
	return ref
}

func (s *session) reopenOnStale(stale *fdRef) bool {
	s.reopenMu.Lock()
	defer s.reopenMu.Unlock()
	s.fdMu.RLock()
	cur := s.curFD
	s.fdMu.RUnlock()
	if cur != stale || cur == nil {
		return cur != nil // another goroutine already refreshed curFD
	}
	f, err := s.reopenBacking()
	if err != nil {
		return false
	}
	dupFD, dErr := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	var st unix.Stat_t
	sErr := unix.Fstat(int(f.Fd()), &st)
	_ = f.Close()
	if dErr != nil {
		return false
	}
	next := newFDRef(dupFD)
	s.fdMu.Lock()
	if s.curFD == nil {
		// Session closed concurrently.
		s.fdMu.Unlock()
		next.release()
		return false
	}
	old := s.curFD
	s.curFD = next
	if sErr == nil {
		s.backingDev = st.Dev
		s.backingIno = st.Ino
	}
	s.fdMu.Unlock()
	old.retired.Store(true)
	old.release()
	return true
}

func (s *session) matchesInode(dev, ino uint64) bool {
	s.fdMu.RLock()
	ok := s.backingDev == dev && s.backingIno == ino
	s.fdMu.RUnlock()
	return ok
}

func (s *session) closeFD() {
	s.fdMu.Lock()
	old := s.curFD
	s.curFD = nil
	s.fdMu.Unlock()
	if old != nil {
		old.retired.Store(true)
		old.release()
	}
}

func normalizeOpts(file *os.File, opts Options) Options {
	if opts.BlockSize == 0 {
		opts.BlockSize = DefaultBlockSize
	}
	if opts.Connections <= 0 {
		opts.Connections = DefaultConnections
	}
	if opts.WorkersPerConn <= 0 {
		opts.WorkersPerConn = DefaultWorkersPerConn
	}
	if opts.DeadConnTimeoutSeconds == 0 {
		opts.DeadConnTimeoutSeconds = DefaultDeadConnTimeoutSeconds
	}
	if opts.RequestTimeoutSeconds == 0 {
		opts.RequestTimeoutSeconds = DefaultRequestTimeoutSeconds
	}
	if opts.CoalesceMaxSlots <= 0 {
		opts.CoalesceMaxSlots = DefaultCoalesceMaxSlots
	}
	if opts.CoalesceMode == "" {
		opts.CoalesceMode = CoalesceAuto
	}
	if opts.BackendID == "" {
		opts.BackendID = file.Name()
	}
	return opts
}

func resolveCoalesceStripe(fd int, dio, readOnly bool, reqStripe int64) int64 {
	if readOnly || reqStripe < 0 {
		return 0
	}
	if reqStripe > 0 {
		reqStripe = min(reqStripe, MaxCoalesceStripeSize)
		if reqStripe%pageAlign != 0 {
			reqStripe = (reqStripe + pageAlign - 1) / pageAlign * pageAlign
		}
		return min(reqStripe, MaxCoalesceStripeSize)
	}
	if !dio {
		return 0
	}
	var stfs unix.Statfs_t
	if err := unix.Fstatfs(fd, &stfs); err != nil {
		return 0
	}
	bs := int64(stfs.Bsize) //nolint:unconvert // Bsize is int32 on 32-bit Linux architectures
	if bs >= MinAutoCoalesceBlockSize {
		return min(bs, MaxCoalesceStripeSize)
	}
	return 0
}

func hasODirect(fd int) bool {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	return err == nil && flags&unix.O_DIRECT != 0
}

// AttachFile exposes file as an NBD block device, duplicating file's fd so any
// OFD lock on file remains held for as long as the NBD device stays attached.
func (m *Manager) AttachFile(file *os.File, opts Options) (*Device, error) {
	return m.attach(file, -1, false, opts)
}

// Reconnect re-attaches a running node plugin to an existing netlink NBD
// device paused in dead-connection grace period (e.g. after DaemonSet restart).
func (m *Manager) Reconnect(devPath string, file *os.File, opts Options) (*Device, error) {
	idx, ok := ParseNBDIndex(devPath)
	if !ok {
		return nil, fmt.Errorf("invalid NBD device path %q", devPath)
	}
	opts = normalizeOpts(file, opts)
	if !nbdBackendMatches("/sys/block", idx, opts.BackendID) {
		return nil, fmt.Errorf("NBD device %s backend identifier does not match %q", devPath, opts.BackendID)
	}
	if !m.tryReserve(devPath) {
		return nil, fmt.Errorf("NBD device %s is already attached", devPath)
	}
	dev, err := m.attach(file, idx, true, opts)
	if err != nil {
		m.unreserve(devPath)
		return nil, err
	}
	return dev, nil
}

func (m *Manager) attach(file *os.File, reqIndex int, reconnect bool, opts Options) (*Device, error) {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return nil, fmt.Errorf("NBD manager is closed: %w", ErrNBDUnavailable)
	}
	opts = normalizeOpts(file, opts)

	var st unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &st); err != nil {
		return nil, fmt.Errorf("fstat %s: %w", file.Name(), err)
	}
	if st.Size < int64(opts.BlockSize) {
		return nil, fmt.Errorf("backing file %s size %d is smaller than block size %d", file.Name(), st.Size, opts.BlockSize)
	}

	dupFD, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("dup %s: %w", file.Name(), err)
	}
	actualDIO := hasODirect(dupFD)
	reqStripe := opts.CoalesceStripeBytes
	if opts.CoalesceMode == CoalesceOff {
		reqStripe = -1
	}
	stripe := resolveCoalesceStripe(dupFD, actualDIO, opts.ReadOnly, reqStripe)

	s := &session{
		backingPath:   file.Name(),
		backingDev:    st.Dev,
		backingIno:    st.Ino,
		backendID:     opts.BackendID,
		directIO:      actualDIO,
		readOnly:      opts.ReadOnly,
		blockSize:     opts.BlockSize,
		conns:         opts.Connections,
		workers:       opts.WorkersPerConn,
		deadTimeout:   opts.DeadConnTimeoutSeconds,
		reqTimeout:    opts.RequestTimeoutSeconds,
		reopenBacking: opts.ReopenBacking,
		curFD:         newFDRef(dupFD),
		devFD:         -1,
		pool:          m.pool,
		ioLimiter:     m.ioLimiter,
	}
	if stripe > 0 {
		s.coalescer = newWriteCoalescerWithConfig(
			sessionBlockIO{s: s},
			stripe,
			opts.CoalesceMaxSlots,
			m.pool,
			m.budget,
			opts.CoalesceMode == CoalesceSync,
		)
	}

	cleanupSession := func() {
		if s.coalescer != nil {
			_ = s.coalescer.close()
		}
		s.closeFD()
	}

	// Prefer Generic Netlink (supports dynamic device indices > nbds_max,
	// dead-connection pause across plugin restarts, and online resize).
	reserved := reconnect
	if fam, nlErr := resolveNBDFamily(); nlErr == nil {
		s.netlink = true
		s.nlFamily = fam
		if err := m.attachNetlink(s, uint64(st.Size), reqIndex, reconnect); err != nil {
			cleanupSession()
			return nil, err
		}
	} else {
		if reconnect {
			cleanupSession()
			return nil, fmt.Errorf("reconnect %s requires NBD netlink: %w", fmt.Sprintf("/dev/nbd%d", reqIndex), nlErr)
		}
		if opts.RequireNetlink {
			cleanupSession()
			return nil, fmt.Errorf("%w: %v", ErrNetlinkRequired, nlErr)
		}
		if err := m.attachIoctl(s, uint64(st.Size)); err != nil {
			cleanupSession()
			return nil, err
		}
		reserved = true
	}

	tuneNBDQueue(s.index)

	if reserved {
		m.mu.Lock()
		if m.closed {
			if ch, ok := m.pending[s.devPath]; ok {
				delete(m.pending, s.devPath)
				close(ch)
			}
			m.mu.Unlock()
			_ = s.detach(!s.netlink || s.deadTimeout == 0)
			return nil, fmt.Errorf("NBD manager is closed: %w", ErrNBDUnavailable)
		}
		m.sessions[s.devPath] = s
		if ch, ok := m.pending[s.devPath]; ok {
			delete(m.pending, s.devPath)
			close(ch)
		}
		m.mu.Unlock()
	} else {
		// Wait for any concurrent Detach finishing its trailing fdatasync on
		// a kernel-reused /dev/nbdN index before committing this session.
		for {
			m.mu.Lock()
			if m.closed {
				m.mu.Unlock()
				_ = s.detach(true)
				return nil, fmt.Errorf("NBD manager is closed: %w", ErrNBDUnavailable)
			}
			if ch, busy := m.pending[s.devPath]; busy {
				m.mu.Unlock()
				<-ch
				continue
			}
			if _, exists := m.sessions[s.devPath]; exists {
				m.mu.Unlock()
				_ = s.detach(false)
				return nil, fmt.Errorf("NBD device %s is already attached", s.devPath)
			}
			m.sessions[s.devPath] = s
			m.mu.Unlock()
			break
		}
	}

	return &Device{
		Path:        s.devPath,
		Number:      s.index,
		DirectIO:    s.directIO,
		BackingFile: s.backingPath,
		Netlink:     s.netlink,
	}, nil
}

func makeSocketPairs(n int) (kernelFDs, userFDs []int, err error) {
	kernelFDs = make([]int, 0, n)
	userFDs = make([]int, 0, n)
	for range n {
		pair, pErr := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if pErr != nil {
			closeFDs(kernelFDs)
			closeFDs(userFDs)
			return nil, nil, fmt.Errorf("socketpair: %w", pErr)
		}
		for _, sfd := range pair {
			if err := unix.SetsockoptInt(sfd, unix.SOL_SOCKET, unix.SO_SNDBUFFORCE, nbdSockBufBytes); err != nil {
				_ = unix.SetsockoptInt(sfd, unix.SOL_SOCKET, unix.SO_SNDBUF, nbdSockBufBytes)
			}
			if err := unix.SetsockoptInt(sfd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, nbdSockBufBytes); err != nil {
				_ = unix.SetsockoptInt(sfd, unix.SOL_SOCKET, unix.SO_RCVBUF, nbdSockBufBytes)
			}
		}
		kernelFDs = append(kernelFDs, pair[0])
		userFDs = append(userFDs, pair[1])
	}
	return kernelFDs, userFDs, nil
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}
}

func serverFlags(readOnly bool) uint64 {
	flags := uint64(nbdFlagHasFlags | nbdFlagSendFlush | nbdFlagSendFUA | nbdFlagSendTrim | nbdFlagSendWriteZeroes | nbdFlagCanMultiConn)
	if readOnly {
		flags |= nbdFlagReadOnly
	}
	return flags
}

func (m *Manager) attachNetlink(s *session, size uint64, reqIndex int, reconnect bool) error {
	kernelFDs, userFDs, err := makeSocketPairs(s.conns)
	if err != nil {
		return err
	}
	s.startServers(userFDs)

	var ab nlBuf
	if reqIndex >= 0 {
		ab.putU32(nbdAttrIndex, uint32(reqIndex))
	}
	if !reconnect {
		// Omit size/blocksize during NBD_CMD_RECONFIGURE: on Linux,
		// nbd_genl_reconfigure updates size (freezing the blk-mq queue) before
		// reconnecting sockets, which deadlocks if disk.img grew while paused.
		alignedSize := (size / uint64(s.blockSize)) * uint64(s.blockSize)
		ab.putU64(nbdAttrSizeBytes, alignedSize)
		ab.putU64(nbdAttrBlockSizeBytes, uint64(s.blockSize))
	}
	ab.putU64(nbdAttrTimeout, s.reqTimeout)
	if s.deadTimeout > 0 {
		ab.putU64(nbdAttrDeadConnTimeout, s.deadTimeout)
	}
	ab.putU64(nbdAttrServerFlags, serverFlags(s.readOnly))
	ab.putU64(nbdAttrClientFlags, 0)
	ab.putString(nbdAttrBackendID, s.backendID)
	sockList := ab.beginNested(nbdAttrSockets)
	for _, kfd := range kernelFDs {
		item := ab.beginNested(nbdSockItem)
		ab.putU32(nbdSockFD, uint32(kfd))
		ab.endNested(item)
	}
	ab.endNested(sockList)

	cmd := uint8(nbdNLCmdConnect)
	if reconnect {
		cmd = nbdNLCmdReconfigure
	}
	resp, nlErr := nlCall(s.nlFamily, cmd, ab.b)
	closeFDs(kernelFDs)
	if nlErr != nil {
		s.stopUserSockets()
		s.wg.Wait()
		return fmt.Errorf("NBD netlink cmd=%d: %w", cmd, nlErr)
	}
	assigned := reqIndex
	if attrs := parseNLAttrs(resp); len(attrs[nbdAttrIndex]) >= 4 {
		assigned = int(binary.NativeEndian.Uint32(attrs[nbdAttrIndex][:4]))
	}
	if assigned < 0 {
		s.stopUserSockets()
		s.wg.Wait()
		return errors.New("NBD_CMD_CONNECT did not return a device index")
	}
	s.index = assigned
	s.devPath = fmt.Sprintf("/dev/nbd%d", assigned)
	return nil
}

func (m *Manager) attachIoctl(s *session, size uint64) error {
	idxs, err := devNBDIndices("/dev")
	if err != nil || len(idxs) == 0 {
		return fmt.Errorf("%w: no /dev/nbd* devices found", ErrNBDUnavailable)
	}
	var lastErr error
	for _, idx := range idxs {
		devPath := fmt.Sprintf("/dev/nbd%d", idx)
		if !m.tryReserve(devPath) {
			continue
		}
		if isNBDInUseSysfs(idx) {
			m.unreserve(devPath)
			continue
		}
		devFD, oErr := openNBDDevice(devPath)
		if oErr != nil {
			m.unreserve(devPath)
			lastErr = oErr
			continue
		}
		if err := configureIoctlDevice(devFD, s, idx, devPath, size); err != nil {
			_ = unix.Close(devFD)
			m.unreserve(devPath)
			lastErr = err
			continue
		}
		s.index = idx
		s.devPath = devPath
		s.devFD = devFD
		return nil
	}
	if lastErr == nil {
		lastErr = unix.EBUSY
	}
	return fmt.Errorf("no free /dev/nbd* device available: %w", lastErr)
}

func configureIoctlDevice(devFD int, s *session, idx int, devPath string, size uint64) error {
	kernelFDs, userFDs, err := makeSocketPairs(s.conns)
	if err != nil {
		return err
	}
	setupDone := make(chan error, 1)
	s.doItDone = make(chan error, 1)
	go runIoctlDeviceLoop(devFD, s, devPath, size, kernelFDs, userFDs, setupDone)
	if err := <-setupDone; err != nil {
		s.doItDone = nil
		return err
	}
	return waitIoctlDeviceActive(devFD, s, idx, devPath)
}

func runIoctlDeviceLoop(devFD int, s *session, devPath string, size uint64, kernelFDs, userFDs []int, setupDone chan<- error) {
	// Pin to one OS thread across all NBD_SET_SOCK ioctls and NBD_DO_IT:
	// Linux's nbd_add_socket records nbd->task_setup = current and rejects
	// subsequent setup calls from a different thread with EBUSY.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	added := 0
	for i, kfd := range kernelFDs {
		if err := unix.IoctlSetInt(devFD, nbdIoctlSetSock, kfd); err != nil {
			// Only clear sockets if this thread actually acquired task_setup;
			// calling NBD_CLEAR_SOCK on a foreign busy device would disconnect it.
			if added > 0 {
				_ = unix.IoctlSetInt(devFD, nbdIoctlClearSock, 0)
			}
			closeFDs(kernelFDs)
			closeFDs(userFDs)
			setupDone <- fmt.Errorf("NBD_SET_SOCK[%d] %s: %w", i, devPath, err)
			return
		}
		added++
	}
	// Kernel holds its own references to kernelFDs via sockfd_lookup.
	closeFDs(kernelFDs)

	uBlocks := size / uint64(s.blockSize)
	if uBlocks > uint64(math.MaxInt) {
		_ = unix.IoctlSetInt(devFD, nbdIoctlClearSock, 0)
		closeFDs(userFDs)
		setupDone <- fmt.Errorf("NBD_SET_SIZE_BLOCKS %s: block count %d overflows int", devPath, uBlocks)
		return
	}
	if err := setIoctlDeviceParams(devFD, s, devPath, int(uBlocks)); err != nil {
		_ = unix.IoctlSetInt(devFD, nbdIoctlClearSock, 0)
		closeFDs(userFDs)
		setupDone <- err
		return
	}

	s.startServers(userFDs)
	setupDone <- nil
	s.doItDone <- unix.IoctlSetInt(devFD, nbdIoctlDoIt, 0)
}

func setIoctlDeviceParams(devFD int, s *session, devPath string, blocks int) error {
	if err := unix.IoctlSetInt(devFD, nbdIoctlSetBlksize, int(s.blockSize)); err != nil {
		return fmt.Errorf("NBD_SET_BLKSIZE %s: %w", devPath, err)
	}
	if err := unix.IoctlSetInt(devFD, nbdIoctlSetSizeBlocks, blocks); err != nil {
		return fmt.Errorf("NBD_SET_SIZE_BLOCKS %s: %w", devPath, err)
	}
	if err := unix.IoctlSetInt(devFD, nbdIoctlSetFlags, int(serverFlags(s.readOnly))); err != nil {
		return fmt.Errorf("NBD_SET_FLAGS %s: %w", devPath, err)
	}
	_ = unix.IoctlSetInt(devFD, nbdIoctlSetTimeout, int(s.reqTimeout))
	return nil
}

func waitIoctlDeviceActive(devFD int, s *session, idx int, devPath string) error {
	// Wait briefly for kernel to mark device active (pid file appears) or fail.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case dErr := <-s.doItDone:
			_ = unix.IoctlSetInt(devFD, nbdIoctlClearSock, 0)
			s.stopUserSockets()
			s.doItDone = nil
			s.wg.Wait()
			if dErr == nil {
				dErr = errors.New("NBD_DO_IT exited prematurely")
			}
			return fmt.Errorf("NBD_DO_IT %s: %w", devPath, dErr)
		default:
		}
		if isNBDInUseSysfs(idx) {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil
}

// Resize updates the exposed block device capacity online after the backing
// file has been grown.
func (m *Manager) Resize(devPath string, newSize int64) error {
	m.mu.Lock()
	s := m.sessions[devPath]
	m.mu.Unlock()
	if s == nil {
		return fmt.Errorf("NBD device %s is not managed by this node", devPath)
	}
	if newSize < int64(s.blockSize) {
		return fmt.Errorf("invalid NBD size %d (must be >= block size %d)", newSize, s.blockSize)
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.closed {
		return fmt.Errorf("NBD device %s is detached", devPath)
	}
	if s.coalescer != nil {
		if err := s.coalescer.flush(); err != nil {
			return err
		}
	}
	if !s.netlink {
		uBlocks := uint64(newSize) / uint64(s.blockSize)
		if uBlocks > uint64(math.MaxInt) {
			return fmt.Errorf("NBD_SET_SIZE_BLOCKS %s: block count %d overflows int", devPath, uBlocks)
		}
		if err := unix.IoctlSetInt(s.devFD, nbdIoctlSetSizeBlocks, int(uBlocks)); err != nil {
			return fmt.Errorf("NBD_SET_SIZE_BLOCKS %s (online resize in ioctl mode requires netlink / hostNetwork): %w", devPath, err)
		}
		return nil
	}

	// Netlink online resize: update NBD_ATTR_SIZE_BYTES in place via
	// NBD_CMD_RECONFIGURE without touching the live sockets. (Linux's
	// nbd_genl_reconfigure only replaces sockets marked dead; passing fresh
	// sockets while existing ones are alive and then closing the old sockets
	// would drop all live connections.)
	alignedSize := (uint64(newSize) / uint64(s.blockSize)) * uint64(s.blockSize)
	var ab nlBuf
	ab.putU32(nbdAttrIndex, uint32(s.index))
	ab.putU64(nbdAttrSizeBytes, alignedSize)
	ab.putU64(nbdAttrBlockSizeBytes, uint64(s.blockSize))
	ab.putU64(nbdAttrTimeout, s.reqTimeout)
	if s.deadTimeout > 0 {
		ab.putU64(nbdAttrDeadConnTimeout, s.deadTimeout)
	}
	ab.putU64(nbdAttrServerFlags, serverFlags(s.readOnly))
	ab.putU64(nbdAttrClientFlags, 0)
	ab.putString(nbdAttrBackendID, s.backendID)

	if _, nlErr := nlCall(s.nlFamily, nbdNLCmdReconfigure, ab.b); nlErr != nil {
		return fmt.Errorf("NBD_CMD_RECONFIGURE resize %s: %w", devPath, nlErr)
	}
	return nil
}

// Detach disconnects devPath, flushes pending writes, stops its server
// goroutines, and releases the backing file descriptor (and OFD lock).
func (m *Manager) Detach(devPath string) error {
	idx, ok := ParseNBDIndex(devPath)
	if !ok {
		return fmt.Errorf("invalid NBD device path %q", devPath)
	}
	s, _ := m.waitAndClaimDetach(devPath, nil)
	defer m.unreserve(devPath)

	if s == nil {
		// Device may belong to a crashed process before reconnect: disconnect
		// cleanly via netlink or ioctl if still active.
		if fam, err := resolveNBDFamily(); err == nil {
			var ab nlBuf
			ab.putU32(nbdAttrIndex, uint32(idx))
			return nlCallIgnoreMissing(fam, nbdNLCmdDisconnect, ab.b)
		}
		if devFD, err := openNBDDevice(devPath); err == nil {
			_ = unix.IoctlSetInt(devFD, nbdIoctlDisconnect, 0)
			_ = unix.IoctlSetInt(devFD, nbdIoctlClearQue, 0)
			_ = unix.IoctlSetInt(devFD, nbdIoctlClearSock, 0)
			_ = unix.Close(devFD)
		}
		return nil
	}

	return s.detach(true)
}

// DetachMatching disconnects devPath only if it belongs to imagePath/backendID,
// preventing stale state files from disconnecting a device reused by another
// volume or owned by an unrelated host NBD process.
func (m *Manager) DetachMatching(devPath, imagePath, backendID string) error {
	idx, ok := ParseNBDIndex(devPath)
	if !ok {
		return fmt.Errorf("invalid NBD device path %q", devPath)
	}
	var imgSt unix.Stat_t
	hasStat := imagePath != "" && unix.Lstat(imagePath, &imgSt) == nil

	s, claimed := m.waitAndClaimDetach(devPath, func(cur *session) bool {
		return (hasStat && cur.matchesInode(imgSt.Dev, imgSt.Ino)) ||
			(backendID != "" && cur.backendID == backendID)
	})
	if !claimed {
		return nil
	}
	defer m.unreserve(devPath)
	if s != nil {
		return s.detach(true)
	}

	// Not managed by this process: require sysfs /sys/block/nbdN/backend to
	// match backendID before issuing NBD_CMD_DISCONNECT. Linux's
	// nbd_genl_reconfigure skips NBD_ATTR_BACKEND_IDENTIFIER checks whenever
	// nbd->backend == NULL, so netlink probing alone cannot distinguish an
	// unrelated host NBD device without a backend ID.
	if !nbdBackendMatches("/sys/block", idx, backendID) {
		return nil
	}
	fam, err := resolveNBDFamily()
	if err != nil {
		return nil
	}
	var probe nlBuf
	probe.putU32(nbdAttrIndex, uint32(idx))
	probe.putString(nbdAttrBackendID, backendID)
	if _, pErr := nlCall(fam, nbdNLCmdReconfigure, probe.b); pErr != nil {
		return nil
	}
	var disc nlBuf
	disc.putU32(nbdAttrIndex, uint32(idx))
	return nlCallIgnoreMissing(fam, nbdNLCmdDisconnect, disc.b)
}

func nbdBackendMatches(sysBlockDir string, idx int, backendID string) bool {
	if idx < 0 || backendID == "" {
		return false
	}
	b, err := os.ReadFile(filepath.Join(sysBlockDir, fmt.Sprintf("nbd%d", idx), "backend"))
	if err != nil {
		return false
	}
	got := strings.TrimSpace(string(b))
	return got != "" && got == backendID
}

// Close stops all in-process NBD servers concurrently during node plugin
// shutdown. Netlink devices configured with DeadConnTimeout > 0 are left
// paused (not disconnected) so mounted volumes survive plugin restarts and are
// reconnected by the replacement process.
func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	list := make([]*session, 0, len(m.sessions))
	for k, s := range m.sessions {
		list = append(list, s)
		delete(m.sessions, k)
	}
	m.mu.Unlock()
	var wg sync.WaitGroup
	for _, s := range list {
		// Always disconnect self-fenced sessions so a replacement plugin
		// restart can never reconnect a fenced device unfenced.
		disconnect := !s.netlink || s.deadTimeout == 0 || s.fenced.Load()
		wg.Go(func() {
			_ = s.detach(disconnect)
		})
	}
	wg.Wait()
}

// IsBackingFile reports whether devPath is currently served by this manager
// for imagePath (matched by inode).
func (m *Manager) IsBackingFile(devPath, imagePath string) (bool, error) {
	var imgSt unix.Stat_t
	if err := unix.Lstat(imagePath, &imgSt); err != nil {
		return false, err
	}
	m.mu.Lock()
	s := m.sessions[devPath]
	m.mu.Unlock()
	if s != nil {
		return s.matchesInode(imgSt.Dev, imgSt.Ino), nil
	}
	return false, nil
}

// FindByBackingFile lists active NBD devices managed for imagePath.
func (m *Manager) FindByBackingFile(imagePath string) ([]Device, error) {
	var imgSt unix.Stat_t
	if err := unix.Lstat(imagePath, &imgSt); err != nil {
		return nil, fmt.Errorf("stat %s: %w", imagePath, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Device
	for _, s := range m.sessions {
		if s.matchesInode(imgSt.Dev, imgSt.Ino) {
			out = append(out, Device{
				Path:        s.devPath,
				Number:      s.index,
				DirectIO:    s.directIO,
				BackingFile: s.backingPath,
				Netlink:     s.netlink,
			})
		}
	}
	return out, nil
}

func (s *session) startServers(userFDs []int) {
	s.mu.Lock()
	s.userFDs = make(map[int]struct{}, len(userFDs))
	for _, ufd := range userFDs {
		s.userFDs[ufd] = struct{}{}
	}
	s.mu.Unlock()
	for _, ufd := range userFDs {
		s.wg.Add(1)
		go func(fd int) {
			defer s.wg.Done()
			s.serveConn(fd)
		}(ufd)
	}
}

func (s *session) stopReadUserSockets() {
	s.closing.Store(true)
	s.ioLimiter.wakeAll()
	s.mu.Lock()
	for fd := range s.userFDs {
		_ = unix.Shutdown(fd, unix.SHUT_RD)
	}
	s.mu.Unlock()
}

func (s *session) stopUserSockets() {
	s.closing.Store(true)
	s.ioLimiter.wakeAll()
	s.mu.Lock()
	for fd := range s.userFDs {
		_ = unix.Shutdown(fd, unix.SHUT_RDWR)
	}
	s.mu.Unlock()
}

func (s *session) shutdownUserFD(fd int) {
	s.mu.Lock()
	if _, ok := s.userFDs[fd]; ok {
		_ = unix.Shutdown(fd, unix.SHUT_RDWR)
	}
	s.mu.Unlock()
}

func (s *session) closeUserFD(fd int) {
	s.mu.Lock()
	if _, ok := s.userFDs[fd]; ok {
		delete(s.userFDs, fd)
		_ = unix.Close(fd)
	}
	s.mu.Unlock()
}

const gracefulDrainTimeout = 5 * time.Second

func (s *session) detach(disconnect bool) error {
	s.opMu.Lock()
	if s.closed {
		s.opMu.Unlock()
		return nil
	}
	s.closed = true
	s.opMu.Unlock()

	if disconnect {
		if s.netlink {
			var ab nlBuf
			ab.putU32(nbdAttrIndex, uint32(s.index))
			_ = nlCallIgnoreMissing(s.nlFamily, nbdNLCmdDisconnect, ab.b)
		} else if s.devFD >= 0 {
			_ = unix.IoctlSetInt(s.devFD, nbdIoctlDisconnect, 0)
			_ = unix.IoctlSetInt(s.devFD, nbdIoctlClearQue, 0)
			_ = unix.IoctlSetInt(s.devFD, nbdIoctlClearSock, 0)
		}
	}
	// Half-close reads first (SHUT_RD) so serveConn stops accepting new kernel
	// requests while workers finish delivering replies for already-read
	// in-flight requests. Fall back to SHUT_RDWR after gracefulDrainTimeout so
	// a wedged socket cannot block shutdown.
	s.stopReadUserSockets()
	if s.doItDone != nil {
		select {
		case <-s.doItDone:
		case <-time.After(gracefulDrainTimeout):
		}
	}
	drained := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(gracefulDrainTimeout):
		s.stopUserSockets()
		<-drained
	}

	var flushErr error
	if s.coalescer != nil {
		flushErr = s.coalescer.close()
	}
	if !s.readOnly && !s.fenced.Load() {
		if syncErr := (sessionBlockIO{s: s}).fdatasync(); syncErr != nil && flushErr == nil {
			flushErr = syncErr
		}
	}
	if s.devFD >= 0 {
		_ = unix.Close(s.devFD)
		s.devFD = -1
	}
	s.closeFD()
	return flushErr
}

type nbdReq struct {
	flags   uint16
	cmd     uint16
	handle  uint64
	from    uint64
	length  uint32
	bp      *[]byte
	data    []byte
	memAcct int64
}

func validNBDRange(from uint64, length uint32) bool {
	if from > math.MaxInt64 {
		return false
	}
	return uint64(length) <= uint64(math.MaxInt64)-from
}

func (s *session) execReq(rawIO sessionBlockIO, r nbdReq) (rbp *[]byte, rdata []byte, opErr error) {
	fua := r.flags&nbdCmdFlagFUA != 0
	switch r.cmd {
	case nbdCmdRead:
		if !validNBDRange(r.from, r.length) || r.length > maxNBDRequestBytes {
			return nil, nil, unix.EINVAL
		}
		rbp, rdata = s.pool.get(int(r.length))
		if s.coalescer != nil {
			opErr = s.coalescer.read(rdata, int64(r.from))
		} else {
			opErr = rawIO.pread(rdata, int64(r.from))
		}
		return rbp, rdata, opErr
	case nbdCmdWrite:
		defer func() {
			s.pool.put(r.bp)
			s.ioLimiter.release(r.memAcct)
		}()
		if s.readOnly || s.fenced.Load() {
			return nil, nil, unix.EROFS
		}
		if !validNBDRange(r.from, r.length) {
			return nil, nil, unix.EINVAL
		}
		if s.coalescer != nil {
			return nil, nil, s.coalescer.write(r.data, int64(r.from), fua)
		}
		if err := rawIO.pwrite(r.data, int64(r.from)); err != nil {
			return nil, nil, err
		}
		if fua {
			return nil, nil, rawIO.fdatasync()
		}
		return nil, nil, nil
	case nbdCmdFlush:
		if s.readOnly {
			return nil, nil, nil
		}
		if s.fenced.Load() {
			return nil, nil, unix.EROFS
		}
		if s.coalescer != nil {
			return nil, nil, s.coalescer.flush()
		}
		return nil, nil, rawIO.fdatasync()
	case nbdCmdTrim:
		if s.readOnly || s.fenced.Load() {
			return nil, nil, unix.EROFS
		}
		if !validNBDRange(r.from, r.length) {
			return nil, nil, unix.EINVAL
		}
		if s.coalescer != nil {
			return nil, nil, s.coalescer.trim(int64(r.from), int64(r.length), fua)
		}
		return nil, nil, rawIO.punchHole(int64(r.from), int64(r.length), fua)
	case nbdCmdWriteZeroes:
		if s.readOnly || s.fenced.Load() {
			return nil, nil, unix.EROFS
		}
		if !validNBDRange(r.from, r.length) {
			return nil, nil, unix.EINVAL
		}
		noHole := r.flags&nbdCmdFlagNoHole != 0
		if s.coalescer != nil {
			return nil, nil, s.coalescer.writeZeroes(int64(r.from), int64(r.length), fua, noHole)
		}
		return nil, nil, rawIO.writeZeroes(int64(r.from), int64(r.length), fua, noHole)
	default:
		return nil, nil, unix.EINVAL
	}
}

func (s *session) serveConn(sfd int) {
	defer s.closeUserFD(sfd)

	rawIO := sessionBlockIO{s: s}
	var writeMu sync.Mutex
	reqCh := make(chan nbdReq, max(s.workers*2, 32))
	var workersWG sync.WaitGroup
	for range s.workers {
		workersWG.Go(func() {
			var repHdr [16]byte
			binary.BigEndian.PutUint32(repHdr[0:4], nbdReplyMagic)
			for r := range reqCh {
				rbp, rdata, opErr := s.execReq(rawIO, r)

				binary.BigEndian.PutUint32(repHdr[4:8], errnoToNBD(opErr))
				binary.BigEndian.PutUint64(repHdr[8:16], r.handle)
				writeMu.Lock()
				var werr error
				if r.cmd == nbdCmdRead && opErr == nil {
					werr = writevFull(sfd, repHdr[:], rdata)
				} else {
					werr = writeFull(sfd, repHdr[:])
				}
				writeMu.Unlock()
				if rbp != nil {
					s.pool.put(rbp)
				}
				if r.cmd == nbdCmdRead && r.memAcct > 0 {
					s.ioLimiter.release(r.memAcct)
				}
				if werr != nil {
					s.shutdownUserFD(sfd)
					continue
				}
			}
		})
	}

	var hdr [28]byte
readLoop:
	for {
		if err := readFull(sfd, hdr[:]); err != nil {
			break
		}
		if binary.BigEndian.Uint32(hdr[0:4]) != nbdRequestMagic {
			break
		}
		flags := binary.BigEndian.Uint16(hdr[4:6])
		cmd := binary.BigEndian.Uint16(hdr[6:8])
		handle := binary.BigEndian.Uint64(hdr[8:16])
		from := binary.BigEndian.Uint64(hdr[16:24])
		length := binary.BigEndian.Uint32(hdr[24:28])
		if cmd == nbdCmdDisc {
			break
		}
		req := nbdReq{flags: flags, cmd: cmd, handle: handle, from: from, length: length}
		switch cmd {
		case nbdCmdWrite:
			if length > maxNBDRequestBytes {
				break readLoop
			}
			acct, ok := s.ioLimiter.acquire(int64(s.pool.allocSize(int(length))), &s.closing)
			if !ok {
				break readLoop
			}
			req.memAcct = acct
			req.bp, req.data = s.pool.get(int(length))
			if err := readFull(sfd, req.data); err != nil {
				s.pool.put(req.bp)
				s.ioLimiter.release(req.memAcct)
				break readLoop
			}
		case nbdCmdRead:
			if length > 0 && length <= maxNBDRequestBytes {
				acct, ok := s.ioLimiter.acquire(int64(s.pool.allocSize(int(length))), &s.closing)
				if !ok {
					break readLoop
				}
				req.memAcct = acct
			}
		}
		reqCh <- req
	}
	close(reqCh)
	workersWG.Wait()
}

func tuneNBDQueue(idx int) {
	base := fmt.Sprintf("/sys/block/nbd%d/queue", idx)
	settings := []struct {
		file  string
		value string
	}{
		{"scheduler", "none"},
		{"max_sectors_kb", "4096"},
		{"read_ahead_kb", "4096"},
		{"wbt_lat_usec", "0"},
		{"nomerges", "0"},
	}
	for _, s := range settings {
		_ = os.WriteFile(filepath.Join(base, s.file), []byte(s.value), 0)
	}
}

func openNBDDevice(devPath string) (int, error) {
	if !IsNBDDevicePath(devPath) {
		return -1, fmt.Errorf("invalid NBD device path %q", devPath)
	}
	fd, err := unix.Open(devPath, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK || unix.Major(st.Rdev) != nbdMajor {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("%s is not an NBD block device", devPath)
	}
	return fd, nil
}

func isNBDInUseSysfs(idx int) bool {
	if _, err := os.Stat(fmt.Sprintf("/sys/block/nbd%d/pid", idx)); err == nil {
		return true
	}
	if b, err := os.ReadFile(fmt.Sprintf("/sys/block/nbd%d/size", idx)); err == nil {
		if n, pErr := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); pErr == nil && n > 0 {
			return true
		}
	}
	return false
}

func devNBDIndices(devDir string) ([]int, error) {
	dir, err := os.Open(devDir)
	if err != nil {
		return nil, err
	}
	names, err := dir.Readdirnames(-1)
	_ = dir.Close()
	if err != nil {
		return nil, err
	}
	var out []int
	for _, name := range names {
		if !strings.HasPrefix(name, "nbd") {
			continue
		}
		numStr := strings.TrimPrefix(name, "nbd")
		if numStr == "" {
			continue
		}
		valid := true
		for i := range len(numStr) {
			if numStr[i] < '0' || numStr[i] > '9' {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}
		if n, err := strconv.Atoi(numStr); err == nil && n >= 0 {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out, nil
}

// --- Low-level I/O & Generic Netlink helpers ---

func writevFull(fd int, hdr, payload []byte) error {
	if len(payload) == 0 {
		return writeFull(fd, hdr)
	}
	var iovs [2][]byte
	for len(hdr) > 0 || len(payload) > 0 {
		var slice [][]byte
		switch {
		case len(hdr) > 0 && len(payload) > 0:
			iovs[0], iovs[1] = hdr, payload
			slice = iovs[:2]
		case len(hdr) > 0:
			iovs[0] = hdr
			slice = iovs[:1]
		default:
			iovs[0] = payload
			slice = iovs[:1]
		}
		n, err := unix.Writev(fd, slice)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		if len(hdr) > 0 {
			if n >= len(hdr) {
				n -= len(hdr)
				hdr = nil
			} else {
				hdr = hdr[n:]
				n = 0
			}
		}
		if n > 0 {
			payload = payload[n:]
		}
	}
	return nil
}

func writeFull(fd int, b []byte) error {
	for len(b) > 0 {
		n, err := unix.Write(fd, b)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func readFull(fd int, b []byte) error {
	for len(b) > 0 {
		n, err := unix.Read(fd, b)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.EOF
		}
		b = b[n:]
	}
	return nil
}

func preadFull(fd int, b []byte, off int64) error {
	for len(b) > 0 {
		n, err := unix.Pread(fd, b, off)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			clear(b)
			return nil
		}
		b = b[n:]
		off += int64(n)
	}
	return nil
}

func pwriteFull(fd int, b []byte, off int64) error {
	for len(b) > 0 {
		n, err := unix.Pwrite(fd, b, off)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
		off += int64(n)
	}
	return nil
}

func errnoToNBD(err error) uint32 {
	if err == nil {
		return 0
	}
	e, ok := errors.AsType[syscall.Errno](err)
	if !ok {
		return nbdErrIO
	}
	switch e {
	case unix.EPERM, unix.EROFS, unix.EACCES:
		return nbdErrPerm
	case unix.ENOMEM:
		return nbdErrNoMem
	case unix.EINVAL:
		return nbdErrInval
	case unix.ENOSPC, unix.EDQUOT:
		return nbdErrNoSpc
	case unix.EOVERFLOW:
		return nbdErrOverflow
	case unix.EOPNOTSUPP, unix.ENOSYS:
		return nbdErrNotSup
	case unix.ESHUTDOWN:
		return nbdErrShutdown
	default:
		return nbdErrIO
	}
}

type nlBuf struct {
	b []byte
}

func (n *nlBuf) pad4() {
	for len(n.b)%4 != 0 {
		n.b = append(n.b, 0)
	}
}

func (n *nlBuf) putAttr(typ uint16, payload []byte) {
	start := len(n.b)
	n.b = append(n.b, 0, 0, 0, 0)
	n.b = append(n.b, payload...)
	binary.NativeEndian.PutUint16(n.b[start:start+2], uint16(len(n.b)-start))
	binary.NativeEndian.PutUint16(n.b[start+2:start+4], typ)
	n.pad4()
}

//nolint:unparam // distinct netlink attribute constants (NBD_ATTR_INDEX, NBD_SOCK_FD) share value 1
func (n *nlBuf) putU32(typ uint16, v uint32) {
	var b [4]byte
	binary.NativeEndian.PutUint32(b[:], v)
	n.putAttr(typ, b[:])
}

func (n *nlBuf) putU64(typ uint16, v uint64) {
	var b [8]byte
	binary.NativeEndian.PutUint64(b[:], v)
	n.putAttr(typ, b[:])
}

func (n *nlBuf) putString(typ uint16, s string) {
	n.putAttr(typ, append([]byte(s), 0))
}

func (n *nlBuf) beginNested(typ uint16) int {
	start := len(n.b)
	n.b = append(n.b, 0, 0, 0, 0)
	binary.NativeEndian.PutUint16(n.b[start+2:start+4], typ|nlaFNested)
	return start
}

func (n *nlBuf) endNested(start int) {
	binary.NativeEndian.PutUint16(n.b[start:start+2], uint16(len(n.b)-start))
	n.pad4()
}

func nlCall(family uint16, cmd uint8, attrs []byte) ([]byte, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_GENERIC)
	if err != nil {
		return nil, fmt.Errorf("netlink socket: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return nil, fmt.Errorf("netlink bind: %w", err)
	}
	totalLen := uint32(unix.NLMSG_HDRLEN + 4 + len(attrs))
	msg := make([]byte, totalLen)
	binary.NativeEndian.PutUint32(msg[0:4], totalLen)
	binary.NativeEndian.PutUint16(msg[4:6], family)
	binary.NativeEndian.PutUint16(msg[6:8], unix.NLM_F_REQUEST|unix.NLM_F_ACK)
	binary.NativeEndian.PutUint32(msg[8:12], 1)
	msg[16] = cmd
	msg[17] = 1
	copy(msg[20:], attrs)
	if err := unix.Sendto(fd, msg, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return nil, fmt.Errorf("netlink send: %w", err)
	}

	buf := make([]byte, 16384)
	var dataPayload []byte
	for {
		n, _, err := unix.Recvfrom(fd, buf, 0)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("netlink recv: %w", err)
		}
		p := buf[:n]
		for len(p) >= unix.NLMSG_HDRLEN {
			mlen := int(binary.NativeEndian.Uint32(p[0:4]))
			mtype := binary.NativeEndian.Uint16(p[4:6])
			if mlen < unix.NLMSG_HDRLEN || mlen > len(p) {
				break
			}
			if mtype == unix.NLMSG_ERROR {
				if mlen < unix.NLMSG_HDRLEN+4 {
					return nil, errors.New("short NLMSG_ERROR")
				}
				code := int32(binary.NativeEndian.Uint32(p[unix.NLMSG_HDRLEN : unix.NLMSG_HDRLEN+4]))
				if code != 0 {
					return nil, syscall.Errno(-code)
				}
				return dataPayload, nil
			}
			if mlen >= unix.NLMSG_HDRLEN+4 {
				dataPayload = append([]byte(nil), p[unix.NLMSG_HDRLEN+4:mlen]...)
			}
			aligned := (mlen + 3) &^ 3
			if aligned >= len(p) {
				break
			}
			p = p[aligned:]
		}
	}
}

func nlCallIgnoreMissing(family uint16, cmd uint8, attrs []byte) error {
	_, err := nlCall(family, cmd, attrs)
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENODEV) {
		return nil
	}
	return err
}

func parseNLAttrs(b []byte) map[uint16][]byte {
	out := make(map[uint16][]byte)
	for len(b) >= 4 {
		alen := int(binary.NativeEndian.Uint16(b[0:2]))
		atyp := binary.NativeEndian.Uint16(b[2:4]) &^ nlaFNested
		if alen < 4 || alen > len(b) {
			break
		}
		out[atyp] = b[4:alen]
		aligned := (alen + 3) &^ 3
		if aligned > len(b) {
			break
		}
		b = b[aligned:]
	}
	return out
}

func resolveNBDFamily() (uint16, error) {
	var ab nlBuf
	ab.putString(ctrlAttrFamilyName, "nbd")
	resp, err := nlCall(genlIDCtrl, ctrlCmdGetFamily, ab.b)
	if err != nil {
		return 0, fmt.Errorf("resolve nbd genl family: %w", err)
	}
	attrs := parseNLAttrs(resp)
	idB, ok := attrs[ctrlAttrFamilyID]
	if !ok || len(idB) < 2 {
		return 0, ErrNBDUnavailable
	}
	return binary.NativeEndian.Uint16(idB[:2]), nil
}
