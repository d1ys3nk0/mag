package clientkey

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	listRequest = "list\n"
	controlWait = time.Second
	revokeWait  = 10 * time.Second
	maxListSize = 8 << 20
)

// ControlServer owns the MAG_HOME control lock until its listener has stopped.
type ControlServer struct {
	listener *net.UnixListener
	lock     *os.File
	done     chan struct{}
	close    sync.Once
	err      error
}

type controlReply struct {
	Keys    []Key `json:"keys,omitempty"`
	Failed  bool  `json:"failed,omitempty"`
	Revoked bool  `json:"revoked,omitempty"`
}

// controlPath uses the canonical home for symlink aliases. A hashed socket
// path accommodates homes that exceed the Linux Unix socket path limit.
func (r Registry) controlPath() (dir, path string, err error) {
	root, err := filepath.EvalSymlinks(r.root)
	if err != nil {
		return "", "", err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return "", "", err
	}
	dir = filepath.Join(root, "key-control")
	path = filepath.Join(dir, "sock")
	// Keep the conservative path limit used by existing installations.
	if len(path) < 104 {
		return dir, path, nil
	}
	sum := sha256.Sum256([]byte(root))
	dir = fmt.Sprintf("/tmp/mag-control-%d", os.Geteuid())
	return dir, filepath.Join(dir, hex.EncodeToString(sum[:])), nil
}

func checkControlDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("MAG control directory must be private and owned by the current user")
	}
	return nil
}

// StartControl starts the local metadata endpoint. Holding the stable lock
// allows only one server to remove a stale socket or publish a listener.
func (r Registry) StartControl(revoke func(string) error) (*ControlServer, error) {
	if r.postgres() {
		return nil, errors.New("local key control is only available with SQLite")
	}
	dir, path, err := r.controlPath()
	if err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	if err := checkControlDir(dir); err != nil {
		return nil, err
	}
	lock, err := r.acquireControlLock()
	if err != nil {
		return nil, err
	}
	listener, err := listenControl(path)
	if err != nil {
		lock.Close()
		return nil, err
	}
	server := &ControlServer{listener: listener, lock: lock, done: make(chan struct{})}
	go server.serve(r, revoke)
	return server, nil
}

func (r Registry) acquireControlLock() (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(r.root, "client-keys.control.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockControl(lock); err != nil {
		lock.Close()
		return nil, err
	}
	return lock, nil
}

func lockControl(lock *os.File) error {
	info, err := lock.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("MAG control lock must be private and owned by the current user")
	}
	return syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

func listenControl(path string) (*net.UnixListener, error) {
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("MAG control path is occupied by a non-socket")
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0600); err != nil {
		listener.Close()
		return nil, err
	}
	return listener, nil
}

func (s *ControlServer) Close() error {
	s.close.Do(func() {
		s.err = s.listener.Close()
		<-s.done
		s.err = errors.Join(s.err, s.lock.Close())
	})
	return s.err
}

func (s *ControlServer) serve(r Registry, revoke func(string) error) {
	defer close(s.done)
	for {
		conn, err := s.listener.AcceptUnix()
		if err != nil {
			return
		}
		serveControl(conn, r, revoke)
	}
}

func serveControl(conn *net.UnixConn, r Registry, revoke func(string) error) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(controlWait))
	line, err := bufio.NewReaderSize(conn, 256).ReadSlice('\n')
	if err != nil {
		return
	}
	encoder := json.NewEncoder(conn)
	if string(line) == listRequest {
		keys, err := r.List()
		_ = encoder.Encode(controlReply{Keys: keys, Failed: err != nil})
		return
	}
	id, ok := strings.CutPrefix(strings.TrimSuffix(string(line), "\n"), "revoke ")
	if !ok || !validControlID(id) {
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(revokeWait))
	err = revoke(id)
	_ = encoder.Encode(controlReply{Revoked: err == nil, Failed: err != nil})
}

func validControlID(id string) bool {
	return len(id) > 0 && len(id) <= 128 && !strings.ContainsAny(id, " \t\r\n")
}

// RevokeManaged takes the offline ownership lock or requires a positive ACK
// from the running owner. A missing ACK never permits a direct disk update.
func (r Registry) RevokeManaged(id string) error {
	if !validControlID(id) {
		return errors.New("invalid key ID")
	}
	if r.postgres() {
		return r.Revoke(id)
	}
	if err := os.MkdirAll(r.root, 0700); err != nil {
		return err
	}
	lock, err := r.acquireControlLock()
	if err == nil {
		defer lock.Close()
		return r.Revoke(id)
	}
	if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
		return err
	}
	notConfirmed := errors.New("running MAG did not confirm revocation; retry or stop MAG before retrying")
	dir, path, err := r.controlPath()
	if err != nil || checkControlDir(dir) != nil {
		return notConfirmed
	}
	conn, err := net.DialTimeout("unix", path, controlWait)
	if err != nil {
		return notConfirmed
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(revokeWait))
	if _, err := io.WriteString(conn, "revoke "+id+"\n"); err != nil {
		return notConfirmed
	}
	var reply controlReply
	if err := json.NewDecoder(io.LimitReader(conn, 256)).Decode(&reply); err != nil || reply.Failed || !reply.Revoked {
		return notConfirmed
	}
	return nil
}

// ListLive reports handled only when the running service returned a valid
// reply. A service-side registry failure is authoritative and returns an error.
func (r Registry) ListLive() (keys []Key, handled bool, err error) {
	if r.postgres() {
		return nil, false, nil
	}
	dir, path, err := r.controlPath()
	if err != nil || checkControlDir(dir) != nil {
		return nil, false, nil
	}
	conn, err := net.DialTimeout("unix", path, controlWait)
	if err != nil {
		return nil, false, nil
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(controlWait))
	if _, err := io.WriteString(conn, listRequest); err != nil {
		return nil, false, nil
	}
	var reply controlReply
	if err := json.NewDecoder(io.LimitReader(conn, maxListSize)).Decode(&reply); err != nil {
		return nil, false, nil
	}
	if reply.Failed {
		return nil, true, errors.New("running MAG could not read its key registry")
	}
	if reply.Keys == nil {
		reply.Keys = []Key{}
	}
	return reply.Keys, true, nil
}
