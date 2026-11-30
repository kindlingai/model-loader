//go:build !linux

package transfer

import "syscall"

// setUserTimeout does nothing here: TCP_USER_TIMEOUT is Linux's. Keepalive
// still finds a peer that went away while a read waits on it.
func setUserTimeout(_, _ string, _ syscall.RawConn) error { return nil }
