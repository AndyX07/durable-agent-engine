//go:build !unix

package crashpoint

// stopSelf needs SIGSTOP, which only Unix has; the chaos suite runs on Linux.
func stopSelf() {
	panic("DAE_STOP_AT needs a Unix system")
}
