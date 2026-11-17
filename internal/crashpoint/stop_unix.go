//go:build unix

package crashpoint

import (
	"os"
	"os/signal"
	"syscall"
)

// stopSelf freezes the whole process until it receives SIGCONT. A signal a
// process sends itself takes effect a moment later, so the caller would run
// on briefly; waiting for SIGCONT holds it at the stop point until it is
// really resumed.
func stopSelf() {
	resumed := make(chan os.Signal, 1)
	signal.Notify(resumed, syscall.SIGCONT)
	defer signal.Stop(resumed)
	_ = syscall.Kill(os.Getpid(), syscall.SIGSTOP)
	<-resumed
}
