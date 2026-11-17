package crashpoint

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParse(t *testing.T) {
	require.Nil(t, parse("TEST", ""))
	require.Equal(t, map[string]int{"a": 1, "b": 3}, parse("TEST", "a, b#3"))
	require.Panics(t, func() { parse("TEST", "a#0") })
}

func TestHitIsANoOpWhenNothingIsArmed(t *testing.T) {
	Hit("anything") // must not exit
}

// The crash itself is checked in a child process, since it ends the process.
func TestHitExitsOnTheArmedHit(t *testing.T) {
	if os.Getenv("CRASHPOINT_CHILD") == "1" {
		Hit("point") // first hit: armed for the second
		Hit("point")
		os.Exit(0) // not reached
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestHitExitsOnTheArmedHit$")
	cmd.Env = append(os.Environ(), "CRASHPOINT_CHILD=1", "DAE_CRASH_AT=point#2")
	err := cmd.Run()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, ExitCode, exit.ExitCode())
}
