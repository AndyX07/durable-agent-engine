package crashpoint

import (
	"os"
	"os/exec"
	"testing"
	"time"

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

func TestParseDelays(t *testing.T) {
	require.Nil(t, parseDelays(""))
	require.Equal(t, map[string]delay{"a": {hit: 1, duration: 6 * time.Second}, "b": {hit: 2, duration: time.Millisecond}},
		parseDelays("a=6s, b#2=1ms"))
	require.Panics(t, func() { parseDelays("a") })
	require.Panics(t, func() { parseDelays("a=soon") })
}

func TestFaultIsOffUnlessSwitchedOn(t *testing.T) {
	require.False(t, Fault("anything"))
}

func TestParseChances(t *testing.T) {
	require.Nil(t, parseChances(""))
	require.Equal(t, map[string]float64{"a": 0.3, "b": 1}, parseChances("a=0.3, b=1"))
	require.Panics(t, func() { parseChances("a=0") })
	require.Panics(t, func() { parseChances("a=1.5") })
	require.Panics(t, func() { parseChances("a") })
}
