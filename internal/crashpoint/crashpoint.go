// Package crashpoint kills the process at a named point in the code, so the
// chaos harness can test a crash at an exact moment instead of trying to time
// a kill between two statements.
//
// Points are armed by the DAE_CRASH_AT environment variable, a comma-separated
// list of names, each optionally suffixed with "#n" to crash on the nth hit
// instead of the first. With the variable unset, Hit does nothing.
//
// A crash is os.Exit: deferred functions do not run, buffers are not flushed,
// and the operating system closes every connection — what the rest of the
// system sees is the same as a SIGKILL.
package crashpoint

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
)

// ExitCode is what a crashed process exits with, the same as SIGKILL (128+9).
const ExitCode = 137

var (
	mu    sync.Mutex
	armed = parse(os.Getenv("DAE_CRASH_AT"))
	hits  = map[string]int{}
)

// Hit crashes the process if the named point is armed and this is the hit it
// is armed for.
func Hit(name string) {
	if armed == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	want, ok := armed[name]
	if !ok {
		return
	}
	hits[name]++
	if hits[name] == want {
		log.Printf("crashpoint: crashing at %s (hit %d)", name, want)
		os.Exit(ExitCode)
	}
}

func parse(value string) map[string]int {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	points := map[string]int{}
	for _, item := range strings.Split(value, ",") {
		name, nth, found := strings.Cut(strings.TrimSpace(item), "#")
		if name == "" {
			continue
		}
		count := 1
		if found {
			parsed, err := strconv.Atoi(nth)
			if err != nil || parsed < 1 {
				panic(fmt.Sprintf("DAE_CRASH_AT: bad hit count in %q", item))
			}
			count = parsed
		}
		points[name] = count
	}
	return points
}
