// Package crashpoint kills or freezes the process at a named point in the
// code, so the chaos harness can test a failure at an exact moment instead of
// trying to time a signal between two statements.
//
// DAE_CRASH_AT arms points where the process exits on the spot; DAE_STOP_AT
// arms points where it freezes itself with SIGSTOP, as a stalled machine or a
// long GC pause would, until someone sends SIGCONT. Each is a comma-separated
// list of names, each optionally suffixed with "#n" to act on the nth hit
// instead of the first. With neither set, Hit does nothing.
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
	mu      sync.Mutex
	crashAt = parse("DAE_CRASH_AT", os.Getenv("DAE_CRASH_AT"))
	stopAt  = parse("DAE_STOP_AT", os.Getenv("DAE_STOP_AT"))
	hits    = map[string]int{}
)

// Hit crashes or freezes the process if the named point is armed and this is
// the hit it is armed for.
func Hit(name string) {
	if crashAt == nil && stopAt == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	_, crash := crashAt[name]
	_, stop := stopAt[name]
	if !crash && !stop {
		return
	}
	hits[name]++
	if crash && hits[name] == crashAt[name] {
		log.Printf("crashpoint: crashing at %s (hit %d)", name, hits[name])
		os.Exit(ExitCode)
	}
	if stop && hits[name] == stopAt[name] {
		log.Printf("crashpoint: freezing at %s (hit %d)", name, hits[name])
		stopSelf()
		log.Printf("crashpoint: resumed at %s", name)
	}
}

func parse(variable, value string) map[string]int {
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
				panic(fmt.Sprintf("%s: bad hit count in %q", variable, item))
			}
			count = parsed
		}
		points[name] = count
	}
	return points
}
