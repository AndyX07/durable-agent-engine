// Package crashpoint injects failures at named points in the code, so the
// chaos harness can test a failure at an exact moment instead of trying to
// time a signal between two statements. Everything is armed by environment
// variables; with none set, Hit and Fault do nothing.
//
//	DAE_CRASH_AT      exit on the spot, as SIGKILL would          name[#n]
//	DAE_STOP_AT       freeze with SIGSTOP until SIGCONT           name[#n]
//	DAE_DELAY_AT      pause, then carry on, as a stall would      name[#n]=duration
//	DAE_CRASH_CHANCE  exit with this probability on every hit     name=probability
//	DAE_FAULTS        switch a fault on for every hit             name
//
// Each is a comma-separated list. "#n" acts on the nth hit of the point
// instead of the first.
//
// A crash is os.Exit: deferred functions do not run, buffers are not flushed,
// and the operating system closes every connection — what the rest of the
// system sees is the same as a SIGKILL.
package crashpoint

import (
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ExitCode is what a crashed process exits with, the same as SIGKILL (128+9).
const ExitCode = 137

type delay struct {
	hit      int
	duration time.Duration
}

var (
	mu      sync.Mutex
	crashAt = parse("DAE_CRASH_AT", os.Getenv("DAE_CRASH_AT"))
	stopAt  = parse("DAE_STOP_AT", os.Getenv("DAE_STOP_AT"))
	delayAt = parseDelays(os.Getenv("DAE_DELAY_AT"))
	chances = parseChances(os.Getenv("DAE_CRASH_CHANCE"))
	faults  = parse("DAE_FAULTS", os.Getenv("DAE_FAULTS"))
	hits    = map[string]int{}
)

// Hit crashes, freezes or pauses the process if the named point is armed and
// this is the hit it is armed for.
func Hit(name string) {
	if crashAt == nil && stopAt == nil && delayAt == nil && chances == nil {
		return
	}
	if chance, ok := chances[name]; ok && rand.Float64() < chance {
		log.Printf("crashpoint: crashing at %s (chance %.2f)", name, chance)
		os.Exit(ExitCode)
	}
	_, crash := crashAt[name]
	_, stop := stopAt[name]
	pause, slow := delayAt[name]
	if !crash && !stop && !slow {
		return
	}
	mu.Lock()
	hits[name]++
	hit := hits[name]
	mu.Unlock()

	if crash && hit == crashAt[name] {
		log.Printf("crashpoint: crashing at %s (hit %d)", name, hit)
		os.Exit(ExitCode)
	}
	if stop && hit == stopAt[name] {
		log.Printf("crashpoint: freezing at %s (hit %d)", name, hit)
		stopSelf()
		log.Printf("crashpoint: resumed at %s", name)
	}
	if slow && hit == pause.hit {
		log.Printf("crashpoint: pausing %s at %s (hit %d)", pause.duration, name, hit)
		time.Sleep(pause.duration)
	}
}

// Fault reports whether a named fault is switched on. Unlike Hit, a fault
// changes behaviour every time, such as publishing every message twice.
func Fault(name string) bool {
	_, on := faults[name]
	return on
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

func parseDelays(value string) map[string]delay {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	delays := map[string]delay{}
	for _, item := range strings.Split(value, ",") {
		point, length, found := strings.Cut(strings.TrimSpace(item), "=")
		duration, err := time.ParseDuration(length)
		if !found || err != nil || duration <= 0 {
			panic(fmt.Sprintf("DAE_DELAY_AT: want name[#n]=duration, got %q", item))
		}
		for name, hit := range parse("DAE_DELAY_AT", point) {
			delays[name] = delay{hit: hit, duration: duration}
		}
	}
	return delays
}

// parseChances reads name=probability pairs. Unlike the other points, a crash
// chance never runs out, so a process restarted with it keeps crashing at
// random — the steady churn of the kill-rate soak test.
func parseChances(value string) map[string]float64 {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	chances := map[string]float64{}
	for _, item := range strings.Split(value, ",") {
		name, probability, found := strings.Cut(strings.TrimSpace(item), "=")
		chance, err := strconv.ParseFloat(probability, 64)
		if !found || name == "" || err != nil || chance <= 0 || chance > 1 {
			panic(fmt.Sprintf("DAE_CRASH_CHANCE: want name=probability, got %q", item))
		}
		chances[name] = chance
	}
	return chances
}
