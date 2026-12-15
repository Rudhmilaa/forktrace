package simulate

import (
	"errors"

	"forktrace/internal/event"
)

var ErrNoStep = errors.New("selected event has no step")

// Fail is the seeded transient-failure draw. Attempt is 1-based.
// Do not change this function. Seed 42 draws fail, fail, success.
// Seed 7 draws fail, success.
func Fail(seed uint64, attempt int) bool {
	x := seed ^ (uint64(attempt) * 0x9E3779B97F4A7C15)
	x ^= x >> 30
	x *= 0xBF58476D1CE4E5B9
	x ^= x >> 27
	x *= 0x94D049BB133111EB
	x ^= x >> 31
	return (x % 3) != 0
}

// Compare keeps events with seq <= afterSeq, requires that event to name a
// step, and simulates fixed and exponential backoff from a zero clock.
// ElapsedMs is the start offset of the successful attempt. Modeled work
// duration is 0. Backoff after failed attempt n is BaseMs for fixed and
// min(CapMs, BaseMs * 2^(n-1)) for exponential. Stop at the first success
// or MaxAttempts. Every simulated event uses source simulator and simulated
// true, with a sequence that starts at 1 inside that run.
func Compare(prefix []event.Event, afterSeq int64, seed uint64) (Comparison, error) {
	return Comparison{}, errors.New("simulate not implemented")
}
