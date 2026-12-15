package simulate

import (
	"errors"
	"sort"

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
	kept, step, err := prefixAt(prefix, afterSeq)
	if err != nil {
		return Comparison{}, err
	}
	return Comparison{
		AfterSeq:    afterSeq,
		Seed:        seed,
		Step:        step,
		Prefix:      kept,
		Fixed:       simulate(PolicyFixed, step, seed),
		Exponential: simulate(PolicyExponential, step, seed),
		Simulated:   true,
	}, nil
}

func prefixAt(events []event.Event, afterSeq int64) ([]event.Event, string, error) {
	kept := make([]event.Event, 0, len(events))
	for _, ev := range events {
		if ev.Seq <= afterSeq {
			kept = append(kept, ev)
		}
	}
	sort.SliceStable(kept, func(i, j int) bool {
		return kept[i].Seq < kept[j].Seq
	})
	for _, ev := range kept {
		if ev.Seq != afterSeq {
			continue
		}
		if ev.Step == "" {
			return nil, "", ErrNoStep
		}
		return kept, ev.Step, nil
	}
	return nil, "", ErrNoStep
}

func simulate(policy, step string, seed uint64) Run {
	run := Run{Policy: policy}
	var clock int64
	seq := 1
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		failed := Fail(seed, attempt)
		backoff := int64(0)
		outcome := "success"
		done := string(event.SimAttemptSucceeded)
		if failed {
			backoff = backoffAfter(policy, attempt)
			outcome = "fail"
			done = string(event.SimAttemptFailed)
		}
		run.Schedule = append(run.Schedule, ScheduledAttempt{
			Number:    attempt,
			StartMs:   clock,
			Outcome:   outcome,
			BackoffMs: backoff,
		})
		run.Events = append(run.Events,
			simEvent(seq, string(event.SimAttemptStarted), step, attempt, clock, 0),
			simEvent(seq+1, done, step, attempt, clock, backoff),
		)
		seq += 2
		run.Attempts = attempt
		if !failed {
			run.ElapsedMs = clock
			run.Succeeded = true
			return run
		}
		clock += backoff
	}
	run.ElapsedMs = clock
	run.Succeeded = false
	return run
}

func simEvent(seq int, typ, step string, attempt int, start, backoff int64) SimEvent {
	return SimEvent{
		Seq:           seq,
		Type:          typ,
		Step:          step,
		AttemptNumber: attempt,
		StartMs:       start,
		BackoffMs:     backoff,
		Source:        string(event.SourceSimulator),
		Simulated:     true,
	}
}

// backoffAfter is the delay that follows a failed attempt. Fixed is BaseMs.
// Exponential is min(CapMs, BaseMs * 2^(attempt-1)), computed with a shift.
func backoffAfter(policy string, attempt int) int64 {
	if policy == PolicyFixed {
		return BaseMs
	}
	delay := BaseMs << (attempt - 1)
	if delay <= 0 || delay > CapMs {
		return CapMs
	}
	return delay
}
