package simulate

import (
	"errors"
	"reflect"
	"testing"

	"forktrace/internal/event"
)

func TestCompareSchedules(t *testing.T) {
	prefix := []event.Event{
		{Seq: 8, JobID: "job", Type: event.StepCompleted, Step: "manifest", Source: event.SourceWorker},
		{Seq: 2, JobID: "job", Type: event.StepLeased, Step: "thumbnail", Source: event.SourceWorker},
		{Seq: 1, JobID: "job", Type: event.JobCreated, Source: event.SourceAPI},
	}
	before := append([]event.Event(nil), prefix...)

	got, err := Compare(prefix, 2, 42)
	if err != nil {
		t.Fatalf("Compare seed 42: %v", err)
	}
	if !reflect.DeepEqual(prefix, before) {
		t.Fatal("Compare reordered the input")
	}
	if !got.Simulated || got.Step != "thumbnail" || got.AfterSeq != 2 || got.Seed != 42 {
		t.Fatalf("comparison header = %+v", got)
	}
	if len(got.Prefix) != 2 || got.Prefix[0].Seq != 1 || got.Prefix[1].Seq != 2 {
		t.Fatalf("prefix seqs = %v", seqs(got.Prefix))
	}
	for _, ev := range got.Prefix {
		if ev.Seq > 2 {
			t.Fatalf("prefix included seq %d", ev.Seq)
		}
	}

	assertRun(t, got.Fixed, PolicyFixed, 2000, 3, []ScheduledAttempt{
		{Number: 1, StartMs: 0, Outcome: "fail", BackoffMs: 1000},
		{Number: 2, StartMs: 1000, Outcome: "fail", BackoffMs: 1000},
		{Number: 3, StartMs: 2000, Outcome: "success", BackoffMs: 0},
	})
	assertRun(t, got.Exponential, PolicyExponential, 3000, 3, []ScheduledAttempt{
		{Number: 1, StartMs: 0, Outcome: "fail", BackoffMs: 1000},
		{Number: 2, StartMs: 1000, Outcome: "fail", BackoffMs: 2000},
		{Number: 3, StartMs: 3000, Outcome: "success", BackoffMs: 0},
	})

	seven, err := Compare(prefix, 2, 7)
	if err != nil {
		t.Fatalf("Compare seed 7: %v", err)
	}
	want7 := []ScheduledAttempt{
		{Number: 1, StartMs: 0, Outcome: "fail", BackoffMs: 1000},
		{Number: 2, StartMs: 1000, Outcome: "success", BackoffMs: 0},
	}
	assertRun(t, seven.Fixed, PolicyFixed, 1000, 2, want7)
	assertRun(t, seven.Exponential, PolicyExponential, 1000, 2, want7)
}

func TestCompareDeterministic(t *testing.T) {
	prefix := []event.Event{
		{Seq: 5, Type: event.StepLeased, Step: "manifest"},
		{Seq: 3, Type: event.StepFailed, Step: "thumbnail"},
		{Seq: 1, Type: event.JobCreated},
	}
	first, err := Compare(prefix, 3, 42)
	if err != nil {
		t.Fatalf("first Compare: %v", err)
	}
	second, err := Compare(prefix, 3, 42)
	if err != nil {
		t.Fatalf("second Compare: %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("Compare is not deterministic")
	}
}

func TestCompareEmptyStep(t *testing.T) {
	prefix := []event.Event{
		{Seq: 1, Type: event.JobCreated, Step: ""},
		{Seq: 4, Type: event.StepLeased, Step: "thumbnail"},
	}
	_, err := Compare(prefix, 1, 42)
	if !errors.Is(err, ErrNoStep) {
		t.Fatalf("Compare() error = %v, want ErrNoStep", err)
	}
}

func assertRun(t *testing.T, got Run, policy string, elapsed int64, attempts int, schedule []ScheduledAttempt) {
	t.Helper()
	if got.Policy != policy || got.ElapsedMs != elapsed || got.Attempts != attempts || !got.Succeeded {
		t.Fatalf("%s run = policy %q elapsed %d attempts %d succeeded %v", policy, got.Policy, got.ElapsedMs, got.Attempts, got.Succeeded)
	}
	if !reflect.DeepEqual(got.Schedule, schedule) {
		t.Fatalf("%s schedule = %+v", policy, got.Schedule)
	}
	if len(got.Events) != attempts*2 {
		t.Fatalf("%s events = %d, want %d", policy, len(got.Events), attempts*2)
	}
	if got.Events[0].Seq != 1 || !got.Events[0].Simulated || got.Events[0].Source != string(event.SourceSimulator) {
		t.Fatalf("%s first event = %+v", policy, got.Events[0])
	}
	for i, att := range schedule {
		started := got.Events[i*2]
		finished := got.Events[i*2+1]
		wantDone := string(event.SimAttemptSucceeded)
		if att.Outcome == "fail" {
			wantDone = string(event.SimAttemptFailed)
		}
		if started.Seq != i*2+1 || started.Type != string(event.SimAttemptStarted) || started.AttemptNumber != att.Number || started.StartMs != att.StartMs || started.BackoffMs != 0 || !started.Simulated || started.Step != "thumbnail" {
			t.Fatalf("%s started[%d] = %+v", policy, i, started)
		}
		if finished.Seq != i*2+2 || finished.Type != wantDone || finished.AttemptNumber != att.Number || finished.StartMs != att.StartMs || finished.BackoffMs != att.BackoffMs || !finished.Simulated || finished.Source != string(event.SourceSimulator) {
			t.Fatalf("%s finished[%d] = %+v", policy, i, finished)
		}
	}
}

func seqs(events []event.Event) []int64 {
	out := make([]int64, len(events))
	for i, ev := range events {
		out[i] = ev.Seq
	}
	return out
}
