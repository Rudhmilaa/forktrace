// Package workflow is the image_v1 state machine and the demo crash point.
package workflow

import "time"

const (
	NameImageV1 = "image_v1"

	// CrashThumbnailPublished is after the thumbnail's stable key is linked
	// and the directory is fsync'd, and before the ack transaction.
	CrashThumbnailPublished = "thumbnail_published"

	// CrashExitCode is the worker status when it hits the injected crash.
	// The API process stays up; only the worker exits.
	CrashExitCode = 75

	DemoLeaseTTL = 4 * time.Second
	TestLeaseTTL = 400 * time.Millisecond

	MaxAttempts = 5

	// TimeLayout is lexicographically ordered so SQLite TEXT compares match time order.
	TimeLayout = "2006-01-02T15:04:05.000Z07:00"
)

type StepName string

const (
	StepNormalize StepName = "normalize"
	StepThumbnail StepName = "thumbnail"
	StepManifest  StepName = "manifest"
)

// Steps is the only workflow order. A step is claimable only when every
// earlier step is succeeded.
var Steps = []StepName{StepNormalize, StepThumbnail, StepManifest}

func StepOrder(name string) (int, bool) {
	for i, step := range Steps {
		if string(step) == name {
			return i + 1, true
		}
	}
	return 0, false
}

func ArtifactFile(step string) (string, bool) {
	switch StepName(step) {
	case StepNormalize, StepThumbnail:
		return step + ".png", true
	case StepManifest:
		return "manifest.json", true
	default:
		return "", false
	}
}

const (
	JobPending   = "pending"
	JobRunning   = "running"
	JobCompleted = "completed"
	JobFailed    = "failed"

	StepPending   = "pending"
	StepLeased    = "leased"
	StepSucceeded = "succeeded"
	StepFailed    = "failed"
)

func FormatTime(t time.Time) string {
	return t.UTC().Format(TimeLayout)
}

func ParseTime(s string) (time.Time, error) {
	return time.Parse(TimeLayout, s)
}
