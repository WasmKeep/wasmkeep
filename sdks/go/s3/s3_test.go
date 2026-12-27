package s3

import "testing"

func TestOutcomes(t *testing.T) {
	lost := &Error{Kind: "unknown-outcome"}
	busy := &Error{Kind: "unavailable"}
	if !lost.UnknownOutcome() || lost.SafeToRetry() || !busy.SafeToRetry() || busy.UnknownOutcome() {
		t.Fatal("retry classification")
	}
}
