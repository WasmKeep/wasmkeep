package wasmkeep

import (
	"errors"
	"os"
	"strings"
	"testing"
)

func TestFetchOutcomes(t *testing.T) {
	text, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/fetch-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(text)), "\n")
	if len(lines) != len(errorCodeNames) {
		t.Fatal(len(lines))
	}
	for i, code := range errorCodeNames {
		kind, sent := fetchOutcome(code)
		if got := code + " " + kind + " " + sent; got != lines[i] {
			t.Errorf("%s, want %s", got, lines[i])
		}
		if incomplete("url", code).Sent != "maybe" {
			t.Error(code)
		}
	}
	err = incomplete("url", "connection read timeout")
	var failure *FetchError
	if !errors.As(err, &failure) || failure.Kind != "timeout" || failure.Sent != "maybe" || err.Error() != "url: incomplete body: connection read timeout" {
		t.Fatal(err)
	}
}
