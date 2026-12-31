package cli

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hashjoin/hammerdown/roll"
)

func TestProgressLine(t *testing.T) {
	if got := progressText(roll.Progress{InFlight: 2}, 10, time.Second); !strings.Contains(got, "ETA --") {
		t.Fatalf("estimated with no finished work: %q", got)
	}
	got := progressText(roll.Progress{Done: 4, InFlight: 2, Failed: 1}, 10, 8*time.Second)
	if got != "Shards: 4/10 done, 2 in flight, 1 failed, ETA 12s" {
		t.Fatalf("progress: %q", got)
	}
}

func TestProgressPreservesLogs(t *testing.T) {
	var out bytes.Buffer
	p := &progressWriter{out: &out}
	p.update("first")
	p.update("next")
	if _, err := p.Write([]byte("worker log\n")); err != nil {
		t.Fatal(err)
	}
	p.update("")
	const want = "first\r     \rnext\r    \rworker log\nnext\r    \r"
	if got := out.String(); got != want {
		t.Fatalf("terminal output: %q", got)
	}
}

func TestProgressDisabledForPipe(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if isTerminal(w) {
		t.Fatal("progress would leak into redirected stderr")
	}
}
