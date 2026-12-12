package cli

import (
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashjoin/hammerdown/backend"
	"github.com/hashjoin/hammerdown/backend/shell"
	"github.com/hashjoin/hammerdown/backend/sim"
	"github.com/hashjoin/hammerdown/roll"
)

func TestParseStopAt(t *testing.T) {
	now := time.Date(2026, 10, 21, 20, 0, 0, 0, time.UTC)
	got, err := parseStopAt("90m", now)
	if err != nil || !got.Equal(now.Add(90*time.Minute)) {
		t.Errorf("duration: %v %v", got, err)
	}
	got, err = parseStopAt("2026-10-22T03:00:00Z", now)
	if err != nil || got.Hour() != 3 {
		t.Errorf("rfc3339: %v %v", got, err)
	}
	if _, err := parseStopAt("tomorrow", now); err == nil {
		t.Error("expected error")
	}
}

// End to end through the CLI on a fresh simulated fleet.
func TestCLISmoke(t *testing.T) {
	state := filepath.Join(t.TempDir(), "fleet.json")
	quietStdout(t)
	a := mustApp(t)

	steps := [][]string{
		{"sim", "init", "--sim-state", state},
		{"sim", "stage", "--sim-state", state, "--to", "v20.0.1", "--limit", "users/ALL"},
		{"report", "--sim-state", state, "--json"},
		{"roll", "--sim-state", state, "--sim-latency", "1ms", "--workers", "32", "--dry-run=false", "--yes", "--quiet"},
	}
	for _, s := range steps {
		if code := a.run(s); code != exitOK {
			t.Fatalf("%v exited %d", s, code)
		}
	}
	if code := a.run([]string{"roll", "--limit", "[bad"}); code != exitUsage {
		t.Errorf("bad --limit exited %d, want %d", code, exitUsage)
	}
}

func TestNewAppRejectsBadBackendLists(t *testing.T) {
	cases := map[string][]backend.Factory{
		"empty":      nil,
		"nil entry":  {sim.NewFactory(), nil},
		"empty name": {named{""}},
		"duplicate":  {sim.NewFactory(), shell.NewFactory(), sim.NewFactory()},
	}
	for name, fs := range cases {
		if _, err := newApp("test", fs); err == nil {
			t.Errorf("%s: newApp accepted it", name)
		}
	}
}

func TestFirstBackendIsTheDefault(t *testing.T) {
	a := mustApp(t, shell.NewFactory(), sim.NewFactory())
	c := a.newCommon("report", "")
	if got := c.fs.Lookup("backend").DefValue; got != "shell" {
		t.Errorf("--backend default = %q, want shell", got)
	}
	if got := mustApp(t).newCommon("report", "").fs.Lookup("backend").DefValue; got != "sim" {
		t.Errorf("stock order: --backend default = %q, want sim", got)
	}
}

// A binary without the sim backend still has a working 'sim' command.
func TestSimWithoutSimBackend(t *testing.T) {
	state := filepath.Join(t.TempDir(), "fleet.json")
	quietStdout(t)

	a := mustApp(t, shell.NewFactory())
	for _, s := range [][]string{
		{"sim", "init", "--sim-state", state},
		{"sim", "stage", "--sim-state", state, "--to", "v20.0.1", "--limit", "users/ALL"},
	} {
		if code := a.run(s); code != exitOK {
			t.Fatalf("%v exited %d", s, code)
		}
	}
}

// mustApp builds an app from fs, or from the stock list (sim, shell) when
// fs is empty.
func mustApp(t *testing.T, fs ...backend.Factory) *app {
	t.Helper()
	if len(fs) == 0 {
		fs = []backend.Factory{sim.NewFactory(), shell.NewFactory()}
	}
	a, err := newApp("test", fs)
	if err != nil {
		t.Fatal(err)
	}

	return a
}

func quietStdout(t *testing.T) {
	t.Helper()
	devnull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = devnull
	t.Cleanup(func() {
		os.Stdout = stdout
		devnull.Close()
	})
}

// named is a Factory that only has a name.
type named struct{ name string }

func (n named) Name() string                { return n.name }
func (n named) Describe() string            { return "test backend" }
func (n named) RegisterFlags(*flag.FlagSet) {}
func (n named) Open(context.Context, roll.Logger) (backend.Backend, error) {
	return nil, errors.New("not implemented")
}
