// Package cli is the hammerdown command line: report, roll, unlock, sim,
// backends and version.
//
// cmd/hammerdown is a thin main around [Main]. A backend with its own
// dependencies (client libraries this module must not import) lives in its
// own repository, requires a tagged hammerdown and builds its own main the
// same way:
//
//	func main() {
//		os.Exit(cli.Main(version, []backend.Factory{
//			sim.NewFactory(),
//			shell.NewFactory(),
//			k8s.NewFactory(), // from your module
//		}))
//	}
package cli

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"

	"github.com/hashjoin/hammerdown/backend"
)

// logFlags: UTC with microseconds, so log lines line up with dashboards and
// other hosts' logs regardless of where the operator sits.
const logFlags = log.LstdFlags | log.Lmicroseconds | log.LUTC

const banner = `hammerdown - put the hammer down, keep the brakes.

A CLI control plane for rolling restarts and upgrades across large
sharded fleets: thousands of nodes, explicit workers, exact fail-fast.

Usage:
  hammerdown <command> [flags]

Commands:
  report     fleet state: counts by state, Keyspace:Build table, build matrix
  roll       restart RestartWait nodes shard by shard (dry-run by default)
  unlock     show who holds a lock; release it only if its holder is gone
  sim        manage the simulated 11,000-node demo fleet (init, stage)
  backends   list compiled-in backends
  version    print version

Run 'hammerdown <command> -h' for flags.

Quick start (simulated fleet, nothing real is touched):
  hammerdown sim init
  hammerdown sim stage --to v20.0.1
  hammerdown report
  hammerdown roll --workers 64                             # dry run
  hammerdown roll --workers 64 --dry-run=false --yes       # for real (sim)
`

// exit codes
const (
	exitOK       = 0
	exitFailures = 1
	exitUsage    = 2
)

// Main runs the CLI on os.Args[1:] and returns the process exit code.
//
// factories are the backends compiled into the binary, in the order
// 'hammerdown backends' and --backend's help list them. The first one is
// the --backend default, so put the one that touches nothing real (sim)
// first. Names must be non-empty and unique; Main refuses to start otherwise.
func Main(version string, factories []backend.Factory) int {
	log.SetFlags(logFlags)

	a, err := newApp(version, factories)
	if err != nil {
		fmt.Fprintln(os.Stderr, "hammerdown:", err)

		return exitFailures
	}

	return a.run(os.Args[1:])
}

// app is one binary's CLI: its version and its compiled-in backends.
type app struct {
	version   string
	factories []backend.Factory
}

func newApp(version string, factories []backend.Factory) (*app, error) {
	if len(factories) == 0 {
		return nil, errors.New("no backends compiled in")
	}

	seen := make(map[string]bool, len(factories))
	for i, f := range factories {
		if f == nil {
			return nil, fmt.Errorf("backend #%d is nil", i+1)
		}
		name := f.Name()
		if name == "" {
			return nil, fmt.Errorf("backend #%d (%s) has an empty name", i+1, f.Describe())
		}
		if seen[name] {
			return nil, fmt.Errorf("backend %q is compiled in twice", name)
		}
		seen[name] = true
	}

	return &app{version: version, factories: slices.Clone(factories)}, nil
}

func (a *app) run(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, banner)

		return exitUsage
	}

	var err error
	switch args[0] {
	case "report":
		err = a.cmdReport(args[1:])
	case "roll":
		err = a.cmdRoll(args[1:])
	case "unlock":
		err = a.cmdUnlock(args[1:])
	case "sim":
		err = a.cmdSim(args[1:])
	case "backends":
		for _, f := range a.factories {
			fmt.Printf("%-10s %s\n", f.Name(), f.Describe())
		}
	case "version", "--version", "-v":
		fmt.Println("hammerdown", a.version)
	case "help", "-h", "--help":
		fmt.Print(banner)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", args[0], banner)

		return exitUsage
	}

	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, flag.ErrHelp):
		return exitOK
	case errors.Is(err, errUsage):
		fmt.Fprintln(os.Stderr, "error:", err)

		return exitUsage
	default:
		log.Printf("ERROR: %v", err)
		explainHeld(err)

		return exitFailures
	}
}

var errUsage = errors.New("usage")
