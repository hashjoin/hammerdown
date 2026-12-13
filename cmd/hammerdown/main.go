// Command hammerdown is a CLI control plane for rolling restarts and
// upgrades across large sharded fleets. Put the hammer down. Keep the brakes.
package main

import (
	"os"

	"github.com/hashjoin/hammerdown/cli"
)

// set with -ldflags "-X main.version=..."
var version = "dev"

func main() {
	os.Exit(cli.Main(version, backends()))
}
