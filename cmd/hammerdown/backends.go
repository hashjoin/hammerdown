package main

import (
	"github.com/hashjoin/hammerdown/backend"
	"github.com/hashjoin/hammerdown/backend/shell"
	"github.com/hashjoin/hammerdown/backend/sim"
)

// backends is THE injection point for the stock binary. To teach hammerdown
// about your infrastructure, write a package that implements backend.Factory
// and add it here. That's it - flags, help and --backend selection follow.
//
//	return []backend.Factory{
//		sim.NewFactory(),
//		shell.NewFactory(),
//		vitess.NewFactory(), // <- yours
//	}
//
// Order matters: the first backend is the --backend default, and
// 'hammerdown backends' lists them in this order. Keep sim first.
//
// Only standard-library backends belong here. One that needs a client
// library (client-go, a cloud SDK) lives in its own repository, requiring a
// tagged hammerdown, with its own main that calls cli.Main with this list
// plus its own factory. See docs/extending.md.
func backends() []backend.Factory {
	return []backend.Factory{
		sim.NewFactory(),
		shell.NewFactory(),
	}
}
