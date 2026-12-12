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
// A backend that needs a client library (client-go, a cloud SDK) doesn't
// belong here: the core module stays standard-library only. Put it in its
// own module with its own main that calls cli.Main with this list plus yours.
func backends() []backend.Factory {
	return []backend.Factory{
		sim.NewFactory(),
		shell.NewFactory(),
	}
}
