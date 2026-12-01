// Package runner runs one experiment's scenario through kube-scheduler-evaluator once
// for each scheduler an experimenter names, in the order named.
package runner

import (
	"context"
	"io"

	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// Scenario is the input an experiment feeds every scheduler: the events (node and job
// creations and deletions) in the order they happen.
type Scenario struct {
	Name   string
	Events []definition.Event
}

// Params is everything Run needs from an experiment's entry point.
type Params struct {
	Scenario   Scenario
	Schedulers []string
	Iterations int
	OutDir     string

	// Identity carries the input's part of each record's header (trace, seed, rho);
	// Run fills in the reference commit and the scheduler's description.
	Identity definition.RunIdentity
	// Header and Adapter are accepted for the evaluator to receive once it can use
	// them; Run does not pass them on yet.
	Header  map[string]string
	Adapter any

	// MetricsURL is where metrics are sent. Empty means no metrics are sent.
	MetricsURL string

	// RecordWriterFactory and ReferenceCommit replace where records are written and
	// how the reference repository's commit is found; nil selects the real ones.
	RecordWriterFactory evaluator.RecordWriterFactory
	ReferenceCommit     func() (string, error)

	Stderr io.Writer
}

// Run runs p.Scenario once per scheduler in p.Schedulers and returns the process exit
// code.
func Run(ctx context.Context, p Params) int { return 1 }
