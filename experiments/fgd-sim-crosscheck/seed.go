package main

import (
	"context"
	"io"
)

type command struct {
	Path       string
	Args       []string
	StdoutPath string
	StderrPath string
}

type processStarter interface {
	Run(ctx context.Context, c command) error
}

func runSeed(args []string, stdout, stderr io.Writer, starter processStarter) int {
	return 0
}
