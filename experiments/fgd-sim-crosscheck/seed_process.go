package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
)

type execStarter struct{}

func (execStarter) Run(ctx context.Context, c command) (err error) {
	cmd := exec.CommandContext(ctx, c.Path, c.Args...)
	var files []*os.File
	defer func() {
		for _, f := range files {
			err = errors.Join(err, f.Close())
		}
	}()
	open := func(path string) (*os.File, error) {
		f, err := os.Create(path)
		if err == nil {
			files = append(files, f)
		}
		return f, err
	}
	if c.StdoutPath != "" {
		out, err := open(c.StdoutPath)
		if err != nil {
			return err
		}
		cmd.Stdout = out
		if c.StderrPath == c.StdoutPath {
			cmd.Stderr = out
		}
	}
	if c.StderrPath != "" && c.StderrPath != c.StdoutPath {
		errFile, err := open(c.StderrPath)
		if err != nil {
			return err
		}
		cmd.Stderr = errFile
	}
	if runErr := cmd.Run(); runErr != nil {
		return fmt.Errorf("%s %v: %w (output: %s)", c.Path, c.Args, runErr, outputHint(c))
	}
	return nil
}

func outputHint(c command) string {
	for _, path := range []string{c.StderrPath, c.StdoutPath} {
		if path != "" {
			return path
		}
	}
	return "not kept"
}
