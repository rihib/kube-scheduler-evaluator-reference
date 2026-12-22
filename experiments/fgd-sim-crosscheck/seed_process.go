package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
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
	var captured bytes.Buffer
	if cmd.Stderr == nil {
		cmd.Stderr = &captured
	}
	if runErr := cmd.Run(); runErr != nil {
		return fmt.Errorf("%s %v: %w (output: %s)", c.Path, c.Args, runErr, outputHint(c, captured.String()))
	}
	return nil
}

const capturedStderrLimit = 4096

func outputHint(c command, captured string) string {
	if c.StderrPath != "" {
		return c.StderrPath
	}
	captured = strings.TrimSpace(captured)
	if len(captured) > capturedStderrLimit {
		captured = captured[len(captured)-capturedStderrLimit:]
	}
	switch {
	case captured != "":
		return captured
	case c.StdoutPath != "":
		return c.StdoutPath
	}
	return "nothing written to the standard error"
}
