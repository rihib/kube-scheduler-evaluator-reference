package main

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

func (f *seedFlags) runAll(ctx context.Context, starter processStarter) error {
	var jobs []func(context.Context) error
	for _, s := range f.chosenSchedulers() {
		dirs := []string{f.originalOutputDir(s)}
		if !f.onlyOriginal {
			dirs = append(dirs, f.evaluatorRecordsDir(s))
			jobs = append(jobs, func(ctx context.Context) error { return f.runEvaluator(ctx, starter, s) })
		}
		for _, dir := range dirs {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
		}
		jobs = append(jobs, func(ctx context.Context) error { return starter.Run(ctx, f.originalCommand(s)) })
	}
	return runJobs(ctx, f.parallel, jobs)
}

func runJobs(ctx context.Context, parallel int, jobs []func(context.Context) error) error {
	slots := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures error
	for _, job := range jobs {
		slots <- struct{}{}
		mu.Lock()
		failed := failures != nil
		mu.Unlock()
		if failed {
			<-slots
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			if err := job(ctx); err != nil {
				mu.Lock()
				failures = errors.Join(failures, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return failures
}

func (f *seedFlags) runEvaluator(ctx context.Context, starter processStarter, s seedScheduler) error {
	run := f.evaluatorCommand(s)
	if err := starter.Run(ctx, run); err != nil {
		return err
	}
	if !s.logsScores() {
		return nil
	}
	tieRatesDir := filepath.Join(f.outDir, "tie-rates", "evaluator")
	if err := os.MkdirAll(tieRatesDir, 0o755); err != nil {
		return err
	}
	count := command{Path: filepath.Join(f.binDir, "tierate"), Args: []string{
		"--log=" + run.StderrPath, "--scorer=" + s.scorer, "--output=" + filepath.Join(tieRatesDir, s.profile+".csv"),
	}}
	if err := starter.Run(ctx, count); err != nil {
		return err
	}
	return gzipAndRemove(run.StderrPath)
}

func gzipAndRemove(path string) (err error) {
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(path + ".gz")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	w, err := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, in); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return os.Remove(path)
}
