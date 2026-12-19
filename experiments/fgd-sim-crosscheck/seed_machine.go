package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type machineProbe struct {
	key  string
	path string
	args []string
}

func (f *seedFlags) describeMachine(ctx context.Context, starter processStarter, now func() time.Time) error {
	probes := []machineProbe{{"uname", "uname", []string{"-a"}}}
	if runtime.GOOS == "darwin" {
		probes = append(probes,
			machineProbe{"cpu", "sysctl", []string{"-n", "machdep.cpu.brand_string"}},
			machineProbe{"memsize", "sysctl", []string{"-n", "hw.memsize"}},
		)
	}
	values := map[string]string{}
	for _, p := range probes {
		out := filepath.Join(f.logDir(), "machine-"+p.key+".txt")
		if err := starter.Run(ctx, command{Path: p.path, Args: p.args, StdoutPath: out}); err != nil {
			return fmt.Errorf("describing the machine with %s: %w", p.path, err)
		}
		text, err := os.ReadFile(out)
		if err != nil {
			return err
		}
		values[p.key] = strings.TrimSpace(string(text))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "captured_at_utc: %s\n", now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "uname: %s\n", values["uname"])
	fmt.Fprintf(&b, "goos: %s\ngoarch: %s\nncpu: %d\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	for _, key := range []string{"cpu", "memsize"} {
		if value, ok := values[key]; ok {
			fmt.Fprintf(&b, "%s: %s\n", key, value)
		}
	}
	return os.WriteFile(filepath.Join(f.outDir, "machine.txt"), []byte(b.String()), 0o644)
}
