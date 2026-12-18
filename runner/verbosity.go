package runner

import (
	"flag"
	"fmt"

	"k8s.io/klog/v2"
)

func setSchedulerLogVerbosity(level int) (restore func(), err error) {
	fs := flag.NewFlagSet("klog", flag.ContinueOnError)
	klog.InitFlags(fs)
	verbosity := fs.Lookup("v")
	previous := verbosity.Value.String()
	if err := fs.Set("v", fmt.Sprint(level)); err != nil {
		return nil, fmt.Errorf("failed to set the kube-scheduler's log verbosity to %d: %w", level, err)
	}
	return func() { _ = verbosity.Value.Set(previous) }, nil
}
