package runner

import (
	"flag"
	"fmt"

	"k8s.io/klog/v2"
)

func setSchedulerLogVerbosity(level int) error {
	fs := flag.NewFlagSet("klog", flag.ContinueOnError)
	klog.InitFlags(fs)
	if err := fs.Set("v", fmt.Sprint(level)); err != nil {
		return fmt.Errorf("failed to set the kube-scheduler's log verbosity to %d: %w", level, err)
	}
	return nil
}
