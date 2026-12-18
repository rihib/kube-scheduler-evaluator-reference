// Command tierate reads the log of one run of a kube-scheduler that logged the score each
// plugin gave each node (klog verbosity 10), and writes how often the highest score was
// shared by more than one node.
package main

import (
	"flag"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("tierate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.String("log", "", "path to the kube-scheduler's log of one run")
	fs.String("scorer", "", "name of the score plugin that is the scheduler's own, as the log names it")
	fs.String("output", "", "path to write the counts to, as CSV")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	return 0
}
