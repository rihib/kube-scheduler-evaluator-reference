// Command gpu2023 replays Alibaba's gpu-v2023 openb trace (nodes and pods in openb's
// CSV shape) with the schedulers named by --schedulers (kube-scheduler's default
// profile unless told otherwise). GPUs are the nvidia.com/gpu extended resource.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

const (
	defaultNodeList = "https://raw.githubusercontent.com/alibaba/clusterdata/refs/heads/master/cluster-trace-gpu-v2023/csv/openb_node_list_all_node.csv"
	defaultPodList  = "https://raw.githubusercontent.com/alibaba/clusterdata/refs/heads/master/cluster-trace-gpu-v2023/csv/openb_pod_list_default.csv"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr, nil, nil))
}

// run parses args in the same shape as the real command line and runs the scenario.
// recordWriterFactory and referenceCommitProvider are injected so tests can pass Fakes;
// nil selects their real implementations.
func run(
	args []string, stderr io.Writer,
	recordWriterFactory evaluator.RecordWriterFactory,
	referenceCommitProvider func() (string, error),
) int {
	fs := flag.NewFlagSet("gpu2023", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodes := fs.String("nodes", defaultNodeList, "openb node list CSV: a file path or an http(s) URL")
	pods := fs.String("pods", defaultPodList, "openb pod list CSV: a file path or an http(s) URL")
	iterations := fs.Int("iterations", 1, "number of times to repeat the run")
	schedulers := fs.String("schedulers", "default", "comma-separated names of the schedulers to run, in order")
	outDir := fs.String("out", "log", "directory each run's transition record is written to")
	metricsURL := fs.String("metrics-url", "", "where to send metrics, e.g. http://localhost:8428 (empty: none are sent)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	events, err := readEvents(*nodes, *pods)
	if err != nil {
		fmt.Fprintf(stderr, "gpu2023: %v\n", err)
		return 1
	}

	return runner.Run(context.Background(), runner.Params{
		Scenario:            runner.Scenario{Name: clusterdata.GPU2023Name, Events: events},
		Schedulers:          runner.ParseSchedulers(*schedulers),
		Iterations:          *iterations,
		OutDir:              *outDir,
		MetricsURL:          *metricsURL,
		RecordWriterFactory: recordWriterFactory,
		ReferenceCommit:     referenceCommitProvider,
		Stderr:              stderr,
	})
}

func readEvents(nodesLocation, podsLocation string) ([]definition.Event, error) {
	nodes, err := open(nodesLocation)
	if err != nil {
		return nil, fmt.Errorf("node list: %w", err)
	}
	defer nodes.Close()
	pods, err := open(podsLocation)
	if err != nil {
		return nil, fmt.Errorf("pod list: %w", err)
	}
	defer pods.Close()
	return clusterdata.GPU2023Events(nodes, pods)
}

// open opens a CSV that is either an http(s) URL or a file path.
func open(location string) (io.ReadCloser, error) {
	if !strings.HasPrefix(location, "http://") && !strings.HasPrefix(location, "https://") {
		return os.Open(location)
	}
	resp, err := http.Get(location)
	if err != nil {
		return nil, fmt.Errorf("failed to download %s: %w", location, err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("unexpected status %s while downloading %s", resp.Status, location)
	}
	return resp.Body, nil
}
