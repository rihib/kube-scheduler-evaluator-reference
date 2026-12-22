package main

import (
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/experiments/fgd-sim-crosscheck/scenario"
)

type inputFlags struct {
	nodesPath string
	podsPath  string
	params    scenario.Params
}

func (f *inputFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.nodesPath, "nodes", ".cache/clusterdata/openb_pod_list_default/openb_node_list_gpu_node.yaml", "node file FGD's conversion wrote")
	fs.StringVar(&f.podsPath, "pods", ".cache/clusterdata/openb_pod_list_default/openb_pod_list_default.yaml", "pod file FGD's conversion wrote")
	fs.Int64Var(&f.params.Seed, "seed", 42, "seed of the random numbers the original simulator draws pods and node names with")
	fs.Float64Var(&f.params.Inflation, "inflation", 1.3, "how many times the cluster's GPU capacity the pods' GPU requests are added up to")
	fs.DurationVar(&f.params.Delta, "delta", time.Second, "virtual time between two pod submissions")
}

func (f *inputFlags) validate(command string, stderr io.Writer) bool {
	if !(f.params.Inflation > 0) || math.IsInf(f.params.Inflation, 0) {
		fmt.Fprintf(stderr, "%s: --inflation must be a positive finite number, got %v\n", command, f.params.Inflation)
		return false
	}
	if f.params.Delta <= 0 {
		fmt.Fprintf(stderr, "%s: --delta must be greater than 0, got %v\n", command, f.params.Delta)
		return false
	}
	return true
}

func (f *inputFlags) inputID(command string, stderr io.Writer) (string, bool) {
	id := strings.TrimSuffix(filepath.Base(f.podsPath), ".yaml")
	if !strings.HasPrefix(id, "openb") {
		fmt.Fprintf(stderr, "%s: --pods file name %q does not start with the openb trace name; this command only supports the openb trace\n", command, id)
		return "", false
	}
	return id, true
}

func (f *inputFlags) readFiles() (nodes, pods []byte, err error) {
	if nodes, err = os.ReadFile(f.nodesPath); err != nil {
		return nil, nil, err
	}
	if pods, err = os.ReadFile(f.podsPath); err != nil {
		return nil, nil, err
	}
	return nodes, pods, nil
}
