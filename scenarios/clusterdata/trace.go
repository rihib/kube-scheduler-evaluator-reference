package clusterdata

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultInterval is the wait before an event when the trace gives none.
	DefaultInterval = time.Second

	// NodeDeletionDelay is the interval between the last pod creation and the node deletions.
	// It must be long enough for every pod to finish, because the nodes are deleted
	// so that the next iteration or scenario starts from an empty cluster.
	// If a pod is still running or pending when the nodes are deleted,
	// the pending pods cannot be scheduled and the evaluator fails at the finish event.
	NodeDeletionDelay = 100 * 365 * 24 * time.Hour
)

// PodRecord is one row of the openb pod CSV, parsed into typed fields.
type PodRecord struct {
	Name          string
	CPUMilli      int64
	MemoryMiB     int64
	GPUCount      int64
	GPUMilli      int64
	GPUSpec       string
	QoS           string
	Phase         string
	CreationTime  int64
	DeletionTime  int64
	ScheduledTime int64
}

// NodeRecord is one row of the openb node CSV, parsed into typed fields,
// without building a corev1.Node: each scenario decides how to represent a
// node's GPUs.
type NodeRecord struct {
	Name      string
	CPUMilli  int64
	MemoryMiB int64
	GPUCount  int64
	Model     string
}

// ReadNodes reads the openb node CSV from r into typed records,
// without building any corev1.Node or deciding how its GPUs are
// represented.
//
// sn,cpu_milli,memory_mib,gpu,model
// openb-node-0229,96000,786432,8,V100M32
func ReadNodes(r io.Reader) ([]NodeRecord, error) {
	reader := csv.NewReader(r)
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true

	var records []NodeRecord
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("clusterdata: node csv read error: %w", err)
		}
		if len(record) < 5 {
			return nil, fmt.Errorf("clusterdata: malformed node record (len=%d)", len(record))
		}

		name := strings.TrimSpace(record[0])
		if strings.EqualFold(name, "sn") {
			continue
		}

		cpuMilli, err := ParseIntField(record[1], "cpu_milli")
		if err != nil {
			return nil, err
		}
		memoryMiB, err := ParseIntField(record[2], "memory_mib")
		if err != nil {
			return nil, err
		}
		gpuCount, err := ParseIntField(record[3], "gpu")
		if err != nil {
			return nil, err
		}
		model := strings.TrimSpace(record[4])

		records = append(records, NodeRecord{
			Name:      name,
			CPUMilli:  cpuMilli,
			MemoryMiB: memoryMiB,
			GPUCount:  gpuCount,
			Model:     model,
		})
	}

	return records, nil
}

// ReadPods reads the openb pod CSV from podsCSV into typed
// records, without filtering, sampling, or ordering them.
// scheduled_time is empty for Pending pods in the openb trace
// (they were never scheduled); any other phase with an empty scheduled_time
// is unexpected data, so it is still treated as an error.
//
// name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time
func ReadPods(podsCSV io.Reader) ([]PodRecord, error) {
	reader := csv.NewReader(podsCSV)
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true

	var records []PodRecord
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("clusterdata: pod csv read error: %w", err)
		}
		if len(record) < 11 {
			return nil, fmt.Errorf("clusterdata: malformed pod record (len=%d)", len(record))
		}

		name := strings.TrimSpace(record[0])
		if strings.EqualFold(name, "name") {
			continue
		}
		if name == "" {
			return nil, fmt.Errorf("clusterdata: pod record with empty name")
		}

		cpuMilli, err := ParseIntField(record[1], "cpu_milli")
		if err != nil {
			return nil, err
		}
		memoryMiB, err := ParseIntField(record[2], "memory_mib")
		if err != nil {
			return nil, err
		}
		gpuCount, err := ParseIntField(record[3], "num_gpu")
		if err != nil {
			return nil, err
		}
		gpuMilli, err := ParseIntField(record[4], "gpu_milli")
		if err != nil {
			return nil, err
		}
		gpuSpec := strings.TrimSpace(record[5])
		qos := strings.TrimSpace(record[6])
		phase := strings.TrimSpace(record[7])
		creationTime, err := ParseIntField(record[8], "creation_time")
		if err != nil {
			return nil, err
		}
		deletionTime, err := ParseIntField(record[9], "deletion_time")
		if err != nil {
			return nil, err
		}

		var scheduledTime int64
		if strings.EqualFold(phase, "Pending") {
			scheduledTime, err = parseOptionalIntField(record[10], "scheduled_time")
		} else {
			scheduledTime, err = ParseIntField(record[10], "scheduled_time")
		}
		if err != nil {
			return nil, err
		}
		if deletionTime < scheduledTime {
			return nil, fmt.Errorf("clusterdata: negative execution duration for %s", name)
		}

		records = append(records, PodRecord{
			Name:          name,
			CPUMilli:      cpuMilli,
			MemoryMiB:     memoryMiB,
			GPUCount:      gpuCount,
			GPUMilli:      gpuMilli,
			GPUSpec:       gpuSpec,
			QoS:           qos,
			Phase:         phase,
			CreationTime:  creationTime,
			DeletionTime:  deletionTime,
			ScheduledTime: scheduledTime,
		})
	}

	return records, nil
}

// parseOptionalIntField parses field like ParseIntField, except an empty
// value parses as 0 instead of failing.
func parseOptionalIntField(raw, field string) (int64, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	return ParseIntField(raw, field)
}

// ParseIntField parses a CSV field as a base-10 integer, naming field in the
// error when it is empty or not a number.
func ParseIntField(raw, field string) (int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, fmt.Errorf("%s field is empty", field)
	}
	value, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value %q: %w", field, raw, err)
	}
	return value, nil
}

// MixPods returns pods in a random order chosen by rng, then stably sorted by
// creation time. rng.Perm puts them in a random order first, and the stable
// sort keeps that random order among pods that share the same creation time,
// which is how their submission order gets shuffled.
func MixPods(pods []PodRecord, rng *rand.Rand) []PodRecord {
	perm := rng.Perm(len(pods))
	ordered := make([]PodRecord, len(pods))
	for i, from := range perm {
		ordered[i] = pods[from]
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].CreationTime < ordered[j].CreationTime
	})
	return ordered
}

// InputID is the identifier of the input a run is given: the name of the pod list's
// CSV file, without its extension.
func InputID(podsPath string) string {
	return strings.TrimSuffix(filepath.Base(podsPath), ".csv")
}
