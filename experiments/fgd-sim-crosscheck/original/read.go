package original

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

const gpuIndexKey = "alibabacloud.com/gpu-index"

var (
	attemptLine   = regexp.MustCompile(`\[\d+\] attempt to create pod\([^/)]+/([^)]+)\)`)
	scheduledLine = regexp.MustCompile(`pod\([^/)]+/([^)]+)\) is scheduled to node\(([^)]+)\)`)
	failedLine    = regexp.MustCompile(`\[\d+\] failed to schedule pod\([^/)]+/([^)]+)\)`)
)

type logOutcomes struct {
	order     []string
	scheduled map[string]string
	failed    map[string]bool
}

func readLog(r io.Reader) (logOutcomes, error) {
	out := logOutcomes{scheduled: map[string]string{}, failed: map[string]bool{}}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if m := attemptLine.FindStringSubmatch(line); m != nil {
			out.order = append(out.order, m[1])
		} else if m := scheduledLine.FindStringSubmatch(line); m != nil {
			out.scheduled[m[1]] = m[2]
		} else if m := failedLine.FindStringSubmatch(line); m != nil {
			out.failed[m[1]] = true
		}
	}
	if err := scanner.Err(); err != nil {
		return logOutcomes{}, fmt.Errorf("original.readLog: %w", err)
	}
	return out, nil
}

func readGPUIndexes(r io.Reader) (map[string][]int, error) {
	indexes := map[string][]int{}
	decoder := yaml.NewYAMLOrJSONDecoder(r, 4096)
	for {
		var pod corev1.Pod
		if err := decoder.Decode(&pod); err != nil {
			if errors.Is(err, io.EOF) {
				return indexes, nil
			}
			return nil, fmt.Errorf("original.readGPUIndexes: %w", err)
		}
		raw, ok := pod.Annotations[gpuIndexKey]
		if !ok {
			continue
		}
		for _, part := range strings.Split(raw, "-") {
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 {
				return nil, fmt.Errorf("original.readGPUIndexes: pod %s has the GPU index %q, which is not indexes joined by '-'", pod.Name, raw)
			}
			indexes[pod.Name] = append(indexes[pod.Name], i)
		}
	}
}
