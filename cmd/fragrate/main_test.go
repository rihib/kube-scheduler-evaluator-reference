package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
)

type recordBuilder struct {
	lines []string
}

func newRecord() *recordBuilder {
	return &recordBuilder{lines: []string{`{"evaluation_id":"e","scenario_id":"s","iteration":0,"scheduler":{"kind":"custom","profile":"Any"}}`}}
}

func at(seconds int) string {
	return fmt.Sprintf("2024-01-01T00:%02d:%02d.000000000Z", seconds/60, seconds%60)
}

func (r *recordBuilder) add(seconds int, fields string) *recordBuilder {
	r.lines = append(r.lines, fmt.Sprintf(`{"time":%q,"seq":%d,%s}`, at(seconds), len(r.lines), fields))
	return r
}

func (r *recordBuilder) registerNode(seconds int, node, capacity string) *recordBuilder {
	return r.add(seconds, fmt.Sprintf(`"operation":"register_node","component_id":%q,"state":"resource_capacity","after":%s`, node, capacity))
}

func (r *recordBuilder) labelNode(seconds int, node, labels string) *recordBuilder {
	return r.add(seconds, fmt.Sprintf(`"operation":"register_node","component_id":%q,"state":"node_attribute","after":%s`, node, labels))
}

func (r *recordBuilder) createTask(seconds int, instance, task, request, detail string) *recordBuilder {
	immutable := fmt.Sprintf(`"resource_request":%s`, request)
	if detail != "" {
		immutable += fmt.Sprintf(`,"request_detail":%s`, detail)
	}
	return r.add(seconds, fmt.Sprintf(`"operation":"create_task","component_id":%q,"task_id":%q,"state":"instance_status","after":"pending","task_immutable":{%s}`, instance, task, immutable))
}

func (r *recordBuilder) createAddedTask(seconds int, instance, task, request, detail string) *recordBuilder {
	immutable := fmt.Sprintf(`"job_id":%q,"resource_request":%s`, alibaba.AddedJobUID, request)
	if detail != "" {
		immutable += fmt.Sprintf(`,"request_detail":%s`, detail)
	}
	return r.add(seconds, fmt.Sprintf(`"operation":"create_task","component_id":%q,"task_id":%q,"state":"instance_status","after":"pending","task_immutable":{%s}`, instance, task, immutable))
}

func (r *recordBuilder) recreate(seconds int, instance, task string) *recordBuilder {
	return r.add(seconds, fmt.Sprintf(`"operation":"recreate","component_id":%q,"task_id":%q,"state":"instance_status","after":"pending"`, instance, task))
}

func (r *recordBuilder) bind(seconds int, instance, task, node, allocated string) *recordBuilder {
	r.add(seconds, fmt.Sprintf(`"operation":"assign_node","component_id":%q,"task_id":%q,"state":"assigned_node","after":%q`, instance, task, node))
	r.add(seconds, fmt.Sprintf(`"operation":"assign_node","component_id":%q,"task_id":%q,"state":"allocated_resource","state_key":%q,"after":%s`, node, task, instance, allocated))
	return r.add(seconds, fmt.Sprintf(`"operation":"start","component_id":%q,"task_id":%q,"state":"instance_status","before":"pending","after":"running"`, instance, task))
}

func (r *recordBuilder) release(seconds int, instance, task, node, allocated string) *recordBuilder {
	r.add(seconds, fmt.Sprintf(`"operation":"complete","component_id":%q,"task_id":%q,"state":"instance_status","before":"running","after":"completed"`, instance, task))
	return r.add(seconds, fmt.Sprintf(`"operation":"release","component_id":%q,"task_id":%q,"state":"allocated_resource","state_key":%q,"before":%s,"after":null`, node, task, instance, allocated))
}

func (r *recordBuilder) deleteInstance(seconds int, instance, task string) *recordBuilder {
	return r.add(seconds, fmt.Sprintf(`"operation":"delete","component_id":%q,"task_id":%q,"state":"instance_status","before":"pending","after":"deleted"`, instance, task))
}

func (r *recordBuilder) rejectInstance(seconds int, instance, task string) *recordBuilder {
	return r.add(seconds, fmt.Sprintf(`"operation":"reject","component_id":%q,"task_id":%q,"state":"instance_status","before":"pending","after":"rejected"`, instance, task))
}

func (r *recordBuilder) deregisterNode(seconds int, node string) *recordBuilder {
	return r.add(seconds, fmt.Sprintf(`"operation":"deregister_node","component_id":%q,"state":"node_information","before":true,"after":null`, node))
}

func (r *recordBuilder) text() string { return strings.Join(r.lines, "\n") + "\n" }

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

func runFragrate(t *testing.T, record string) (code int, stderr string, rows []string) {
	t.Helper()
	recordPath := writeTempFile(t, "record.jsonl", record)
	outputPath := filepath.Join(t.TempDir(), "out", "series.csv")

	var errBuf bytes.Buffer
	code = run([]string{"--record=" + recordPath, "--output=" + outputPath}, &errBuf)
	content, err := os.ReadFile(outputPath)
	if err != nil {
		return code, errBuf.String(), nil
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if lines[0] != "time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli" {
		t.Fatalf("header = %q", lines[0])
	}
	return code, errBuf.String(), lines[1:]
}

func mustRun(t *testing.T, record *recordBuilder) []string {
	t.Helper()
	code, stderr, rows := runFragrate(t, record.text())
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	return rows
}

func wantRows(t *testing.T, rows []string, want ...string) {
	t.Helper()
	if len(rows) != len(want) {
		t.Fatalf("got %d row(s), want %d:\n%s", len(rows), len(want), strings.Join(rows, "\n"))
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("row %d = %q, want %q", i, rows[i], want[i])
		}
	}
}

func row(seconds int, fragmentation, free, pending int) string {
	return fmt.Sprintf("%s,%d,%d,%d", at(seconds), fragmentation, free, pending)
}

const (
	oneGPUNode    = `{"cpu":"1","gpu#0":"1000"}`
	cpuOnly       = `{"cpu":"1","memory":"1Mi"}`
	noCPU         = `{"cpu":"0","memory":"1Mi"}`
	halfGPU       = `{"gpu":{"shares":["500"]}}`
	halfGPUOf     = `{"gpu":{"model":%q,"shares":["500"]}}`
	allocatedHalf = `{"cpu":"0","gpu#0":"500"}`
)

func TestRun_WritesTheFragmentationSeriesOfARecordAlone(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(0, "i2", "t2", cpuOnly, "").
		bind(10, "i1", "t1", "n0", allocatedHalf)

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(10, 250, 500, 0),
	)
}

func TestRun_CreatesTheDirectoryOfTheOutput(t *testing.T) {
	recordPath := writeTempFile(t, "record.jsonl", newRecord().registerNode(0, "n0", oneGPUNode).text())
	outputPath := filepath.Join(t.TempDir(), "a", "b", "series.csv")

	var stderr bytes.Buffer
	code := run([]string{"--record=" + recordPath, "--output=" + outputPath}, &stderr)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if _, err := os.Stat(outputPath); err != nil {
		t.Errorf("the output was not written: %v", err)
	}
}

func TestRun_FailsWhenTheRecordOrTheOutputIsNotGiven(t *testing.T) {
	for name, args := range map[string][]string{
		"no record": {"--output=" + filepath.Join(t.TempDir(), "o.csv")},
		"no output": {"--record=" + writeTempFile(t, "r.jsonl", newRecord().text())},
	} {
		var stderr bytes.Buffer
		if code := run(args, &stderr); code != 2 {
			t.Errorf("%s: exit code = %d, want 2", name, code)
		}
		if stderr.String() == "" {
			t.Errorf("%s: stderr is empty, want a message", name)
		}
	}
}

func TestRun_FailsWhenTheRecordDoesNotExist(t *testing.T) {
	var stderr bytes.Buffer
	code := run([]string{"--record=/no/such/record.jsonl", "--output=" + filepath.Join(t.TempDir(), "o.csv")}, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stderr.String() == "" {
		t.Errorf("stderr is empty, want a message")
	}
}

func TestRun_FailsWhenARecordLineIsNotJSON(t *testing.T) {
	code, stderr, _ := runFragrate(t, newRecord().text()+"not json at all\n")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "line 2") {
		t.Errorf("stderr = %q, want it to name the line", stderr)
	}
}

func TestRun_FailsWhenTheRecordIsEmpty(t *testing.T) {
	code, stderr, _ := runFragrate(t, "")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stderr == "" {
		t.Errorf("stderr is empty, want a message")
	}
}

func TestRun_FailsWhenAGPUCapacityIsNotAnInteger(t *testing.T) {
	code, stderr, _ := runFragrate(t, newRecord().registerNode(0, "n0", `{"cpu":"1","gpu#0":"half"}`).text())

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "n0") {
		t.Errorf("stderr = %q, want it to name the node", stderr)
	}
}

func TestRun_FailsWhenACapacityOfAnotherResourceIsNotAQuantity(t *testing.T) {
	code, _, _ := runFragrate(t, newRecord().registerNode(0, "n0", `{"cpu":"lots","gpu#0":"1000"}`).text())

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
}

func TestRun_FailsWhenACreatedTaskCarriesNoImmutableState(t *testing.T) {
	record := newRecord().registerNode(0, "n0", oneGPUNode).
		add(0, `"operation":"create_task","component_id":"i1","task_id":"t1","state":"instance_status","after":"pending"`)

	code, stderr, _ := runFragrate(t, record.text())

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "t1") {
		t.Errorf("stderr = %q, want it to name the task", stderr)
	}
}

func TestRun_FailsWhenATasksCPURequestIsNotAQuantity(t *testing.T) {
	record := newRecord().registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", `{"cpu":"lots"}`, halfGPU)

	code, stderr, _ := runFragrate(t, record.text())

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "t1") {
		t.Errorf("stderr = %q, want it to name the task", stderr)
	}
}

func TestRun_FailsWhenATasksGPURequestDetailIsNotOneTheAdapterWrites(t *testing.T) {
	record := newRecord().registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, `{"gpu":["500"]}`)

	code, stderr, _ := runFragrate(t, record.text())

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "t1") {
		t.Errorf("stderr = %q, want it to name the task", stderr)
	}
}

func TestRun_ReadsATaskWithoutAResourceRequestAsAskingForNoCPU(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		add(0, `"operation":"create_task","component_id":"i1","task_id":"t1","state":"instance_status","after":"pending","task_immutable":{"request_detail":`+halfGPU+`}`)

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 0, 1000, 500))
}

func TestRun_ReturnsTheFreeGPUWhenAnAllocationIsReleased(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(0, "i2", "t2", cpuOnly, "").
		bind(5, "i1", "t1", "n0", allocatedHalf).
		release(15, "i1", "t1", "n0", allocatedHalf)

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(5, 250, 500, 0),
		row(15, 500, 1000, 0),
	)
}

func TestRun_LeavesANodeWithoutGPUsOutOfTheSeries(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		registerNode(0, "cpu-only-node", `{"cpu":"5"}`).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(10, "i2", "t2", cpuOnly, "")

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(10, 500, 1000, 500),
	)
}

func TestRun_CountsEachWaitingTasksOwnRequest(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, `{"gpu":{"shares":["300"]}}`).
		createTask(10, "i2", "t2", noCPU, `{"gpu":{"shares":["700"]}}`).
		bind(10, "i1", "t1", "n0", `{"gpu#0":"300"}`)

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 0, 1000, 300),
		row(10, 0, 700, 700),
	)
}

func TestRun_CountsTheShareOfEveryGPUOfAWaitingRequest(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", `{"cpu":"1","gpu#0":"1000","gpu#1":"1000"}`).
		createTask(0, "i1", "t1", noCPU, `{"gpu":{"shares":["500","500"]}}`)

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 0, 2000, 1000))
}

func TestRun_SumsTheSeriesAcrossGPUNodes(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		registerNode(0, "n1", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(0, "i2", "t2", cpuOnly, "")

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 1000, 2000, 500))
}

func TestRun_DropsADeregisteredNodeFromTheSeries(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		deregisterNode(5, "n0")

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 0, 1000, 500),
		row(5, 0, 0, 500),
	)
}

func TestRun_DropsTheAllocationOfADeregisteredNode(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(0, "i2", "t2", cpuOnly, "").
		bind(5, "i1", "t1", "n0", allocatedHalf).
		deregisterNode(10, "n0")

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(5, 250, 500, 0),
		row(10, 0, 0, 0),
	)
}

func TestRun_StopsCountingAnInstanceDeletedWhileItWaits(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, `{"gpu":{"shares":["300"]}}`).
		createTask(10, "i2", "t2", noCPU, `{"gpu":{"shares":["700"]}}`).
		deleteInstance(15, "i1", "t1")

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 0, 1000, 300),
		row(10, 0, 1000, 1000),
		row(15, 0, 1000, 700),
	)
}

func TestRun_StopsCountingAnInstanceRejectedWhileItWaits(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, `{"gpu":{"shares":["300"]}}`).
		createTask(10, "i2", "t2", noCPU, `{"gpu":{"shares":["700"]}}`).
		rejectInstance(15, "i1", "t1")

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 0, 1000, 300),
		row(10, 0, 1000, 1000),
		row(15, 0, 1000, 700),
	)
}

func TestRun_CountsARecreatedInstanceAsWaitingWithItsTasksRequest(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		deleteInstance(5, "i1", "t1").
		recreate(5, "i1b", "t1").
		createTask(10, "i2", "t2", cpuOnly, "")

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(5, 500, 1000, 500),
		row(10, 500, 1000, 500),
	)
}

func TestRun_LosesTheFreeGPUToARequestOfAnotherModel(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", `{"cpu":"10","gpu#0":"1000"}`).
		labelNode(0, "n0", `{"alibabacloud.com/gpu-card-model":"V100M16"}`).
		createTask(0, "i1", "t1", noCPU, fmt.Sprintf(halfGPUOf, "A100")).
		createTask(0, "i2", "t2", noCPU, fmt.Sprintf(halfGPUOf, "V100M16"))

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 500, 1000, 1000))
}

func TestRun_KeepsTheFreeGPUForARequestThatListsTheModelOfTheNode(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", `{"cpu":"10","gpu#0":"1000"}`).
		labelNode(0, "n0", `{"alibabacloud.com/gpu-card-model":"V100M32"}`).
		createTask(0, "i1", "t1", noCPU, fmt.Sprintf(halfGPUOf, "V100M16|V100M32")).
		createTask(0, "i2", "t2", noCPU, fmt.Sprintf(halfGPUOf, "V100M32|A100"))

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 0, 1000, 1000))
}

func TestRun_LosesTheFreeGPUOfANodeWithoutAModelToARequestThatNamesOne(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", `{"cpu":"10","gpu#0":"1000"}`).
		createTask(0, "i1", "t1", noCPU, fmt.Sprintf(halfGPUOf, "A100")).
		createTask(0, "i2", "t2", noCPU, fmt.Sprintf(halfGPUOf, "V100M16"))

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 1000, 1000, 1000))
}

func TestRun_LeavesDevicesOfAnotherKindOutOfTheSeries(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", `{"cpu":"1","gpu#0":"1000","fpga#0":"1","fpga#1":"1"}`).
		createTask(0, "i1", "t1", noCPU, `{"gpu":{"shares":["500"]},"fpga":2}`).
		createTask(0, "i2", "t2", cpuOnly, "").
		bind(10, "i1", "t1", "n0", `{"cpu":"0","gpu#0":"500","fpga#0":"1","fpga#1":"1"}`)

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(10, 250, 500, 0),
	)
}

func TestRun_LosesTheFreeGPUToARequestThatAsksForMoreCPUThanTheNodeHas(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", `{"cpu":"2"}`, halfGPU)

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 1000, 1000, 500))
}

func TestRun_TakesTheCPUOfAnAllocationOutOfTheNodesFreeCPU(t *testing.T) {
	oneCPU := `{"cpu":"1"}`
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", oneCPU, halfGPU).
		createTask(0, "i2", "t2", oneCPU, halfGPU).
		bind(10, "i1", "t1", "n0", `{"cpu":"1","gpu#0":"500"}`)

	rows := mustRun(t, record)

	wantRows(t, rows,
		row(0, 0, 1000, 1000),
		row(10, 500, 500, 500),
	)
}

func TestRun_ReplaysLinesInTheOrderTheyWereWritten(t *testing.T) {
	ordered := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(0, "i2", "t2", cpuOnly, "").
		bind(10, "i1", "t1", "n0", allocatedHalf)
	shuffled := newRecord()
	for i := len(ordered.lines) - 1; i >= 1; i-- {
		shuffled.lines = append(shuffled.lines, ordered.lines[i])
	}

	rows := mustRun(t, shuffled)

	wantRows(t, rows,
		row(0, 500, 1000, 500),
		row(10, 250, 500, 0),
	)
}

func TestRun_FailsWhenTheLabelsOfANodeAreNotAMapOfStrings(t *testing.T) {
	code, stderr, _ := runFragrate(t, newRecord().registerNode(0, "n0", oneGPUNode).labelNode(0, "n0", `["a"]`).text())

	if code == 0 || !strings.Contains(stderr, "n0") {
		t.Errorf("exit code = %d, stderr = %q, want a failure naming the node", code, stderr)
	}
}

func TestRun_FailsWhenAnAllocationOrAReleaseHasAValueThatIsNotAQuantity(t *testing.T) {
	bad := `{"cpu":"lots"}`
	for name, record := range map[string]*recordBuilder{
		"allocation": newRecord().registerNode(0, "n0", oneGPUNode).
			add(1, `"operation":"assign_node","component_id":"n0","task_id":"t1","state":"allocated_resource","state_key":"i1","after":`+bad),
		"release": newRecord().registerNode(0, "n0", oneGPUNode).
			add(1, `"operation":"release","component_id":"n0","task_id":"t1","state":"allocated_resource","state_key":"i1","before":`+bad+`,"after":null`),
	} {
		code, stderr, _ := runFragrate(t, record.text())
		if code == 0 || !strings.Contains(stderr, "n0") {
			t.Errorf("%s: exit code = %d, stderr = %q, want a failure naming the node", name, code, stderr)
		}
	}
}

func TestRun_BuildsTheDistributionFromTheTasksThatWereNotAddedButStillCountsTheAddedOnesRequests(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createTask(0, "i2", "t2", cpuOnly, "").
		createAddedTask(0, "i3", "t3", `{"cpu":"2"}`, halfGPU)

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 500, 1000, 1000))
}

func TestRun_LeavesAnAddedTaskThatAsksForNoGPUOutOfTheDistribution(t *testing.T) {
	record := newRecord().
		registerNode(0, "n0", oneGPUNode).
		createTask(0, "i1", "t1", noCPU, halfGPU).
		createAddedTask(0, "i2", "t2", cpuOnly, "")

	rows := mustRun(t, record)

	wantRows(t, rows, row(0, 0, 1000, 500))
}
