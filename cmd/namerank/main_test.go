package main

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type recordBuilder struct {
	lines []string
}

func newRecord() *recordBuilder {
	return &recordBuilder{lines: []string{`{"evaluation_id":"e","scenario_id":"s","iteration":0,"scheduler":{"kind":"custom","profile":"Any"}}`}}
}

func (r *recordBuilder) add(fields string) *recordBuilder {
	r.lines = append(r.lines, fmt.Sprintf(`{"time":"2024-01-01T00:00:00.000000000Z","seq":%d,%s}`, len(r.lines), fields))
	return r
}

func (r *recordBuilder) registerNode(node, capacity string) *recordBuilder {
	return r.add(fmt.Sprintf(`"operation":"register_node","component_id":%q,"state":"resource_capacity","after":%s`, node, capacity))
}

func (r *recordBuilder) labelNode(node, model string) *recordBuilder {
	return r.add(fmt.Sprintf(`"operation":"register_node","component_id":%q,"state":"node_attribute","after":{"alibabacloud.com/gpu-card-model":%q}`, node, model))
}

func (r *recordBuilder) createTask(instance, task, request, detail string) *recordBuilder {
	immutable := fmt.Sprintf(`"resource_request":%s`, request)
	if detail != "" {
		immutable += fmt.Sprintf(`,"request_detail":%s`, detail)
	}
	return r.add(fmt.Sprintf(`"operation":"create_task","component_id":%q,"task_id":%q,"state":"instance_status","after":"pending","task_immutable":{%s}`, instance, task, immutable))
}

func (r *recordBuilder) bind(instance, task, node, allocated string) *recordBuilder {
	r.add(fmt.Sprintf(`"operation":"assign_node","component_id":%q,"task_id":%q,"state":"assigned_node","after":%q`, instance, task, node))
	return r.add(fmt.Sprintf(`"operation":"assign_node","component_id":%q,"task_id":%q,"state":"allocated_resource","state_key":%q,"after":%s`, node, task, instance, allocated))
}

func (r *recordBuilder) release(instance, task, node, allocated string) *recordBuilder {
	r.add(fmt.Sprintf(`"operation":"complete","component_id":%q,"task_id":%q,"state":"instance_status","before":"running","after":"completed"`, instance, task))
	return r.add(fmt.Sprintf(`"operation":"release","component_id":%q,"task_id":%q,"state":"allocated_resource","state_key":%q,"before":%s,"after":null`, node, task, instance, allocated))
}

func (r *recordBuilder) deregisterNode(node string) *recordBuilder {
	return r.add(fmt.Sprintf(`"operation":"deregister_node","component_id":%q,"state":"node_information","before":true,"after":null`, node))
}

func (r *recordBuilder) text() string { return strings.Join(r.lines, "\n") + "\n" }

type result struct {
	placements int
	median     string
	mean       string
}

func runNamerank(t *testing.T, record string) (code int, stderr string, got *result) {
	t.Helper()
	dir := t.TempDir()
	recordPath := filepath.Join(dir, "record.jsonl")
	if err := os.WriteFile(recordPath, []byte(record), 0o644); err != nil {
		t.Fatal(err)
	}
	outputPath := filepath.Join(dir, "out", "rank.csv")

	var errBuf bytes.Buffer
	code = run([]string{"--record=" + recordPath, "--output=" + outputPath}, &errBuf)
	file, err := os.Open(outputPath)
	if err != nil {
		return code, errBuf.String(), nil
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || strings.Join(rows[0], ",") != "placements,median_rank,mean_rank" {
		t.Fatalf("rows = %q, want the header and one row", rows)
	}
	placements, err := strconv.Atoi(rows[1][0])
	if err != nil {
		t.Fatalf("placements %q is not a number: %v", rows[1][0], err)
	}
	return code, errBuf.String(), &result{placements, rows[1][1], rows[1][2]}
}

func mustRun(t *testing.T, record *recordBuilder) *result {
	t.Helper()
	code, stderr, got := runNamerank(t, record.text())
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if got == nil {
		t.Fatalf("the output was not written")
	}
	return got
}

func wantResult(t *testing.T, got *result, placements int, median, mean float64) {
	t.Helper()
	if got.placements != placements {
		t.Errorf("placements = %d, want %d", got.placements, placements)
	}
	wantNumber(t, "median", got.median, median)
	wantNumber(t, "mean", got.mean, mean)
}

func wantNumber(t *testing.T, name, got string, want float64) {
	t.Helper()
	value, err := strconv.ParseFloat(got, 64)
	if err != nil {
		t.Errorf("%s = %q is not a number", name, got)
		return
	}
	if math.Abs(value-want) > 1e-9 {
		t.Errorf("%s = %v, want %v", name, value, want)
	}
}

const (
	roomy   = `{"cpu":"4","memory":"4Mi"}`
	onePod  = `{"cpu":"1","memory":"1Mi"}`
	usedOne = `{"cpu":"1","memory":"1Mi"}`
)

func fourRoomyNodes() *recordBuilder {
	return newRecord().
		registerNode("n0", roomy).registerNode("n1", roomy).
		registerNode("n2", roomy).registerNode("n3", roomy)
}

func TestRun_RanksTheChosenNodeByNameAmongTheNodesThePodFits(t *testing.T) {
	record := fourRoomyNodes().
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n3", usedOne).
		createTask("i2", "t2", onePod, "").bind("i2", "t2", "n0", usedOne).
		createTask("i3", "t3", onePod, "").bind("i3", "t3", "n1", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 3, 0.25, (0.75+0+0.25)/3)
}

func TestRun_ReadsTheTransitionsInTheOrderOfTheirSequenceNumbers(t *testing.T) {
	record := newRecord().
		registerNode("n0", roomy).registerNode("n1", roomy).
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n1", usedOne)
	shuffled := []string{record.lines[0]}
	for i := len(record.lines) - 1; i >= 1; i-- {
		shuffled = append(shuffled, record.lines[i])
	}

	code, stderr, got := runNamerank(t, strings.Join(shuffled, "\n")+"\n")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if got == nil {
		t.Fatalf("the output was not written")
	}
	wantResult(t, got, 1, 0.5, 0.5)
}

func TestRun_OrdersNodesByNameAsText(t *testing.T) {
	record := newRecord().
		registerNode("n1", roomy).registerNode("n2", roomy).registerNode("n10", roomy).
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n10", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 1, 1.0/3, 1.0/3)
}

func TestRun_ARecordWithoutPlacementsWritesZeroPlacementsAndNoRanks(t *testing.T) {
	got := mustRun(t, fourRoomyNodes())

	if got.placements != 0 || got.median != "" || got.mean != "" {
		t.Errorf("got %+v, want 0 placements and empty median and mean", got)
	}
}

func TestRun_FailsWhenTheRecordDoesNotExist(t *testing.T) {
	var stderr bytes.Buffer
	code := run([]string{"--record=/no/such/record.jsonl", "--output=" + filepath.Join(t.TempDir(), "o.csv")}, &stderr)

	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "/no/such/record.jsonl") {
		t.Errorf("stderr = %q, want a message naming the record", stderr.String())
	}
}

func TestRun_FailsOnALineThatIsNotJSON(t *testing.T) {
	record := newRecord().registerNode("n0", roomy)
	record.lines = append(record.lines, "{not json")

	code, stderr, _ := runNamerank(t, record.text())

	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "line 3 is not valid JSON") {
		t.Errorf("stderr = %q, want a message naming line 3", stderr)
	}
}

func TestRun_FailsOnAnEmptyRecord(t *testing.T) {
	code, stderr, _ := runNamerank(t, "")

	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "record is empty") {
		t.Errorf("stderr = %q, want a message that the record is empty", stderr)
	}
}

func TestRun_FailsWhenTheOutputCannotBeWritten(t *testing.T) {
	dir := t.TempDir()
	recordPath := filepath.Join(dir, "record.jsonl")
	if err := os.WriteFile(recordPath, []byte(fourRoomyNodes().text()), 0o644); err != nil {
		t.Fatal(err)
	}
	notADirectory := filepath.Join(dir, "file")
	if err := os.WriteFile(notADirectory, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	outputPath := filepath.Join(notADirectory, "rank.csv")

	var stderr bytes.Buffer
	code := run([]string{"--record=" + recordPath, "--output=" + outputPath}, &stderr)

	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), outputPath) {
		t.Errorf("stderr = %q, want a message naming the output", stderr.String())
	}
}

func TestRun_FailsOnAnUnknownFlag(t *testing.T) {
	dir := t.TempDir()
	recordPath := filepath.Join(dir, "record.jsonl")
	if err := os.WriteFile(recordPath, []byte(fourRoomyNodes().text()), 0o644); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	code := run([]string{"--record=" + recordPath, "--output=" + filepath.Join(dir, "rank.csv"), "--no-such-flag"}, &stderr)

	if code != 2 {
		t.Errorf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "no-such-flag") {
		t.Errorf("stderr = %q, want a message naming the unknown flag", stderr.String())
	}
}

func TestRun_ANodeWithoutEnoughCPUIsNotACandidate(t *testing.T) {
	record := newRecord().
		registerNode("n0", `{"cpu":"1","memory":"4Mi"}`).
		registerNode("n1", roomy).
		registerNode("n2", roomy).
		createTask("i1", "t1", `{"cpu":"2","memory":"1Mi"}`, "").
		bind("i1", "t1", "n2", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 1, 0.5, 0.5)
}

func TestRun_ASingleFittingNodeRanksZero(t *testing.T) {
	record := newRecord().
		registerNode("n0", `{"cpu":"1","memory":"4Mi"}`).
		registerNode("n1", roomy).
		createTask("i1", "t1", `{"cpu":"2","memory":"1Mi"}`, "").
		bind("i1", "t1", "n1", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 1, 0, 0)
}

func TestRun_ANodeWithoutEnoughMemoryIsNotACandidate(t *testing.T) {
	record := newRecord().
		registerNode("n0", `{"cpu":"4","memory":"1Mi"}`).
		registerNode("n1", roomy).
		registerNode("n2", roomy).
		createTask("i1", "t1", `{"cpu":"1","memory":"2Mi"}`, "").
		bind("i1", "t1", "n2", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 1, 0.5, 0.5)
}

func TestRun_ANodeFilledByEarlierPlacementsIsNotACandidate(t *testing.T) {
	record := newRecord().
		registerNode("n0", `{"cpu":"1","memory":"4Mi"}`).
		registerNode("n1", roomy).
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n0", usedOne).
		createTask("i2", "t2", onePod, "").bind("i2", "t2", "n1", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 2, 0, 0)
}

func TestRun_ANodeWhoseResourcesWereReleasedIsACandidateAgain(t *testing.T) {
	record := newRecord().
		registerNode("n0", `{"cpu":"1","memory":"4Mi"}`).
		registerNode("n1", roomy).
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n0", usedOne).
		release("i1", "t1", "n0", usedOne).
		createTask("i2", "t2", onePod, "").bind("i2", "t2", "n1", usedOne).
		createTask("i3", "t3", onePod, "").bind("i3", "t3", "n0", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 3, 0, 1.0/6)
}

func TestRun_ADeregisteredNodeIsNotACandidate(t *testing.T) {
	record := newRecord().
		registerNode("n0", roomy).
		registerNode("n1", roomy).
		registerNode("n2", roomy).
		deregisterNode("n0").
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n2", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 1, 0.5, 0.5)
}

func TestRun_AReleaseOnADeregisteredNodeDoesNotBringTheNodeBack(t *testing.T) {
	record := newRecord().
		registerNode("n0", roomy).
		registerNode("n1", roomy).
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n0", usedOne).
		deregisterNode("n0").
		release("i1", "t1", "n0", usedOne).
		createTask("i2", "t2", `{"cpu":"0","memory":"0"}`, "").bind("i2", "t2", "n1", `{"cpu":"0","memory":"0"}`)

	got := mustRun(t, record)

	wantResult(t, got, 2, 0, 0)
}

const (
	withGPU  = `{"cpu":"4","memory":"4Mi","gpu#0":"1000"}`
	twoGPUs  = `{"cpu":"4","memory":"4Mi","gpu#0":"1000","gpu#1":"1000"}`
	halfGPU  = `{"gpu":{"shares":["500"]}}`
	fullGPU  = `{"gpu":{"shares":["1000"]}}`
	usedHalf = `{"cpu":"1","memory":"1Mi","gpu#0":"500"}`
	usedFull = `{"cpu":"1","memory":"1Mi","gpu#0":"1000"}`
)

func TestRun_AGPUPodFitsOnlyNodesWithEnoughFreeGPUShare(t *testing.T) {
	record := newRecord().
		registerNode("n0", roomy).
		registerNode("n1", withGPU).
		registerNode("n2", withGPU).
		createTask("i1", "t1", onePod, halfGPU).bind("i1", "t1", "n2", usedHalf).
		createTask("i2", "t2", onePod, fullGPU).bind("i2", "t2", "n1", usedFull).
		createTask("i3", "t3", onePod, "").bind("i3", "t3", "n0", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 3, 0, 0.5/3)
}

func TestRun_AMultiGPUPodNeedsWholeIdleGPUsEvenWhenEachShareIsSmall(t *testing.T) {
	record := newRecord().
		registerNode("n0", `{"cpu":"4","memory":"4Mi","gpu#0":"500","gpu#1":"500"}`).
		registerNode("n1", twoGPUs).
		createTask("i1", "t1", onePod, `{"gpu":{"shares":["500","500"]}}`).
		bind("i1", "t1", "n1", `{"cpu":"1","memory":"1Mi","gpu#0":"500","gpu#1":"500"}`)

	got := mustRun(t, record)

	wantResult(t, got, 1, 0, 0)
}

func TestRun_APodConstrainedToGPUModelsFitsOnlyNodesOfThoseModels(t *testing.T) {
	either := `{"gpu":{"model":"T4|V100M32","shares":["500"]}}`
	v100 := `{"gpu":{"model":"V100M32","shares":["500"]}}`
	record := newRecord().
		registerNode("n0", twoGPUs).labelNode("n0", "T4").
		registerNode("n1", twoGPUs).labelNode("n1", "V100M32").
		registerNode("n2", twoGPUs).labelNode("n2", "A10").
		createTask("i1", "t1", onePod, either).bind("i1", "t1", "n1", usedHalf).
		createTask("i2", "t2", onePod, either).bind("i2", "t2", "n0", usedHalf).
		createTask("i3", "t3", onePod, v100).bind("i3", "t3", "n1", usedHalf)

	got := mustRun(t, record)

	wantResult(t, got, 3, 0, 0.5/3)
}

func TestRun_FailsWhenTheChosenNodeDoesNotFitThePodByTheRecord(t *testing.T) {
	record := fourRoomyNodes().
		createTask("i1", "t1", `{"cpu":"5","memory":"1Mi"}`, "").
		bind("i1", "t1", "n2", `{"cpu":"0","memory":"0"}`)

	code, stderr, _ := runNamerank(t, record.text())

	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "n2") || !strings.Contains(stderr, "does not fit") {
		t.Errorf("stderr = %q, want a message that the chosen node n2 does not fit", stderr)
	}
}

func TestRun_FailsWhenAPlacementIsOfATaskTheRecordNeverCreated(t *testing.T) {
	record := fourRoomyNodes().bind("i1", "t1", "n2", usedOne)

	code, stderr, _ := runNamerank(t, record.text())

	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "t1") || !strings.Contains(stderr, "never created") {
		t.Errorf("stderr = %q, want a message that task t1 was never created", stderr)
	}
}

func TestRun_TheMedianOfAnEvenNumberOfPlacementsIsTheMeanOfTheMiddleTwo(t *testing.T) {
	record := newRecord().
		registerNode("n0", roomy).registerNode("n1", roomy).
		createTask("i1", "t1", onePod, "").bind("i1", "t1", "n0", usedOne).
		createTask("i2", "t2", onePod, "").bind("i2", "t2", "n1", usedOne)

	got := mustRun(t, record)

	wantResult(t, got, 2, 0.25, 0.25)
}

func TestRun_FailsWhenTheRecordOrTheOutputIsNotGiven(t *testing.T) {
	for name, args := range map[string][]string{
		"no record": {"--output=" + filepath.Join(t.TempDir(), "o.csv")},
		"no output": {"--record=" + filepath.Join(t.TempDir(), "r.jsonl")},
		"neither":   {},
	} {
		var stderr bytes.Buffer
		if code := run(args, &stderr); code != 2 {
			t.Errorf("%s: exit code = %d, want 2", name, code)
		}
		if !strings.Contains(stderr.String(), "--record and --output are required") {
			t.Errorf("%s: stderr = %q, want the message about the required flags", name, stderr.String())
		}
	}
}
