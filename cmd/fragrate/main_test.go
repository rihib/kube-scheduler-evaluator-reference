package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// R8 の seam は一番外のモジュール（本番と同じ形のコマンドの引数）なので、
// 記録の再生のケース（複数時点、release、GPU の無いノード、複数Podの要求の
// 対応付け）もこの run() 経由だけで確かめる（rihib:interface-judge の判定:
// buildFragmentationSeries を直接呼ぶユニットテストは、R8 のインターフェース
// を迂回するので妥当でない）。依存はファイルだけで、t.TempDir() で足りる。

const fragrateNodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,1000,1048576,1,V100M16\n"

// cpu_milli=0, gpu_milli=500, num_gpu=1: 1つめのPodが半分のGPUを要求する。
// 2つめはCPUだけのPodで、ρの計算に投入期間の幅を持たせるためだけに置く
// (gpuRequestsFromEventsの順でrequests[0]が1つめのPodのRequestになる)。
const fragrateOnePodCSV = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n" +
	"openb-pod-0000,0,1,1,500,,LS,Running,0,10,0\n" +
	"openb-pod-0001,1000,1,0,0,,LS,Running,10,20,10\n"

// recordHeaderLine builds a record's header line, naming the input version the
// record claims to have come from (round1 review, correctness Must: fragrate
// checks the record's header against --seed/--rho/--pods, so every test record
// needs a header; runFragrate passes --seed=1 and --pods=.../pods.csv, so
// "1"/"pods" is the matching pair).
func recordHeaderLine(inputSeed, rho, inputID string) string {
	return `{"input":{"id":"` + inputID + `","seed":"` + inputSeed + `","params":{"rho":"` + rho + `","shrink":"1"}}}`
}

// matchingRecordBody is a record body that passes every other check fragrate
// makes (it registers fragrateNodesCSV's own GPU node and creates one task),
// so a test that changes only the header line sees the header check fail and
// nothing else.
const matchingRecordBody = "\n" +
	`{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}` + "\n" +
	`{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}` + "\n"

// 1つのGPU共有Pod（半分の要求）が、1本のGPUを持つノードに投入され、10秒後に
// bindされる。gpu#0の値は、評価器が実際に書く形(strconv.Itoaの素の整数、
// milliそのもの)にそろえている。1000=1枚分、500=半分（round1レビュー、
// correctnessのMust: Kubernetesの数量記法("500m"等)で書くと、本番の記録とは
// 違う書き方になり、q.MilliValue()での1000倍の取り違えがテストで検知できない）。
// ノードの名前と容量は、fragrateNodesCSV から --shrink=1.0 で組み立てた入力の
// 版そのものにそろえている（round2レビュー、correctness Must: fragrate は
// 記録が登録する GPU ノードを --nodes と照合するので、テストの記録も本番と
// 同じく入力の版のノードを登録する）。cpu の "1" は 1000 milli。
const recordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":3,"operation":"assign_node","component_id":"instance-1","task_id":"task-1","state":"assigned_node","after":"openb-node-0000"}
{"time":"2024-01-01T00:00:10.000000000Z","seq":4,"operation":"assign_node","component_id":"openb-node-0000","task_id":"task-1","state":"allocated_resource","state_key":"instance-1","after":{"cpu":"0","gpu#0":"500"}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":5,"operation":"start","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"running"}
`

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

func runFragrate(t *testing.T, nodesCSV, podsCSV, record, rho string) (code int, outputPath string, stderr string) {
	t.Helper()
	nodesPath := writeTempFile(t, "nodes.csv", nodesCSV)
	podsPath := writeTempFile(t, "pods.csv", podsCSV)
	recordPath := writeTempFile(t, "record.jsonl", record)
	outputPath = filepath.Join(t.TempDir(), "out", "fragmentation.csv")

	var errBuf bytes.Buffer
	code = run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--seed=1",
		"--rho=" + rho,
		"--shrink=1.0",
		"--record=" + recordPath,
		"--output=" + outputPath,
	}, &errBuf)
	return code, outputPath, errBuf.String()
}

// 本番と同じ形の引数（入力の版を作るCSVと、記録のパス）で動かすと、断片化率の
// 時系列がCSVとして--outputに書き出される。
func TestRun_WritesFragmentationSeriesCSV(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, recordText, "0.5")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 3 { // header + 2 time points
		t.Fatalf("output has %d line(s), want 3:\n%s", len(lines), content)
	}
	if lines[0] != "time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli" {
		t.Errorf("header = %q", lines[0])
	}
	// 2つめのCPUだけのPodが分布にもう1クラス加わる(重みはどちらも0.5):
	// GPU共有のクラスは空きで満たせる(0を加える)が、CPUだけのクラスはGPUに
	// 一切アクセスできないため、ノードの空きGPU全体が無駄になる
	// (fragTypeOf: GPUCount==0はfragWasted)。
	// t=0: 空き1000 x 重み0.5 = 500。t=10: 500分bindされた後、空き500 x 0.5 = 250。
	if !strings.HasSuffix(lines[1], ",500,1000,500") {
		t.Errorf("row 1 = %q, want it to end with ,500,1000,500", lines[1])
	}
	if !strings.HasSuffix(lines[2], ",250,500,0") {
		t.Errorf("row 2 = %q, want it to end with ,250,500,0", lines[2])
	}
}

// --record のパスが存在しないと、終了コードが0でなく、stderr にその旨が出る。
func TestRun_FailsWhenRecordPathDoesNotExist(t *testing.T) {
	nodesPath := writeTempFile(t, "nodes.csv", fragrateNodesCSV)
	podsPath := writeTempFile(t, "pods.csv", fragrateOnePodCSV)

	var stderr bytes.Buffer
	code := run([]string{
		"--nodes=" + nodesPath,
		"--pods=" + podsPath,
		"--record=/no/such/record.jsonl",
		"--output=" + filepath.Join(t.TempDir(), "out.csv"),
	}, &stderr)

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stderr.String() == "" {
		t.Errorf("stderr is empty, want an error message")
	}
}

// 記録の run が使ったのとは違う --seed/--rho/--pods を渡すと、別物の入力の版の
// 系列を黙って書き出さずに、食い違ったものを名指しして失敗する
// (round2レビュー、test Must: 入力の版の照合の3つの分岐が、どのテストからも
// 通っていなかった。runFragrate のヘルパーが常に記録と一致するヘッダを
// 渡していたため)。

func TestRun_FailsWhenRecordsInputSeedDoesNotMatchTheSeedFlag(t *testing.T) {
	record := recordHeaderLine("2", "0.5", "pods") + matchingRecordBody

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, record, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "input.seed") {
		t.Errorf("stderr = %q, want it to name the input.seed mismatch", stderr)
	}
}

func TestRun_FailsWhenRecordsRhoDoesNotMatchTheRhoFlag(t *testing.T) {
	record := recordHeaderLine("1", "0.9", "pods") + matchingRecordBody

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, record, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "input.params.rho") {
		t.Errorf("stderr = %q, want it to name the rho mismatch", stderr)
	}
}

func TestRun_FailsWhenRecordsInputIDDoesNotMatchThePodsFlag(t *testing.T) {
	// runFragrate は --pods を pods.csv に書くので、入力の識別子は "pods"。
	record := recordHeaderLine("1", "0.5", "another-trace") + matchingRecordBody

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, record, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "input.id") {
		t.Errorf("stderr = %q, want it to name the input.id mismatch", stderr)
	}
}

func TestRun_FailsWhenRecordsShrinkDoesNotMatchTheShrinkFlag(t *testing.T) {
	// runFragrate は --shrink=1.0 を渡すので、記録の縮める割合は "1"。
	record := strings.Replace(recordHeaderLine("1", "0.5", "pods"), `"shrink":"1"`, `"shrink":"0.5"`, 1) + matchingRecordBody

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, record, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "input.params.shrink") {
		t.Errorf("stderr = %q, want it to name the input.params.shrink mismatch", stderr)
	}
}

// 記録の資源の量が読めない（GPUの枚数ごとの値が整数でない、Kubernetesの数量
// として読めない）とき、空の資源として黙って続けずに失敗する
// (round2レビュー、test Must: parseResourceMap の2つのエラーの分岐が、どの
// テストからも通っていなかった)。

func TestRun_FailsWhenAGPUCapacityIsNotAnInteger(t *testing.T) {
	record := recordHeaderLine("1", "0.5", "pods") + "\n" +
		`{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"abc"}}` + "\n"

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, record, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "invalid GPU milli value") {
		t.Errorf("stderr = %q, want it to name the unreadable GPU milli value", stderr)
	}
}

func TestRun_FailsWhenANonGPUCapacityIsNotAKubernetesQuantity(t *testing.T) {
	record := recordHeaderLine("1", "0.5", "pods") + "\n" +
		`{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"not-a-quantity","gpu#0":"1000"}}` + "\n"

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, record, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "invalid quantity") {
		t.Errorf("stderr = %q, want it to name the unreadable quantity", stderr)
	}
}

// --pods のファイル名（入力の識別子）は同じまま中身を書き換えた Pod の CSV を
// 渡すと、失敗として終わる（round3レビュー、correctness Must: 記録のヘッダに
// Pod の中身を表すものは無いので、ファイル名だけの照合では、requests の並びも
// 中身も違う入力の版から作った別物の系列が exit 0 で出ていた。実験では CSV を
// 前処理して条件を振るので、同じパスに加工した CSV を書く操作は現実に起こる)。
// 記録が持つ task_immutable.resource_request.cpu と、対応付けた requests[i] の
// MilliCPU を突き合わせる。
const differentPodCPURecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"500m","memory":"1Mi"}}}
`

func TestRun_FailsWhenPodsCSVGivesTheFirstTaskADifferentCPUThanTheRecord(t *testing.T) {
	// fragrateOnePodCSV の1つめの Pod は cpu_milli=0 なので requests[0] の
	// MilliCPU は 0。記録は同じ task-1 に cpu=500m を持っている。
	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, differentPodCPURecordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "task-1") {
		t.Errorf("stderr = %q, want it to name the task whose CPU request differs", stderr)
	}
}

// --pods の照合ができない記録（task_immutable が無い、resource_request に cpu が
// 無い、cpu が Kubernetes の数量として読めない）は、照合を飛ばさずに失敗として
// 終わる（round4レビュー、test Must: 「照合できない」向きの分岐がどのテストからも
// 通っていなかった。この分岐を「task_immutable が無ければ照合を飛ばす」に書き換え
// られると、--pods の中身の食い違いがすべての記録について黙って通り抜ける)。

// create_task が task_immutable を持たない記録。
const noTaskImmutableRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending"}
`

func TestRun_FailsWhenACreateTaskCarriesNoTaskImmutable(t *testing.T) {
	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, noTaskImmutableRecordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "task-1") || !strings.Contains(stderr, "task_immutable") {
		t.Errorf("stderr = %q, want it to name the task and say --pods cannot be confirmed", stderr)
	}
}

// task_immutable はあるが、resource_request に cpu が無い記録。
const noCPUInResourceRequestRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"memory":"1Mi"}}}
`

func TestRun_FailsWhenATasksResourceRequestHasNoCPU(t *testing.T) {
	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, noCPUInResourceRequestRecordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "no cpu") {
		t.Errorf("stderr = %q, want it to say the task's resource_request has no cpu", stderr)
	}
}

// cpu が Kubernetes の数量として読めない記録。
const unreadableTaskCPURecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"not-a-quantity","memory":"1Mi"}}}
`

func TestRun_FailsWhenATasksCPURequestIsNotAKubernetesQuantity(t *testing.T) {
	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, unreadableTaskCPURecordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "invalid cpu quantity") {
		t.Errorf("stderr = %q, want it to name the unreadable cpu quantity", stderr)
	}
}

// 記録の run が使ったのとは違う --nodes を渡すと、失敗として終わる
// (round2レビュー、correctness Must: --seed/--rho/--pods だけが照合されて
// おり、--nodes の食い違いが残っていた。ノードの一覧が違うと
// shrinkNodesByShape が乱数を違う回数引くので orderPods の順も変わり、
// create_task と requests の対応付けがずれた別物の系列が exit 0 で出る)。
const fragrateOtherNodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-9999,1000,1048576,1,V100M16\n"

func TestRun_FailsWhenNodesCSVNamesDifferentNodesThanTheRecord(t *testing.T) {
	code, _, stderr := runFragrate(t, fragrateOtherNodesCSV, fragrateOnePodCSV, recordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "openb-node-9999") {
		t.Errorf("stderr = %q, want it to name the node --nodes asked for", stderr)
	}
}

// --nodes が記録と同じノードを名乗っていても、容量（GPUの枚数）が食い違えば
// 失敗として終わる。縮め方や形の違う一覧を渡したときに、同名で別の形の
// クラスタの系列が黙って出るのを防ぐ。
// GPUが2枚になるとクラスタの容量が増えてρの上限が0.25まで下がるので、記録の
// ヘッダと--rhoはどちらも0.2にそろえ、ρの食い違いではなく容量の食い違いで
// 落ちることをはっきりさせる。
const fragrateTwoGPUShapeCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,1000,1048576,2,V100M16\n"

const oneGPUNodeRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.2","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
`

// 記録が --nodes より多くの GPU ノードを登録していても失敗として終わる
// (round3レビュー、test Must: 照合は両方向で見る設計なのに、記録の側が
// 上位集合になる向きがどのテストからも通っていなかった。cmd/run と
// cmd/fragrate に食い違う --nodes/--shrink を渡すと、記録のほうが多くの
// GPU ノードを登録している状態が現実に起こる)。
const extraGPUNodeRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"register_node","component_id":"openb-node-0001","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":3,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
`

func TestRun_FailsWhenTheRecordRegistersAGPUNodeNodesCSVDoesNotName(t *testing.T) {
	// fragrateNodesCSV は openb-node-0000 の1台だけ。記録は openb-node-0001 も
	// 登録している。
	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, extraGPUNodeRecordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "openb-node-0001") {
		t.Errorf("stderr = %q, want it to name the extra node the record registers", stderr)
	}
}

func TestRun_FailsWhenNodesCSVGivesANodeADifferentGPUCountThanTheRecord(t *testing.T) {
	code, _, stderr := runFragrate(t, fragrateTwoGPUShapeCSV, fragrateOnePodCSV, oneGPUNodeRecordText, "0.2")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr, "openb-node-0000") {
		t.Errorf("stderr = %q, want it to name the node whose capacity differs", stderr)
	}
}

// Podが完了してreleaseされると、GPUの空きが元に戻る（割り当てを戻し忘れる
// バグがあれば、t=15でも空きが500のままになる）。
const releaseRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:05.000000000Z","seq":3,"operation":"assign_node","component_id":"instance-1","task_id":"task-1","state":"assigned_node","after":"openb-node-0000"}
{"time":"2024-01-01T00:00:05.000000000Z","seq":4,"operation":"assign_node","component_id":"openb-node-0000","task_id":"task-1","state":"allocated_resource","state_key":"instance-1","after":{"gpu#0":"500"}}
{"time":"2024-01-01T00:00:05.000000000Z","seq":5,"operation":"start","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"running"}
{"time":"2024-01-01T00:00:15.000000000Z","seq":6,"operation":"complete","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"running","after":"completed"}
{"time":"2024-01-01T00:00:15.000000000Z","seq":7,"operation":"release","component_id":"openb-node-0000","task_id":"task-1","state":"allocated_resource","state_key":"instance-1","before":{"gpu#0":"500"},"after":null}
`

func TestRun_TracksReleaseFreeingGPU(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, releaseRecordText, "0.5")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 4 { // header + t=0,5,15
		t.Fatalf("output has %d line(s), want 4:\n%s", len(lines), content)
	}
	// t=0: 空き1000(0.5*1000=500の断片化)、待機中のGPU要求500。
	if !strings.HasSuffix(lines[1], ",500,1000,500") {
		t.Errorf("row 1 (t=0) = %q, want it to end with ,500,1000,500", lines[1])
	}
	// t=5: bindされ空きが500に減る(0.5*500=250の断片化)、待機中のGPU要求は無し。
	if !strings.HasSuffix(lines[2], ",250,500,0") {
		t.Errorf("row 2 (t=5) = %q, want it to end with ,250,500,0", lines[2])
	}
	// t=15: releaseで空きが1000に戻る(t=0と同じ値に戻る)。割り当てを戻し
	// 忘れていれば、ここも250,500,0のままになる。
	if !strings.HasSuffix(lines[3], ",500,1000,0") {
		t.Errorf("row 3 (t=15, after release) = %q, want it to end with ,500,1000,0", lines[3])
	}
}

// GPUの無いノード(resource_capacityにgpu-*キーが無い)は、断片化・空きGPUの
// 計算から除かれる。no-gpu-nodeのcpu容量(5コア=5000m)がgpu_free_milliに
// 混ざっていないことまで確かめる。--nodes との照合はGPUノードだけを見るので
// (validateNodes)、入力の版に無いGPUの無いノードが記録にあっても失敗しない。
const noGPUNodeRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"register_node","component_id":"no-gpu-node","state":"resource_capacity","after":{"cpu":"5"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":3,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":4,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"1","memory":"1Mi"}}}
`

func TestRun_SkipsNodeWithoutAnyGPUResource(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, noGPUNodeRecordText, "0.5")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 3 { // header + t=0,10
		t.Fatalf("output has %d line(s), want 3:\n%s", len(lines), content)
	}
	// no-gpu-nodeのcpu=5(5000m)はgpu_free_milliに混ざらないので、
	// openb-node-0000だけのgpu#0(1000)が両方の時点で続く。frag=500は
	// fragrateOnePodCSVの分布(半分のGPU共有クラスとCPUだけのクラス、
	// 重み0.5ずつ)と同じ計算。
	if !strings.HasSuffix(lines[1], ",500,1000,500") {
		t.Errorf("row 1 (t=0) = %q, want it to end with ,500,1000,500 (the non-GPU node's cpu must not leak into gpu_free_milli)", lines[1])
	}
	if !strings.HasSuffix(lines[2], ",500,1000,500") {
		t.Errorf("row 2 (t=10) = %q, want it to end with ,500,1000,500", lines[2])
	}
}

// 複数のGPU共有Podがあるとき、i番目のcreate_taskにi番目のfgd.Requestが
// 対応付けられる(入れ替わっていない)ことを確かめる。task-1(300milli)が
// 先にbindされた後、待機中のGPU要求がtask-2のもの(700milli)だけになる
// ことで、対応付けが入れ替わっていないことを見る(入れ替わっていれば、
// t=0の待機中GPU要求が700、t=10が300になるはず)。
const multiPodOrderingPodsCSV = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n" +
	"openb-pod-0000,0,1,1,300,,LS,Running,0,10,0\n" +
	"openb-pod-0001,0,1,1,700,,LS,Running,10,20,10\n"

const multiPodOrderingRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.3","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":3,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":4,"operation":"assign_node","component_id":"instance-1","task_id":"task-1","state":"assigned_node","after":"openb-node-0000"}
{"time":"2024-01-01T00:00:10.000000000Z","seq":5,"operation":"assign_node","component_id":"openb-node-0000","task_id":"task-1","state":"allocated_resource","state_key":"instance-1","after":{"gpu#0":"300"}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":6,"operation":"start","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"running"}
`

func TestRun_MatchesEachCreateTaskToItsOwnRequestInOrder(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, multiPodOrderingPodsCSV, multiPodOrderingRecordText, "0.3")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 3 { // header + t=0,10
		t.Fatalf("output has %d line(s), want 3:\n%s", len(lines), content)
	}
	// t=0: task-1(1番目のcreate_task)だけが待機中。1番目のRequestは300milli。
	if !strings.HasSuffix(lines[1], ",1000,300") {
		t.Errorf("row 1 (t=0) = %q, want pending_gpu_request_milli=300 (task-1's own request)", lines[1])
	}
	// t=10: task-1がbindされ、task-2(2番目のcreate_task)だけが待機中になる。
	// 2番目のRequestは700milli。対応付けが入れ替わっていれば、ここが300に
	// なってしまう。
	if !strings.HasSuffix(lines[2], ",700") {
		t.Errorf("row 2 (t=10) = %q, want pending_gpu_request_milli=700 (task-2's own request, not task-1's)", lines[2])
	}
}

// --record の中身が壊れている(JSONとして妥当でない行がある)と、終了コードが
// 0でなく、stderrにその旨が出る。testing.md R8の「記録が壊れているときに
// 失敗すること」を、ファイルが存在しない場合(TestRun_FailsWhenRecordPathDoes
// NotExist)とは別に確かめる。
func TestRun_FailsWhenRecordHasAMalformedLine(t *testing.T) {
	malformed := recordHeaderLine("1", "0.5", "pods") + "\nnot json at all\n"

	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, malformed, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	if stderr == "" {
		t.Errorf("stderr is empty, want an error message")
	}
}

// create_task の出現数が、入力の版から得たrequestsの件数より多いと、
// buildFragmentationSeries がエラーを返す(対応付けの前提が崩れた経路。
// handoffの「置いた仮定」が崩れたときの経路でもある)。
const tooManyCreateTasksRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":3,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"1","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:20.000000000Z","seq":4,"operation":"create_task","component_id":"instance-3","task_id":"task-3","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"1","memory":"1Mi"}}}
`

func TestRun_FailsWhenRecordHasMoreCreateTasksThanRequests(t *testing.T) {
	// fragrateOnePodCSV は2つのPod(2つのrequests)しか持たないが、記録には
	// 3つのcreate_taskがある。
	code, _, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, tooManyCreateTasksRecordText, "0.5")

	if code == 0 {
		t.Fatalf("exit code = 0, want nonzero")
	}
	// ノードや入力の版の照合で落ちたのではなく、対応付けの前提が崩れたことで
	// 落ちたことを確かめる。
	if !strings.Contains(stderr, "requests") {
		t.Errorf("stderr = %q, want it to say the record has more create_task transitions than requests", stderr)
	}
}

// 2台以上のGPUノードがあるとき、断片化の量と空きGPUはノードをまたいで合計
// される(上書きや二重計算になっていない)。
// GPUノードが2台ある入力の版。2台分の容量があるとρの上限が0.25まで下がるので、
// この記録と--rhoは0.2でそろえる。
const fragrateTwoNodesCSV = "sn,cpu_milli,memory_mib,gpu,model\n" +
	"openb-node-0000,1000,1048576,1,V100M16\n" +
	"openb-node-0001,1000,1048576,1,V100M16\n"

const twoGPUNodesRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.2","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"register_node","component_id":"openb-node-0001","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":3,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":4,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"1","memory":"1Mi"}}}
`

func TestRun_SumsFragmentationAndFreeGPUAcrossMultipleGPUNodes(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateTwoNodesCSV, fragrateOnePodCSV, twoGPUNodesRecordText, "0.2")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 2 { // header + t=0
		t.Fatalf("output has %d line(s), want 2:\n%s", len(lines), content)
	}
	// 各ノードは1000の空きGPUを持ち、どちらも断片化500(0.5*1000、CPUだけの
	// クラスの重み分)を出す。合計すれば2000/1000。上書きや二重計算なら
	// 1000/500のままになる。
	if !strings.HasSuffix(lines[1], ",1000,2000,500") {
		t.Errorf("row 1 (t=0) = %q, want it to end with ,1000,2000,500 (summed across both GPU nodes)", lines[1])
	}
}

// ノードが登録解除(deregister_node)されると、それ以降の時点ではそのノードの
// 容量がgpu_free_milliに残らない。
const deregisterNodeRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:05.000000000Z","seq":3,"operation":"deregister_node","component_id":"openb-node-0000","state":"node_information","before":true,"after":null}
{"time":"2024-01-01T00:00:05.000000000Z","seq":4,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"1","memory":"1Mi"}}}
`

func TestRun_RemovesDeregisteredNodesFromFreeGPU(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, deregisterNodeRecordText, "0.5")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 3 { // header + t=0,5
		t.Fatalf("output has %d line(s), want 3:\n%s", len(lines), content)
	}
	// t=0: node-1の空きGPUは1000。
	if !strings.HasSuffix(lines[1], ",1000,500") {
		t.Errorf("row 1 (t=0) = %q, want it to end with ,1000,500", lines[1])
	}
	// t=5: node-1が登録解除され、GPUノードが無くなるので空きGPUは0になる
	// (登録解除を反映していなければ1000のまま残る)。
	if !strings.HasSuffix(lines[2], ",0,0,500") {
		t.Errorf("row 2 (t=5, after deregister) = %q, want it to end with ,0,0,500", lines[2])
	}
}

// 割り当てのあるノードが登録解除されると、容量も割り当ても一緒に消える
// (round2レビュー、test Must: 登録解除を使うテストの記録には assign_node が
// 無く、「割り当てを持つノードの登録解除」が一度も通っていなかった)。
// 容量だけを消して割り当てを残すと、空きGPUが負(0-500)に振れる。
const deregisterUsedNodeRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:05.000000000Z","seq":3,"operation":"assign_node","component_id":"instance-1","task_id":"task-1","state":"assigned_node","after":"openb-node-0000"}
{"time":"2024-01-01T00:00:05.000000000Z","seq":4,"operation":"assign_node","component_id":"openb-node-0000","task_id":"task-1","state":"allocated_resource","state_key":"instance-1","after":{"gpu#0":"500"}}
{"time":"2024-01-01T00:00:05.000000000Z","seq":5,"operation":"start","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"running"}
{"time":"2024-01-01T00:00:10.000000000Z","seq":6,"operation":"deregister_node","component_id":"openb-node-0000","state":"node_information","before":true,"after":null}
`

func TestRun_RemovesAUsedNodesAllocationWhenItIsDeregistered(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, deregisterUsedNodeRecordText, "0.5")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 4 { // header + t=0,5,10
		t.Fatalf("output has %d line(s), want 4:\n%s", len(lines), content)
	}
	// t=5: 500がbindされ、空きは500(断片化は0.5*500=250)。
	if !strings.HasSuffix(lines[2], ",250,500,0") {
		t.Errorf("row 2 (t=5) = %q, want it to end with ,250,500,0", lines[2])
	}
	// t=10: 割り当てを持ったまま登録解除され、断片化も空きGPUも0になる。
	// 割り当てだけが残れば空きが-500になり、容量だけが残れば500のままになる。
	if !strings.HasSuffix(lines[3], ",0,0,0") {
		t.Errorf("row 3 (t=10, after deregister) = %q, want it to end with ,0,0,0", lines[3])
	}
}

// 配置される前にdeleteされたPod(startを経ない)は、それ以降
// pendingInstancesに残らず、待機中のGPU要求にも入らない。
const deleteBeforeStartRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.3","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":3,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:15.000000000Z","seq":4,"operation":"delete","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"deleted"}
`

func TestRun_RemovesDeletedPendingInstanceFromPendingGPURequest(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, multiPodOrderingPodsCSV, deleteBeforeStartRecordText, "0.3")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 4 { // header + t=0,10,15
		t.Fatalf("output has %d line(s), want 4:\n%s", len(lines), content)
	}
	// t=0: task-1(300milli)だけ待機中。
	if !strings.HasSuffix(lines[1], ",300") {
		t.Errorf("row 1 (t=0) = %q, want pending_gpu_request_milli=300", lines[1])
	}
	// t=10: task-1(300)とtask-2(700)の両方が待機中。
	if !strings.HasSuffix(lines[2], ",1000") {
		t.Errorf("row 2 (t=10) = %q, want pending_gpu_request_milli=1000", lines[2])
	}
	// t=15: task-1はstartを経ずにdeleteされ、待機中から外れる。task-2(700)だけ残る。
	if !strings.HasSuffix(lines[3], ",700") {
		t.Errorf("row 3 (t=15, after delete) = %q, want pending_gpu_request_milli=700 (task-1 removed without ever starting)", lines[3])
	}
}

// 完了したPodはReplicaSetに1つの複製を保つため常にrecreateされる
// (round1レビュー、correctnessのMust: この実験ではrecreateは例外ではなく
// 常に起きるので、recreateを待機中に数えないとpending_gpu_request_milliが
// 系統的に過小になる)。recreateされたinstanceも、新しいrequestを消費せず
// (同じtaskのまま)待機中のGPU要求に数えられることを確かめる。
const recreateRecordText = `{"input":{"id":"pods","seed":"1","params":{"rho":"0.5","shrink":"1"}}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"openb-node-0000","state":"resource_capacity","after":{"cpu":"1","gpu#0":"1000"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"0","memory":"1Mi"}}}
{"time":"2024-01-01T00:00:05.000000000Z","seq":3,"operation":"delete","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"deleted"}
{"time":"2024-01-01T00:00:05.000000000Z","seq":4,"operation":"recreate","component_id":"instance-1b","task_id":"task-1","state":"instance_status","after":"pending"}
{"time":"2024-01-01T00:00:10.000000000Z","seq":5,"operation":"create_task","component_id":"instance-2","task_id":"task-2","state":"instance_status","after":"pending","task_immutable":{"resource_request":{"cpu":"1","memory":"1Mi"}}}
`

func TestRun_CountsARecreatedInstanceAsPendingWithoutConsumingANewRequest(t *testing.T) {
	code, outputPath, stderr := runFragrate(t, fragrateNodesCSV, fragrateOnePodCSV, recreateRecordText, "0.5")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", outputPath, err)
	}
	lines := strings.Split(strings.TrimRight(string(content), "\n"), "\n")
	if len(lines) != 4 { // header + t=0,5,10
		t.Fatalf("output has %d line(s), want 4:\n%s", len(lines), content)
	}
	// t=5: instance-1がdeleteされ、同じtask-1のrecreate(instance-1b)が
	// すぐに待機中になる。requestsを使い切っていなければ(まだtask-2の分が
	// 残っている)、t=10のcreate_taskがrequestIdxオーバーフローにならない。
	if !strings.HasSuffix(lines[2], ",500") {
		t.Errorf("row 2 (t=5, after recreate) = %q, want pending_gpu_request_milli=500 (task-1's own request, not a new one)", lines[2])
	}
	// t=10: task-2(CPUだけ、GPU要求0)が追加されても、待機中のGPU要求は
	// task-1のrecreateされたinstanceの分(500)のままで変わらない。
	if !strings.HasSuffix(lines[3], ",500") {
		t.Errorf("row 3 (t=10) = %q, want pending_gpu_request_milli=500 (the recreated instance is still pending)", lines[3])
	}
}
