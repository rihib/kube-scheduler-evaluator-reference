package clusterdata

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
)

const nodesHeader = "sn,cpu_milli,memory_mib,gpu,model\n"
const podsHeader = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"

// ノードの CSV の行は、列の名前どおりの型付きの行になる（ヘッダーは読み飛ばす）。
func TestReadNodes_ReturnsTypedRows(t *testing.T) {
	nodes, err := ReadNodes(strings.NewReader(nodesHeader + "openb-node-0229,96000,786432,8,V100M32\n"))

	if err != nil {
		t.Fatalf("ReadNodes error = %v, want nil", err)
	}
	want := []NodeRecord{{Name: "openb-node-0229", CPUMilli: 96000, MemoryMiB: 786432, GPUCount: 8, Model: "V100M32"}}
	if !slices.Equal(nodes, want) {
		t.Errorf("ReadNodes = %+v, want %+v", nodes, want)
	}
}

// 数字でない列や、列の足りない行は、エラーで返す。
func TestReadNodes_ErrorsOnMalformedRows(t *testing.T) {
	for name, csv := range map[string]string{
		"not a number":    nodesHeader + "openb-node-0000,many,1,1,\n",
		"too few columns": nodesHeader + "openb-node-0000,1000\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadNodes(strings.NewReader(csv)); err == nil {
				t.Error("ReadNodes returned no error, want one")
			}
		})
	}
}

// Pod の CSV の行は、列の名前どおりの型付きの行になる。
func TestReadPods_ReturnsTypedRows(t *testing.T) {
	pods, err := ReadPods(strings.NewReader(podsHeader +
		"openb-pod-0035,16000,32768,1,1000,V100M16|V100M32,LS,Running,9967058,9968575,9967063\n"))

	if err != nil {
		t.Fatalf("ReadPods error = %v, want nil", err)
	}
	want := []PodRecord{{
		Name: "openb-pod-0035", CPUMilli: 16000, MemoryMiB: 32768, GPUCount: 1, GPUMilli: 1000,
		GPUSpec: "V100M16|V100M32", QoS: "LS", Phase: "Running",
		CreationTime: 9967058, DeletionTime: 9968575, ScheduledTime: 9967063,
	}}
	if !slices.Equal(pods, want) {
		t.Errorf("ReadPods = %+v, want %+v", pods, want)
	}
}

// Pending の Pod は scheduled_time が空でもよく、0 として読む。
func TestReadPods_PendingPodMayHaveEmptyScheduledTime(t *testing.T) {
	pods, err := ReadPods(strings.NewReader(podsHeader + "openb-pod-0000,1000,1024,0,0,,LS,Pending,5,100,\n"))

	if err != nil {
		t.Fatalf("ReadPods error = %v, want nil", err)
	}
	if len(pods) != 1 || pods[0].ScheduledTime != 0 {
		t.Errorf("ReadPods = %+v, want one pod with ScheduledTime 0", pods)
	}
}

// Pending 以外の Pod で scheduled_time が空なのは、想定外のデータなのでエラーにする。
func TestReadPods_ErrorsOnEmptyScheduledTimeOfANonPendingPod(t *testing.T) {
	_, err := ReadPods(strings.NewReader(podsHeader + "openb-pod-0000,1000,1024,0,0,,LS,Running,5,100,\n"))

	if err == nil {
		t.Error("ReadPods returned no error, want one")
	}
}

// 数値であるべき列（cpu_milli、gpu_milli）が数字でない Pod の行は、エラーで返す。
func TestReadPods_ErrorsOnNonNumericField(t *testing.T) {
	for name, row := range map[string]string{
		"cpu_milli": "openb-pod-0000,not-a-number,1024,0,0,,LS,Running,0,100,10\n",
		"gpu_milli": "openb-pod-0000,1000,1024,1,not-a-number,,LS,Running,0,100,10\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadPods(strings.NewReader(podsHeader + row)); err == nil {
				t.Error("ReadPods returned no error, want one")
			}
		})
	}
}

// 実行時間（deletion_time - scheduled_time）が負の行は、エラーで返す。
func TestReadPods_ErrorsOnNegativeExecutionDuration(t *testing.T) {
	_, err := ReadPods(strings.NewReader(podsHeader + "openb-pod-0000,1000,1024,0,0,,LS,Running,5,10,20\n"))

	if err == nil {
		t.Error("ReadPods returned no error, want one")
	}
}

func podsCreatedAt(times ...int64) []PodRecord {
	var pods []PodRecord
	for i, ct := range times {
		pods = append(pods, PodRecord{Name: string(rune('a' + i)), CreationTime: ct})
	}
	return pods
}

func names(pods []PodRecord) string {
	var b strings.Builder
	for _, p := range pods {
		b.WriteString(p.Name)
	}
	return b.String()
}

// 混ぜたあとの Pod は creation_time の昇順に並ぶ。
func TestMixPods_OrdersByCreationTime(t *testing.T) {
	mixed := MixPods(podsCreatedAt(30, 10, 20), rand.New(rand.NewSource(1)))

	if got := names(mixed); got != "bca" {
		t.Errorf("order = %q, want %q (creation times 10, 20, 30)", got, "bca")
	}
}

// 同じシードなら同じ順になる。
func TestMixPods_SameSeedGivesSameOrder(t *testing.T) {
	pods := podsCreatedAt(5, 5, 5, 5, 5, 5)

	first := names(MixPods(pods, rand.New(rand.NewSource(7))))
	second := names(MixPods(pods, rand.New(rand.NewSource(7))))

	if first != second {
		t.Errorf("orders differ for the same seed: %q vs %q", first, second)
	}
}

// creation_time が同じ Pod の順は、シードによって入れ替わる。
func TestMixPods_ShufflesPodsSharingACreationTime(t *testing.T) {
	pods := podsCreatedAt(5, 5, 5, 5, 5, 5)
	orders := map[string]bool{}
	for seed := int64(1); seed <= 20; seed++ {
		orders[names(MixPods(pods, rand.New(rand.NewSource(seed))))] = true
	}

	if len(orders) < 2 {
		t.Errorf("got %d distinct order(s) over 20 seeds, want the order to vary", len(orders))
	}
}

// 混ぜても、元のスライスは変わらない。
func TestMixPods_DoesNotChangeItsInput(t *testing.T) {
	pods := podsCreatedAt(30, 10, 20)

	MixPods(pods, rand.New(rand.NewSource(1)))

	if got := names(pods); got != "abc" {
		t.Errorf("input order = %q, want it unchanged (%q)", got, "abc")
	}
}
