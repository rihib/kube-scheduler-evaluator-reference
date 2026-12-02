package adapter

import (
	"slices"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

func TestKey_JoinsTheKindAndTheNumberWithAHash(t *testing.T) {
	if got, want := Key("gpu", 3), "gpu#3"; got != want {
		t.Errorf("Key(gpu, 3) = %q, want %q", got, want)
	}
}

func TestParseKey_ReadsBackTheKindAndTheNumberOfAKey(t *testing.T) {
	kind, index, ok := ParseKey("fpga#12")
	if !ok || kind != "fpga" || index != 12 {
		t.Errorf("ParseKey(fpga#12) = %q, %d, %v, want fpga, 12, true", kind, index, ok)
	}
}

func TestParseKey_RefusesWhatIsNotAKey(t *testing.T) {
	for _, name := range []string{"cpu", "gpu-0", "gpu#", "#0", "gpu#x", "gpu#-1", "gpu#01", "gpu#0#1"} {
		if kind, index, ok := ParseKey(name); ok {
			t.Errorf("ParseKey(%q) = %q, %d, true, want it refused", name, kind, index)
		}
	}
}

func TestIndexesOf_ListsTheNumbersOfOneKindsKeysInAscendingOrder(t *testing.T) {
	r := definition.NewResources(map[string]int64{"cpu": 4000, "gpu#10": 1, "gpu#2": 1, "fpga#0": 1})

	got, err := IndexesOf("gpu", r)

	if err != nil {
		t.Fatalf("IndexesOf: %v", err)
	}
	if want := []int{2, 10}; !slices.Equal(got, want) {
		t.Errorf("IndexesOf = %v, want %v", got, want)
	}
}

func TestIndexesOf_FailsOnAKeyOfTheKindThatDoesNotReadAsOne(t *testing.T) {
	r := definition.NewResources(map[string]int64{"gpu#0": 1, "gpu#x": 1})

	if got, err := IndexesOf("gpu", r); err == nil {
		t.Errorf("IndexesOf = %v, want an error naming gpu#x", got)
	}
}

func TestIndexesOfAll_ListsTheNumbersOfAnAllocationOfOneKindInAscendingOrder(t *testing.T) {
	r := definition.NewResources(map[string]int64{"gpu#10": 1, "gpu#2": 1})

	got, err := IndexesOfAll("gpu", r)

	if err != nil {
		t.Fatalf("IndexesOfAll: %v", err)
	}
	if want := []int{2, 10}; !slices.Equal(got, want) {
		t.Errorf("IndexesOfAll = %v, want %v", got, want)
	}
}

func TestIndexesOfAll_FailsOnAKeyThatIsNotOfTheKind(t *testing.T) {
	for _, other := range []string{"fpga#0", "cpu"} {
		t.Run(other, func(t *testing.T) {
			r := definition.NewResources(map[string]int64{"gpu#0": 1, other: 1})

			if got, err := IndexesOfAll("gpu", r); err == nil {
				t.Errorf("IndexesOfAll = %v, want an error naming %s", got, other)
			}
		})
	}
}

func TestIndexesOfAll_FailsOnAKeyOfTheKindThatDoesNotReadAsOne(t *testing.T) {
	r := definition.NewResources(map[string]int64{"gpu#0": 1, "gpu#x": 1})

	if got, err := IndexesOfAll("gpu", r); err == nil {
		t.Errorf("IndexesOfAll = %v, want an error naming gpu#x", got)
	}
}

func TestIndexesOf_AcceptsNothingAsNoIndexes(t *testing.T) {
	got, err := IndexesOf("gpu", definition.Resources{})
	if err != nil || len(got) != 0 {
		t.Errorf("IndexesOf = %v, %v, want none", got, err)
	}
}
