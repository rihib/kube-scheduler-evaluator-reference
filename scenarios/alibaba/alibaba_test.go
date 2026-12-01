package alibaba

import (
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition/adaptertest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func nodeWithGPUs(count string) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}}
	if count != "" {
		n.Annotations = map[string]string{CountKey: count}
	}
	return n
}

func podWith(annotations map[string]string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "p", Annotations: annotations}}
}

func resources(quantities map[string]int64) definition.Resources {
	return definition.NewResources(quantities)
}

func detailOf(t *testing.T, shares ...string) definition.RequestDetail {
	t.Helper()
	d, err := definition.NewRequestDetail(map[string]any{"shares": shares})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func detailWithModel(t *testing.T, model string, shares ...string) definition.RequestDetail {
	t.Helper()
	d, err := definition.NewRequestDetail(map[string]any{"shares": shares, "model": model})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestAdapter_KeepsTheEvaluatorsPromisesOfAnAdapter(t *testing.T) {
	adaptertest.Check(t, Adapter{},
		adaptertest.Case{
			Node:       nodeWithGPUs("2"),
			Pod:        podWith(map[string]string{MilliKey: "500", CountKey: "1"}),
			Allocation: resources(map[string]int64{"gpu#1": 500}),
		},
		adaptertest.Case{
			Node:       nodeWithGPUs("4"),
			Pod:        podWith(map[string]string{MilliKey: "1000", CountKey: "2"}),
			Allocation: resources(map[string]int64{"gpu#0": 1000, "gpu#3": 1000}),
		},
	)
}

func TestNodeKeys_ListsOneKeyPerGPUWithAWholeGPUsCapacity(t *testing.T) {
	got, err := Adapter{}.NodeKeys(nodeWithGPUs("2"))
	if err != nil {
		t.Fatalf("NodeKeys: %v", err)
	}
	if want := resources(map[string]int64{"gpu#0": 1000, "gpu#1": 1000}); got != want {
		t.Errorf("NodeKeys = %v, want %v", got, want)
	}
}

func TestNodeKeys_ReturnsNothingForANodeWithoutGPUs(t *testing.T) {
	got, err := Adapter{}.NodeKeys(nodeWithGPUs(""))
	if err != nil {
		t.Fatalf("NodeKeys: %v", err)
	}
	if got != (definition.Resources{}) {
		t.Errorf("NodeKeys = %v, want the zero Resources", got)
	}
}

func TestNodeKeys_FailsOnACountThatIsNotANonNegativeNumber(t *testing.T) {
	for _, count := range []string{"two", "-1"} {
		if _, err := (Adapter{}).NodeKeys(nodeWithGPUs(count)); err == nil {
			t.Errorf("NodeKeys of a node with the count %q succeeded, want an error", count)
		}
	}
}

func TestRequestDetail_ListsOneShareForEachGPUAsked(t *testing.T) {
	got, err := Adapter{}.RequestDetail(podWith(map[string]string{MilliKey: "500", CountKey: "2"}))
	if err != nil {
		t.Fatalf("RequestDetail: %v", err)
	}
	if want := detailOf(t, "500", "500"); got != want {
		t.Errorf("RequestDetail = %s, want %s", got.JSON(), want.JSON())
	}
}

func TestRequestDetail_AsksForOneGPUWhenThePodGivesNoCount(t *testing.T) {
	got, err := Adapter{}.RequestDetail(podWith(map[string]string{MilliKey: "300"}))
	if err != nil {
		t.Fatalf("RequestDetail: %v", err)
	}
	if want := detailOf(t, "300"); got != want {
		t.Errorf("RequestDetail = %s, want %s", got.JSON(), want.JSON())
	}
}

func TestRequestDetail_CarriesTheModelThePodIsConstrainedTo(t *testing.T) {
	got, err := Adapter{}.RequestDetail(podWith(map[string]string{MilliKey: "500", ModelKey: "V100M16"}))
	if err != nil {
		t.Fatalf("RequestDetail: %v", err)
	}
	if want := detailWithModel(t, "V100M16", "500"); got != want {
		t.Errorf("RequestDetail = %s, want %s", got.JSON(), want.JSON())
	}
}

func TestReadDetail_GivesTheShareTheCountAndTheModelOfARequest(t *testing.T) {
	milli, count, model, err := ReadDetail(detailWithModel(t, "V100M16", "500", "500"))
	if err != nil {
		t.Fatalf("ReadDetail: %v", err)
	}
	if milli != 500 || count != 2 || model != "V100M16" {
		t.Errorf("ReadDetail = (%d, %d, %q), want (500, 2, \"V100M16\")", milli, count, model)
	}
}

func TestReadDetail_GivesNoModelForARequestThatNamesNone(t *testing.T) {
	milli, count, model, err := ReadDetail(detailOf(t, "300"))
	if err != nil {
		t.Fatalf("ReadDetail: %v", err)
	}
	if milli != 300 || count != 1 || model != "" {
		t.Errorf("ReadDetail = (%d, %d, %q), want (300, 1, \"\")", milli, count, model)
	}
}

func TestReadDetail_GivesNothingForTheZeroDetail(t *testing.T) {
	milli, count, model, err := ReadDetail(definition.RequestDetail{})
	if err != nil {
		t.Fatalf("ReadDetail: %v", err)
	}
	if milli != 0 || count != 0 || model != "" {
		t.Errorf("ReadDetail = (%d, %d, %q), want zeros", milli, count, model)
	}
}

func TestReadDetail_FailsOnADetailThatIsNotOfThisAdapter(t *testing.T) {
	notOurs, err := definition.NewRequestDetail([]string{"500"})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]definition.RequestDetail{
		"a list of shares without the shares key": notOurs,
		"shares that differ":                      detailOf(t, "500", "300"),
		"a share that is no number":               detailOf(t, "half"),
	}
	for name, detail := range cases {
		if _, _, _, err := ReadDetail(detail); err == nil {
			t.Errorf("ReadDetail of %s succeeded, want an error", name)
		}
	}
}

func TestSatisfies_IgnoresTheModelOfTheRequest(t *testing.T) {
	err := Adapter{}.Satisfies(detailWithModel(t, "V100M16", "500"), resources(map[string]int64{"gpu#1": 500}))
	if err != nil {
		t.Errorf("Satisfies = %v, want nil", err)
	}
}

func TestRequestDetail_IsZeroForAPodThatAsksForNoGPU(t *testing.T) {
	got, err := Adapter{}.RequestDetail(podWith(nil))
	if err != nil {
		t.Fatalf("RequestDetail: %v", err)
	}
	if !got.IsZero() {
		t.Errorf("RequestDetail = %s, want the zero value", got.JSON())
	}
}

func TestRequestDetail_FailsOnARequestThatIsOutOfRangeOrHalfGiven(t *testing.T) {
	cases := map[string]map[string]string{
		"a share of 0":              {MilliKey: "0"},
		"a share over a whole GPU":  {MilliKey: "1001"},
		"a share that is no number": {MilliKey: "half"},
		"a count of 0":              {MilliKey: "500", CountKey: "0"},
		"a count without a share":   {CountKey: "1"},
	}
	for name, annotations := range cases {
		if _, err := (Adapter{}).RequestDetail(podWith(annotations)); err == nil {
			t.Errorf("RequestDetail with %s succeeded, want an error", name)
		}
	}
}

func TestAllocation_ReadsTheGPUsAndTheShareOfABoundPod(t *testing.T) {
	got, err := Adapter{}.Allocation(podWith(map[string]string{MilliKey: "500", CountKey: "2", IndexKey: "0-3"}))
	if err != nil {
		t.Fatalf("Allocation: %v", err)
	}
	if want := resources(map[string]int64{"gpu#0": 500, "gpu#3": 500}); got != want {
		t.Errorf("Allocation = %v, want %v", got, want)
	}
}

func TestAllocation_IsZeroForAPodThatUsesNoGPU(t *testing.T) {
	got, err := Adapter{}.Allocation(podWith(nil))
	if err != nil {
		t.Fatalf("Allocation: %v", err)
	}
	if got != (definition.Resources{}) {
		t.Errorf("Allocation = %v, want the zero Resources", got)
	}
}

func TestAllocation_FailsOnABoundPodThatAskedForAGPUButHoldsNone(t *testing.T) {
	if _, err := (Adapter{}).Allocation(podWith(map[string]string{MilliKey: "500"})); err == nil {
		t.Error("Allocation of a Pod with a share and no placement succeeded, want an error")
	}
}

func TestAllocation_FailsOnAPlacementThatDisagreesWithTheRequest(t *testing.T) {
	cases := map[string]map[string]string{
		"fewer GPUs than the count":       {MilliKey: "500", CountKey: "2", IndexKey: "0"},
		"the same GPU twice":              {MilliKey: "500", CountKey: "2", IndexKey: "1-1"},
		"a GPU number that is no number":  {MilliKey: "500", IndexKey: "x"},
		"a placement without a share":     {IndexKey: "0"},
		"a placed share of 0":             {MilliKey: "0", IndexKey: "0"},
		"a placed share over a whole GPU": {MilliKey: "1001", IndexKey: "0"},
	}
	for name, annotations := range cases {
		if _, err := (Adapter{}).Allocation(podWith(annotations)); err == nil {
			t.Errorf("Allocation with %s succeeded, want an error", name)
		}
	}
}

func TestSatisfies_AcceptsTheShareOnEachGPUAsked(t *testing.T) {
	err := Adapter{}.Satisfies(detailOf(t, "500", "500"), resources(map[string]int64{"gpu#2": 500, "gpu#5": 500}))
	if err != nil {
		t.Errorf("Satisfies = %v, want nil", err)
	}
}

func TestSatisfies_RefusesAnAllocationWhoseSharesDifferFromTheRequest(t *testing.T) {
	cases := map[string]definition.Resources{
		"a smaller share": resources(map[string]int64{"gpu#0": 400}),
		"fewer GPUs":      resources(map[string]int64{"gpu#0": 500}),
		"nothing at all":  {},
	}
	for name, allocation := range cases {
		if err := (Adapter{}).Satisfies(detailOf(t, "500", "500"), allocation); err == nil {
			t.Errorf("Satisfies of %s succeeded, want an error", name)
		}
	}
}

func TestWriteAllocation_WritesTheGPUNumbersInOrderToTheIndexAnnotation(t *testing.T) {
	b := &corev1.Binding{}
	if err := (Adapter{}).WriteAllocation(b, resources(map[string]int64{"gpu#10": 500, "gpu#2": 500})); err != nil {
		t.Fatalf("WriteAllocation: %v", err)
	}
	if got := b.Annotations[IndexKey]; got != "2-10" {
		t.Errorf("%s = %q, want %q", IndexKey, got, "2-10")
	}
}

func TestWriteAllocation_WritesNothingForAnEmptyAllocation(t *testing.T) {
	b := &corev1.Binding{}
	if err := (Adapter{}).WriteAllocation(b, definition.Resources{}); err != nil {
		t.Fatalf("WriteAllocation: %v", err)
	}
	if len(b.Annotations) != 0 {
		t.Errorf("annotations = %v, want none", b.Annotations)
	}
}

func TestWriteAllocation_RefusesAKeyThatIsNotAGPUs(t *testing.T) {
	for _, key := range []string{"fpga#0", "gpu-0", "cpu"} {
		if err := (Adapter{}).WriteAllocation(&corev1.Binding{}, resources(map[string]int64{key: 500})); err == nil {
			t.Errorf("WriteAllocation of %q succeeded, want an error", key)
		}
	}
}

func choose(t *testing.T, free map[string]int64, shares ...string) (definition.Resources, bool) {
	t.Helper()
	got, ok, err := Adapter{}.Choose(resources(free), detailOf(t, shares...))
	if err != nil {
		t.Fatalf("Choose: %v", err)
	}
	return got, ok
}

func TestChoose_SharesTheGPUWhoseFreeShareIsTheSmallestThatStillFits(t *testing.T) {
	got, ok := choose(t, map[string]int64{"gpu#0": 1000, "gpu#1": 600, "gpu#2": 300}, "500")
	if want := resources(map[string]int64{"gpu#1": 500}); !ok || got != want {
		t.Errorf("Choose = %v, %v, want %v, true", got, ok, want)
	}
}

func TestChoose_TakesTheLowestNumberedGPUWhenSeveralHaveTheSameFreeShare(t *testing.T) {
	got, ok := choose(t, map[string]int64{"gpu#0": 1000, "gpu#1": 600, "gpu#2": 600}, "500")
	if want := resources(map[string]int64{"gpu#1": 500}); !ok || got != want {
		t.Errorf("Choose = %v, %v, want %v, true", got, ok, want)
	}
}

func TestChoose_SortsGPUNumbersByValueNotByText(t *testing.T) {
	got, ok := choose(t, map[string]int64{"gpu#2": 600, "gpu#10": 600}, "500")
	if want := resources(map[string]int64{"gpu#2": 500}); !ok || got != want {
		t.Errorf("Choose = %v, %v, want %v, true", got, ok, want)
	}
}

func TestChoose_TakesTheLowestNumberedIdleGPUsForAWholeGPURequest(t *testing.T) {
	got, ok := choose(t, map[string]int64{"gpu#0": 500, "gpu#1": 1000, "gpu#2": 1000, "gpu#3": 1000}, "1000", "1000")
	if want := resources(map[string]int64{"gpu#1": 1000, "gpu#2": 1000}); !ok || got != want {
		t.Errorf("Choose = %v, %v, want %v, true", got, ok, want)
	}
}

func TestChoose_TakesOnlyIdleGPUsWhenMoreThanOneGPUIsAskedForEvenAtAShare(t *testing.T) {
	got, ok := choose(t, map[string]int64{"gpu#0": 700, "gpu#1": 1000, "gpu#2": 1000}, "400", "400")
	if want := resources(map[string]int64{"gpu#1": 400, "gpu#2": 400}); !ok || got != want {
		t.Errorf("Choose = %v, %v, want %v, true", got, ok, want)
	}
}

func TestChoose_ReportsNotOkWhenNoGPUHasTheShareFree(t *testing.T) {
	if got, ok := choose(t, map[string]int64{"gpu#0": 300, "gpu#1": 200}, "500"); ok {
		t.Errorf("Choose = %v, true, want not ok", got)
	}
}

func TestChoose_ReportsNotOkWhenTooFewGPUsAreIdle(t *testing.T) {
	if got, ok := choose(t, map[string]int64{"gpu#0": 1000, "gpu#1": 900}, "1000", "1000"); ok {
		t.Errorf("Choose = %v, true, want not ok", got)
	}
}

func TestChoose_LeavesTheKeysOfOtherAdaptersAlone(t *testing.T) {
	got, ok := choose(t, map[string]int64{"cpu": 4000, "fpga#0": 100, "gpu#0": 1000}, "500")
	if want := resources(map[string]int64{"gpu#0": 500}); !ok || got != want {
		t.Errorf("Choose = %v, %v, want %v, true", got, ok, want)
	}
}

func TestChoose_FailsOnAGPUKeyItCannotRead(t *testing.T) {
	_, _, err := Adapter{}.Choose(resources(map[string]int64{"gpu#x": 1000}), detailOf(t, "500"))
	if err == nil || !strings.Contains(err.Error(), "gpu#x") {
		t.Errorf("Choose err = %v, want an error naming the key gpu#x", err)
	}
}

func TestChoose_FailsOnARequestWhoseSharesDiffer(t *testing.T) {
	_, _, err := Adapter{}.Choose(resources(map[string]int64{"gpu#0": 1000, "gpu#1": 1000}), detailOf(t, "500", "300"))
	if err == nil {
		t.Error("Choose of a request with two different shares succeeded, want an error")
	}
}

func TestChoose_FailsOnARequestWhoseShareIsNoNumber(t *testing.T) {
	_, _, err := Adapter{}.Choose(resources(map[string]int64{"gpu#0": 1000}), detailOf(t, "half"))
	if err == nil {
		t.Error("Choose of a request whose share is no number succeeded, want an error")
	}
}

func TestChoose_AsksForNothingWhenTheDetailIsZero(t *testing.T) {
	got, ok, err := Adapter{}.Choose(resources(map[string]int64{"gpu#0": 1000}), definition.RequestDetail{})
	if err != nil || !ok || got != (definition.Resources{}) {
		t.Errorf("Choose = %v, %v, %v, want the zero Resources, true, nil", got, ok, err)
	}
}
