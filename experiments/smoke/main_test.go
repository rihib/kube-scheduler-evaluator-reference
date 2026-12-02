package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func replicaSetsOf(t *testing.T, events []definition.Event, eventType definition.EventType) []*appsv1.ReplicaSet {
	t.Helper()
	var out []*appsv1.ReplicaSet
	for _, e := range events {
		if rs, ok := e.Object().(*appsv1.ReplicaSet); ok && e.EventType() == eventType {
			out = append(out, rs)
		}
	}
	return out
}

func hasKey(annotations map[string]string, suffix string) bool {
	for k := range annotations {
		if strings.HasSuffix(k, "/"+suffix) {
			return true
		}
	}
	return false
}

func TestServiceEvents_CreatesAServiceAndDeletesItAfter100Seconds(t *testing.T) {
	events := serviceEvents()

	created := replicaSetsOf(t, events, definition.EventTypeCreate)
	if len(created) != 1 {
		t.Fatalf("created ReplicaSets = %d, want 1", len(created))
	}
	rs := created[0]
	if rs.Spec.Replicas == nil || *rs.Spec.Replicas != 1 {
		t.Errorf("replicas = %v, want 1", rs.Spec.Replicas)
	}
	for _, annotations := range []map[string]string{rs.Annotations, rs.Spec.Template.Annotations} {
		if hasKey(annotations, "execution-duration") {
			t.Errorf("annotations = %v, want no execution duration", annotations)
		}
	}
	nodes := 0
	for _, e := range events {
		if _, ok := e.Object().(*corev1.Node); ok && e.EventType() == definition.EventTypeCreate {
			nodes++
		}
	}
	if nodes != 1 {
		t.Errorf("created Nodes = %d, want 1", nodes)
	}

	deleted := replicaSetsOf(t, events, definition.EventTypeDelete)
	if len(deleted) != 1 {
		t.Fatalf("deleted ReplicaSets = %d, want 1", len(deleted))
	}
	if deleted[0].Name != rs.Name || deleted[0].Namespace != rs.Namespace {
		t.Errorf("deleted %s/%s, want the created %s/%s", deleted[0].Namespace, deleted[0].Name, rs.Namespace, rs.Name)
	}
	last := events[len(events)-1]
	if last.EventType() != definition.EventTypeDelete || last.Interval() != 100*time.Second {
		t.Errorf("last event = %v after %v, want a delete after 100s", last.EventType(), last.Interval())
	}
}

func TestUnfinishedServiceEvents_NeverDeletesTheService(t *testing.T) {
	events := unfinishedServiceEvents()

	created := replicaSetsOf(t, events, definition.EventTypeCreate)
	if len(created) != 1 {
		t.Fatalf("created ReplicaSets = %d, want 1", len(created))
	}
	if hasKey(created[0].Spec.Template.Annotations, "execution-duration") {
		t.Errorf("the service has an execution duration: %v", created[0].Spec.Template.Annotations)
	}
	for _, e := range events {
		if e.EventType() == definition.EventTypeDelete {
			t.Errorf("event %v deletes %T, want no delete event", e, e.Object())
		}
	}
}

func TestJobEvents_CreatesTwoReplicaSetsOfTheSameController(t *testing.T) {
	created := replicaSetsOf(t, jobEvents(), definition.EventTypeCreate)

	if len(created) != 2 {
		t.Fatalf("created ReplicaSets = %d, want 2", len(created))
	}
	if created[0].Name == created[1].Name {
		t.Errorf("both ReplicaSets are named %q, want different names", created[0].Name)
	}
	for _, rs := range created {
		if !hasKey(rs.Spec.Template.Annotations, "execution-duration") {
			t.Errorf("%s has no execution duration, want a task that ends by itself", rs.Name)
		}
	}
	for _, rs := range created {
		controller := metav1.GetControllerOf(rs)
		if controller == nil || string(controller.UID) != jobOwnerUID {
			t.Errorf("%s's controller = %v, want uid %q", rs.Name, controller, jobOwnerUID)
		}
	}
}

func TestRun_RefusesAnUnknownScenario(t *testing.T) {
	var stderr bytes.Buffer

	code := run([]string{"--scenario=nope"}, &stderr)

	if code != 2 {
		t.Errorf("exit code = %d, want 2", code)
	}
	for _, known := range []string{"service", "unfinished-service", "job"} {
		if !strings.Contains(stderr.String(), known) {
			t.Errorf("stderr = %q, want it to name %q", stderr.String(), known)
		}
	}
}

func TestRun_ExternalFlagRefusesASchedulerThisExperimentAddsBeforeRunningAnything(t *testing.T) {
	outDir := t.TempDir()

	var stderr bytes.Buffer
	code := run([]string{"--scenario=constraint", "--external", "--schedulers=zone-aware", "--out=" + outDir}, &stderr)

	if code == 0 {
		t.Errorf("exit code = 0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "zone-aware") {
		t.Errorf("stderr = %q, want it to name zone-aware", stderr.String())
	}
	if entries, _ := os.ReadDir(outDir); len(entries) != 0 {
		t.Errorf("records written = %d, want 0", len(entries))
	}
}
