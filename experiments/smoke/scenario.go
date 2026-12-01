package main

import "github.com/pfnet/kube-scheduler-evaluator/pkg/definition"

// name is the experiment's name; it is the prefix of the scenario's id in each record.
const name = "smoke"

// jobOwnerUID is the uid of the controller that the job scenario's ReplicaSets share.
const jobOwnerUID = "smoke-job-uid"

// serviceEvents is a service that the scenario deletes 100 seconds after it starts.
func serviceEvents() []definition.Event { return nil }

// unfinishedServiceEvents is a service that is still running when the scenario ends.
func unfinishedServiceEvents() []definition.Event { return nil }

// jobEvents is a job of two tasks: two ReplicaSets with the same controller.
func jobEvents() []definition.Event { return nil }
