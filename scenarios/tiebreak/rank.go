package tiebreak

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"

	v1 "k8s.io/api/core/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

const (
	highName = "TieBreakRankHigh"
	lowName  = "TieBreakRankLow"

	maxPrimaryScore = 100

	digitBase          = 100
	lowWeight          = 1
	highWeight         = digitBase * lowWeight
	primaryWeight      = digitBase * highWeight
	maxRankedNodeCount = primaryWeight / lowWeight
)

type kind int

const (
	none kind = iota
	seeded
	named
	random
)

type Rule struct {
	kind kind
	seed int64
}

func BySeed(seed int64) Rule { return Rule{kind: seeded, seed: seed} }

func ByName() Rule { return Rule{kind: named} }

// ByRandom ranks the nodes anew for every Pod, in an order drawn from one random number
// generator seeded when the run starts, so the node chosen among equal scores is uniform
// over the nodes that score alike.
func ByRandom(seed int64) Rule { return Rule{kind: random, seed: seed} }

func (r Rule) IsSet() bool { return r.kind != none }

func (r Rule) Registry() frameworkruntime.Registry {
	if !r.IsSet() {
		return nil
	}
	keys := &rankKeys{rule: r}
	if r.kind == random {
		keys.rng = rand.New(rand.NewSource(r.seed))
	}
	return frameworkruntime.Registry{
		highName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &rankScorePlugin{name: highName, handle: h, keys: keys, digit: func(key int64) int64 { return key / digitBase }}, nil
		},
		lowName: func(_ context.Context, _ apiruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return &rankScorePlugin{name: lowName, handle: h, keys: keys, digit: func(key int64) int64 { return key % digitBase }}, nil
		},
	}
}

// ScorePlugins returns the score plugins that rank the nodes, along with the plugin named
// primary, which outweighs them.
func (r Rule) ScorePlugins(primary string) []schedulerapi.Plugin {
	if !r.IsSet() {
		return []schedulerapi.Plugin{{Name: primary, Weight: 1}}
	}
	return append([]schedulerapi.Plugin{{Name: primary, Weight: primaryWeight}}, r.RankPlugins()...)
}

// RankPlugins returns the score plugins that rank the nodes and nothing else, for a
// scheduler that has no score of its own to break ties of. It returns none for an unset
// Rule.
func (r Rule) RankPlugins() []schedulerapi.Plugin {
	if !r.IsSet() {
		return nil
	}
	return []schedulerapi.Plugin{
		{Name: highName, Weight: highWeight},
		{Name: lowName, Weight: lowWeight},
	}
}

func (r Rule) SchedulerOptions() []scheduler.Option {
	if r.kind != named && r.kind != random {
		return nil
	}
	percentage := int32(100)
	return []scheduler.Option{scheduler.WithPercentageOfNodesToScore(&percentage)}
}

type rankKeys struct {
	rule Rule

	mu        sync.Mutex
	keyByNode map[string]int64
	rng       *rand.Rand
}

const podKeysStateKey framework.StateKey = "tiebreak-pod-keys"

type podKeys struct{ keyByNode map[string]int64 }

func (d *podKeys) Clone() framework.StateData { return d }

func (r *rankKeys) ranks(names []string) []int {
	if r.rule.kind == seeded {
		return rand.New(rand.NewSource(r.rule.seed)).Perm(len(names))
	}
	order := make([]int, len(names))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool { return names[order[a]] < names[order[b]] })
	ranks := make([]int, len(names))
	for rank, i := range order {
		ranks[i] = rank
	}
	return ranks
}

func (r *rankKeys) randomKey(handle framework.Handle, state *framework.CycleState, nodeName string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, err := state.Read(podKeysStateKey)
	if err != nil {
		nodes, err := handle.SnapshotSharedLister().NodeInfos().List()
		if err != nil {
			return 0, fmt.Errorf("tiebreak.rankKeys.randomKey: %w", err)
		}
		if len(nodes) > maxRankedNodeCount {
			return 0, fmt.Errorf("tiebreak.rankKeys.randomKey: %d nodes cannot be ranked by two scores of 0 to %d, at most %d can", len(nodes), maxPrimaryScore, maxRankedNodeCount)
		}
		names := make([]string, len(nodes))
		for i, nodeInfo := range nodes {
			names[i] = nodeInfo.Node().Name
		}
		sort.Strings(names)
		ranks := r.rng.Perm(len(names))
		keyByNode := make(map[string]int64, len(names))
		for i, name := range names {
			keyByNode[name] = int64(len(names) - 1 - ranks[i])
		}
		data = &podKeys{keyByNode: keyByNode}
		state.Write(podKeysStateKey, data)
	}
	key, ok := data.(*podKeys).keyByNode[nodeName]
	if !ok {
		return 0, fmt.Errorf("tiebreak.rankKeys.randomKey: node %s is not in the scheduler's node list", nodeName)
	}
	return key, nil
}

func (r *rankKeys) key(handle framework.Handle, state *framework.CycleState, nodeName string) (int64, error) {
	if r.rule.kind == random {
		return r.randomKey(handle, state, nodeName)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if key, ok := r.keyByNode[nodeName]; ok {
		return key, nil
	}
	if r.keyByNode != nil {
		return 0, fmt.Errorf("tiebreak.rankKeys.key: node %s appeared after the nodes were ranked, so the ranks would change mid-run", nodeName)
	}
	nodes, err := handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return 0, fmt.Errorf("tiebreak.rankKeys.key: %w", err)
	}
	if len(nodes) > maxRankedNodeCount {
		return 0, fmt.Errorf("tiebreak.rankKeys.key: %d nodes cannot be ranked by two scores of 0 to %d, at most %d can", len(nodes), maxPrimaryScore, maxRankedNodeCount)
	}
	names := make([]string, len(nodes))
	for i, nodeInfo := range nodes {
		names[i] = nodeInfo.Node().Name
	}
	ranks := r.ranks(names)
	keyByNode := make(map[string]int64, len(nodes))
	for i, name := range names {
		keyByNode[name] = int64(len(nodes) - 1 - ranks[i])
	}
	r.keyByNode = keyByNode
	key, ok := keyByNode[nodeName]
	if !ok {
		return 0, fmt.Errorf("tiebreak.rankKeys.key: node %s is not in the scheduler's node list", nodeName)
	}
	return key, nil
}

type rankScorePlugin struct {
	name   string
	handle framework.Handle
	keys   *rankKeys
	digit  func(key int64) int64
}

var _ framework.ScorePlugin = &rankScorePlugin{}

func (p *rankScorePlugin) Name() string { return p.name }

func (p *rankScorePlugin) Score(_ context.Context, state *framework.CycleState, _ *v1.Pod, nodeName string) (int64, *framework.Status) {
	key, err := p.keys.key(p.handle, state, nodeName)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	return p.digit(key), nil
}

func (p *rankScorePlugin) ScoreExtensions() framework.ScoreExtensions { return nil }
