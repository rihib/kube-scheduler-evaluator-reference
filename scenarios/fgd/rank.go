package fgd

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

const (
	RankHighName = "FGDRankHigh"
	RankLowName  = "FGDRankLow"

	rankDigitBase      = 100
	rankLowWeight      = 1
	rankHighWeight     = rankDigitBase * rankLowWeight
	fgdScoreWeight     = rankDigitBase * rankHighWeight
	maxRankedNodeCount = fgdScoreWeight / rankLowWeight
)

type rankKeys struct {
	seed   int64
	byName bool

	mu        sync.Mutex
	keyByNode map[string]int64
}

func newRankKeys(opts Options) *rankKeys {
	return &rankKeys{seed: opts.Seed, byName: opts.NameTieBreak}
}

func (r *rankKeys) ranks(names []string) []int {
	if !r.byName {
		return rand.New(rand.NewSource(r.seed)).Perm(len(names))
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

func (r *rankKeys) key(handle framework.Handle, nodeName string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if key, ok := r.keyByNode[nodeName]; ok {
		return key, nil
	}
	if r.keyByNode != nil {
		return 0, fmt.Errorf("fgd.rankKeys.key: node %s appeared after the nodes were ranked, so the ranks fixed by seed %d would change mid-run", nodeName, r.seed)
	}
	nodes, err := handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return 0, fmt.Errorf("fgd.rankKeys.key: %w", err)
	}
	if len(nodes) > maxRankedNodeCount {
		return 0, fmt.Errorf("fgd.rankKeys.key: %d nodes cannot be ranked by two scores of 0 to %d, at most %d can", len(nodes), maxScore, maxRankedNodeCount)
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
		return 0, fmt.Errorf("fgd.rankKeys.key: node %s is not in the scheduler's node list", nodeName)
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

func newRankScorePlugin(name string, handle framework.Handle, keys *rankKeys, digit func(key int64) int64) *rankScorePlugin {
	return &rankScorePlugin{name: name, handle: handle, keys: keys, digit: digit}
}

func (p *rankScorePlugin) Name() string { return p.name }

func (p *rankScorePlugin) Score(_ context.Context, _ *framework.CycleState, _ *v1.Pod, nodeName string) (int64, *framework.Status) {
	key, err := p.keys.key(p.handle, nodeName)
	if err != nil {
		return 0, framework.AsStatus(err)
	}
	return p.digit(key), nil
}

func (p *rankScorePlugin) ScoreExtensions() framework.ScoreExtensions { return nil }
