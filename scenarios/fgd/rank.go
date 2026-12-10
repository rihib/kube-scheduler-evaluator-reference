package fgd

import (
	"context"
	"fmt"
	"math/rand"
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

const (
	RankHighName = "FGDRankHigh"
	RankLowName  = "FGDRankLow"

	fgdScoreWeight     = 10000
	rankHighWeight     = 100
	rankLowWeight      = 1
	rankDigitBase      = 100
	maxRankedNodeCount = fgdScoreWeight / rankLowWeight
)

type rankKeys struct {
	seed int64

	mu        sync.Mutex
	keyByNode map[string]int64
}

func newRankKeys(seed int64) *rankKeys {
	return &rankKeys{seed: seed}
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
	permutation := rand.New(rand.NewSource(r.seed)).Perm(len(nodes))
	keyByNode := make(map[string]int64, len(nodes))
	for i, nodeInfo := range nodes {
		keyByNode[nodeInfo.Node().Name] = int64(len(nodes) - 1 - permutation[i])
	}
	r.keyByNode = keyByNode
	key, ok := keyByNode[nodeName]
	if !ok {
		return 0, fmt.Errorf("fgd.rankKeys.key: node %s is not in the scheduler's node list", nodeName)
	}
	return key, nil
}

// rankScorePlugin scores a node by one of the two base-100 digits of its rank key: a
// score plugin can return only 0 to 100, so the key is split over two plugins,
// weighted 100 and 1.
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
