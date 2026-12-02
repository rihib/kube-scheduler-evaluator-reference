package scenario

import (
	"strconv"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

func Identity(inputID string, p Params) definition.RunIdentity {
	return definition.RunIdentity{
		InputID: inputID,
		Seed:    strconv.FormatInt(p.Seed, 10),
		Params: map[string]string{
			"inflation":      strconv.FormatFloat(p.Inflation, 'f', -1, 64),
			"interval":       p.Interval.String(),
			"duration_scale": strconv.FormatFloat(p.DurationScale, 'f', -1, 64),
		},
	}
}
