package dql

import (
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// taskValidator is a generic interface for validating tasks.
type taskValidator[T any] interface {
	validate(request T) error
}

// searchTaskValidator validates search tasks
type searchTaskValidator struct{}

var searchTaskValidatorInstance taskValidator[*SearchTask] = &searchTaskValidator{}

func (v *searchTaskValidator) validate(search *SearchTask) error {
	maxResultEntries := paramtable.Get().ProxyCfg.MaxResultEntries.GetAsInt64()
	if maxResultEntries <= 0 {
		return nil
	}
	check := func(nq, topk, groupSize int64) error {
		if nq*topk*max(1, groupSize) > maxResultEntries {
			return merr.WrapErrParameterInvalidMsg("number of result entries is too large")
		}
		return nil
	}
	if !search.GetIsAdvanced() {
		return check(search.GetNq(), search.GetTopk(), search.GetGroupSize())
	}
	var totalTopK int64
	for _, sub := range search.GetSubReqs() {
		// Use the requested group size, excluding the internal per-group
		// buffer enlargement (see rankParams.GetSubSearchGroupSize).
		groupSize := sub.GetGroupSize()
		if search.rankParams != nil {
			groupSize = search.rankParams.GetGroupSize()
		}
		if err := check(sub.GetNq(), sub.GetTopk(), groupSize); err != nil {
			return err
		}
		totalTopK += sub.GetTopk()
	}
	if search.rankParams != nil && search.rankParams.mmrWindow > 0 {
		// Each route can fit while their union exceeds the quota. Explicit
		// small route limits can also make the full window unreachable.
		return check(search.GetNq(), min(search.rankParams.mmrWindow, totalTopK), 1)
	}
	return nil
}

func ValidateTask(task any) error {
	switch t := task.(type) {
	case *SearchTask:
		return searchTaskValidatorInstance.validate(t)
	default:
		return nil
	}
}
