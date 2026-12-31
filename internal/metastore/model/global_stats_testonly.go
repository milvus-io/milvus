//go:build test

package model

import "github.com/milvus-io/milvus/pkg/v3/proto/viewpb"

func (p GlobalStatsPartition) DiffFiles() []int64 {
	var ids []int64
	for diff := range p.Diffs.Resources() {
		ids = append(ids, diff.FileIDs...)
	}
	return ids
}

func ValidateGlobalStatsLoadInfo(v *viewpb.GlobalStatsInfo) error {
	if err := ValidateGlobalStatsLegacy(v); err != nil {
		return err
	}
	return ValidateGlobalStatsVersion(v)
}
