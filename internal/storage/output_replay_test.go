// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package storage

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestEncryptedOutputReplay(t *testing.T) {
	paramtable.Init()
	path := &paramtable.Get().LocalStorageCfg.Path
	old := path.SwapTempValue(t.TempDir())
	defer path.SwapTempValue(old)

	const value = "protected primary key in staged output"
	rec, _, _, err := BuildDeleteRecord([]PrimaryKey{NewVarCharPrimaryKey(value)}, []Timestamp{42})
	require.NoError(t, err)
	defer rec.Release()
	for _, corrupt := range []bool{false, true} {
		spill := &OutputSpill{Encrypted: true, Share: 64}
		defer spill.Close()
		var b OutputBuffer
		for range 2 {
			require.NoError(t, b.StageRecord(spill, rec, 64))
		}
		data, err := os.ReadFile(spill.file.Name())
		require.NoError(t, err)
		require.False(t, bytes.Contains(data, []byte(value)))
		if corrupt {
			data[0] ^= 1
			_, err = spill.file.WriteAt(data[:1], 0)
			require.NoError(t, err)
		}
		var values []string
		err = spill.ReplayWriters(t.Context(), 1, func(r *OutputReplay) error {
			return r.ForEach(&b, func(input OutputBatch) error {
				require.Equal(t, len(values) == 0, input.More)
				require.EqualValues(t, 64, input.LogicalBytes)
				values = append(values, strings.Clone(input.Records[0].Column(0).(*array.String).Value(0)))
				return nil
			})
		})
		if corrupt {
			require.Error(t, err)
			require.Empty(t, values)
		} else {
			require.NoError(t, err)
			require.Equal(t, []string{value, value}, values)
		}
	}
}
