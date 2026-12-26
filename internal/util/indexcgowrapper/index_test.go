// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package indexcgowrapper

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/cdata"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
)

// Exercise the real get_next callback with Go buffers, including under
// GOEXPERIMENT=cgocheck2. The first batch starts at a nonzero bitmap offset.
func TestTextIndexReaderArrowStream(t *testing.T) {
	for _, tc := range []struct {
		name             string
		cancelAfterFirst bool
	}{{"complete", false}, {"canceled", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			builder := array.NewStringBuilder(memory.NewGoAllocator())
			builder.AppendValues([]string{"discard", "alpha", "", "beta"}, []bool{true, true, false, true})
			values := builder.NewStringArray()
			builder.Release()
			selected := array.NewSlice(values, 1, 4)
			values.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "text", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
			table := array.NewTableFromSlice(schema, [][]arrow.Array{{selected}})
			selected.Release()
			source := &textIndexReader{RecordReader: array.NewTableReader(table, 2), ctx: ctx}
			table.Release()
			defer source.Release()
			defer source.buffers.Unpin()

			var stream cdata.CArrowArrayStream
			cdata.ExportRecordReader(source, &stream)
			imported, err := cdata.ImportCRecordReader(&stream, schema)
			require.NoError(t, err)
			reader := imported.(array.RecordReader)
			defer reader.Release()
			require.True(t, reader.Next())
			runtime.GC()
			first := reader.Record().Column(0).(*array.String)
			require.Equal(t, 2, first.Len())
			require.Equal(t, "alpha", first.Value(0))
			require.True(t, first.IsNull(1))
			if tc.cancelAfterFirst {
				cancel()
			} else {
				require.True(t, reader.Next())
				last := reader.Record().Column(0).(*array.String)
				require.Equal(t, 1, last.Len())
				require.Equal(t, "beta", last.Value(0))
			}
			require.False(t, reader.Next())
			if tc.cancelAfterFirst {
				require.ErrorIs(t, source.Err(), context.Canceled)
				require.ErrorContains(t, reader.Err(), context.Canceled.Error())
			} else {
				cancel() // A completed stream stays at EOF.
				require.NoError(t, source.Err())
				require.NoError(t, reader.Err())
			}
		})
	}
}

func TestCgoIndexFinalizerAllowsGC(t *testing.T) {
	t.Run("unclosed_index_triggers_leak_finalizer", func(t *testing.T) {
		leaked := make(chan struct{}, 1)
		func() {
			idx := newCgoIndex(nil, func() {
				select {
				case leaked <- struct{}{}:
				default:
				}
			})
			runtime.KeepAlive(idx)
		}()

		require.Eventually(t, func() bool {
			runtime.GC()
			select {
			case <-leaked:
				return true
			default:
				return false
			}
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("deleted_index_clears_finalizer_and_is_collected", func(t *testing.T) {
		var leaked atomic.Bool
		collected := make(chan struct{}, 1)
		func() {
			idx := newCgoIndex(nil, func() {
				leaked.Store(true)
			})
			require.NoError(t, idx.Delete())
			runtime.SetFinalizer(idx, func(*CgoIndex) {
				select {
				case collected <- struct{}{}:
				default:
				}
			})
			runtime.KeepAlive(idx)
		}()

		require.Eventually(t, func() bool {
			runtime.GC()
			select {
			case <-collected:
				return true
			default:
				return false
			}
		}, 2*time.Second, 10*time.Millisecond)
		require.False(t, leaked.Load())
	})
}
