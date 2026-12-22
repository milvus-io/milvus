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

package querymeter

import (
	"maps"
	"math"
	"math/bits"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ErrMissingReadUsage is the identity sentinel for missing worker read-usage
// telemetry (for example, an older worker during rolling upgrade).
var ErrMissingReadUsage = errors.New("query execution did not report read usage")

// WrapErrMissingReadUsage returns a merr.ErrServiceInternal error wrapping
// ErrMissingReadUsage while remaining distinct from unrelated internal errors
// under IsMissingReadUsage.
func WrapErrMissingReadUsage() error {
	return merr.WrapErrServiceInternalErr(ErrMissingReadUsage, "missing read usage")
}

// IsMissingReadUsage reports whether err indicates missing worker read-usage telemetry.
func IsMissingReadUsage(err error) bool {
	return errors.Is(err, ErrMissingReadUsage)
}

// ReadUsageAccumulator combines completed query stages in an outer mutation.
type ReadUsageAccumulator struct {
	mu    sync.Mutex
	total *internalpb.QueryReadUsage
	bytes int64
	seen  bool
}

func (a *ReadUsageAccumulator) Add(part *internalpb.QueryReadUsage) error {
	return a.AddWithReturnedBytes(part, 0)
}

// AddWithReturnedBytes records the planned and returned bytes for one query stage.
func (a *ReadUsageAccumulator) AddWithReturnedBytes(part *internalpb.QueryReadUsage, returnedBytes uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	total := &internalpb.QueryReadUsage{
		DataBytes:    a.total.GetDataBytes(),
		ValidityBits: maps.Clone(a.total.GetValidityBits()),
	}
	if err := AddReadUsage(total, part); err != nil {
		return err
	}
	if err := AddDataBytes(total, returnedBytes); err != nil {
		return err
	}
	bytes, err := BillableBytes(total, 0)
	if err != nil {
		return err
	}
	a.total, a.bytes, a.seen = total, bytes, true
	return nil
}

func (a *ReadUsageAccumulator) Bytes() (int64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.bytes, a.seen
}

// AddColumn records an entire planned column. Keep the validity positions
// unrounded until the request is combined so segment boundaries do not change
// its size.
func AddColumn(usage *internalpb.QueryReadUsage, fieldID int64, dataBytes, validityBits uint64) error {
	if err := AddDataBytes(usage, dataBytes); err != nil {
		return err
	}
	return addValidityBits(usage, fieldID, validityBits)
}

// AddReadUsage combines the data-plane counters from one complete contribution.
func AddReadUsage(total, part *internalpb.QueryReadUsage) error {
	if part == nil {
		return WrapErrMissingReadUsage()
	}
	if err := AddDataBytes(total, part.GetDataBytes()); err != nil {
		return err
	}
	for fieldID, bits := range part.GetValidityBits() {
		if err := addValidityBits(total, fieldID, bits); err != nil {
			return err
		}
	}
	return nil
}

// ScaleSearchUsage applies one ANN request's effective NQ. Keep validity bits
// packed across participating reads until final reporting.
func ScaleSearchUsage(part *internalpb.QueryReadUsage, nq int64) (*internalpb.QueryReadUsage, error) {
	if part == nil || nq < 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid search read usage or query count %d", nq)
	}
	hi, payload := bits.Mul64(part.GetDataBytes(), uint64(nq))
	if hi != 0 {
		return nil, merr.WrapErrServiceInternalMsg("search read usage exceeds the byte counter")
	}
	out := &internalpb.QueryReadUsage{DataBytes: payload}
	for fieldID, count := range part.GetValidityBits() {
		hi, count := bits.Mul64(count, uint64(nq))
		if hi != 0 {
			return nil, merr.WrapErrServiceInternalMsg("search read usage exceeds the validity counter for field %d", fieldID)
		}
		if err := addValidityBits(out, fieldID, count); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// CollectSearchUsage sums successful worker contributions, including responses
// with no hits. Zero planned workers produce an explicit zero.
func CollectSearchUsage(results []*internalpb.SearchResults) (*internalpb.QueryReadUsage, error) {
	total := &internalpb.QueryReadUsage{}
	for _, result := range results {
		if err := AddReadUsage(total, result.GetSearchReadUsage()); err != nil {
			return nil, err
		}
	}
	return total, nil
}

// AddDataBytes adds a measured contribution without separate validity bits.
func AddDataBytes(usage *internalpb.QueryReadUsage, bytes uint64) error {
	if math.MaxUint64-usage.DataBytes < bytes {
		return merr.WrapErrServiceInternalMsg("query read usage exceeds the byte counter")
	}
	usage.DataBytes += bytes
	return nil
}

func addValidityBits(usage *internalpb.QueryReadUsage, fieldID int64, bits uint64) error {
	if bits == 0 {
		return nil
	}
	if math.MaxUint64-usage.ValidityBits[fieldID] < bits {
		return merr.WrapErrServiceInternalMsg("query read usage exceeds the validity counter for field %d", fieldID)
	}
	if usage.ValidityBits == nil {
		usage.ValidityBits = make(map[int64]uint64)
	}
	usage.ValidityBits[fieldID] += bits
	return nil
}

// ReadBytes holds the separately metered execution and client response bytes.
type ReadBytes struct {
	Queried  int64
	Returned int64
}

func (b ReadBytes) Total() int64 {
	return b.Queried + b.Returned
}

// SplitReadBytes preserves the total validated by BillableBytes and attributes
// validity bitmap bytes to the queried columns.
func SplitReadBytes(usage *internalpb.QueryReadUsage, returnedBytes uint64) (ReadBytes, error) {
	total, err := BillableBytes(usage, returnedBytes)
	if err != nil {
		return ReadBytes{}, err
	}
	return ReadBytes{Queried: total - int64(returnedBytes), Returned: int64(returnedBytes)}, nil
}

// BillableBytes produces the combined byte count for the Proxy reporter.
func BillableBytes(usage *internalpb.QueryReadUsage, returnedBytes uint64) (int64, error) {
	if usage == nil {
		return 0, WrapErrMissingReadUsage()
	}
	total := usage.GetDataBytes()
	if math.MaxInt64 < total || math.MaxInt64-total < returnedBytes {
		return 0, merr.WrapErrServiceInternalMsg("query usage exceeds the report byte counter")
	}
	total += returnedBytes
	for _, bits := range usage.GetValidityBits() {
		bytes := bits / 8
		if bits%8 != 0 {
			bytes++
		}
		if math.MaxInt64-total < bytes {
			return 0, merr.WrapErrServiceInternalMsg("query usage exceeds the report byte counter")
		}
		total += bytes
	}
	return int64(total), nil
}
