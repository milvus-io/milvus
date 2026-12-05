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

package clusterutil

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	CentroidsTag        = "MCCN"
	CentroidsFormatVer  = uint32(1)
	CentroidsHeaderSize = 36
)

// Metric codes encoded in the MCCN fixed header.
const (
	MCCNMetricUnspecified uint32 = 0
	MCCNMetricL2          uint32 = 1
	MCCNMetricIP          uint32 = 2
	MCCNMetricCOSINE      uint32 = 3
)

// CentroidsHeader is the fixed 36-byte metadata prefix of an MCCN centroids.bin file.
type CentroidsHeader struct {
	Count      int64
	Dim        int64
	DataType   schemapb.DataType
	MetricType string
}

func MCCNMetricCode(metricType string) uint32 {
	switch strings.ToUpper(strings.TrimSpace(metricType)) {
	case "L2":
		return MCCNMetricL2
	case "IP":
		return MCCNMetricIP
	case "COSINE":
		return MCCNMetricCOSINE
	default:
		return MCCNMetricUnspecified
	}
}

func MCCNMetricName(code uint32) string {
	switch code {
	case MCCNMetricL2:
		return "L2"
	case MCCNMetricIP:
		return "IP"
	case MCCNMetricCOSINE:
		return "COSINE"
	default:
		return ""
	}
}

func MCCNElementBytes(dtype schemapb.DataType) int {
	switch dtype {
	case schemapb.DataType_FloatVector:
		return 4
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return 2
	default:
		return 0
	}
}

// MarshalCentroidsMCCN encodes K x Dim raw little-endian vector bytes into MCCN binary format.
func MarshalCentroidsMCCN(count, dim int64, dtype schemapb.DataType, metricType string, payload []byte) ([]byte, error) {
	elemBytes := MCCNElementBytes(dtype)
	if count <= 0 || dim <= 0 || elemBytes == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid MCCN centroid geometry count=%d dim=%d dtype=%s", count, dim, dtype)
	}
	if count > math.MaxInt64/dim || count*dim > math.MaxInt64/int64(elemBytes) {
		return nil, merr.WrapErrServiceInternalMsg("MCCN centroid payload size overflow")
	}
	expectedPayload := count * dim * int64(elemBytes)
	if int64(len(payload)) != expectedPayload {
		return nil, merr.WrapErrServiceInternalMsg("MCCN centroid payload size %d != expected %d", len(payload), expectedPayload)
	}
	out := make([]byte, CentroidsHeaderSize+len(payload))
	copy(out[:4], CentroidsTag)
	binary.LittleEndian.PutUint32(out[4:8], CentroidsFormatVer)
	binary.LittleEndian.PutUint64(out[8:16], uint64(count))
	binary.LittleEndian.PutUint64(out[16:24], uint64(dim))
	binary.LittleEndian.PutUint32(out[24:28], uint32(dtype))
	binary.LittleEndian.PutUint32(out[28:32], MCCNMetricCode(metricType))
	binary.LittleEndian.PutUint32(out[32:36], crc32.Checksum(payload, crc32c))
	copy(out[CentroidsHeaderSize:], payload)
	return out, nil
}

// ParseCentroidsMCCNHeader validates the 36-byte MCCN header and verifies payload size & CRC32C.
// The returned payload slice aliases data[CentroidsHeaderSize:].
func UnmarshalCentroidsMCCN(data []byte) (CentroidsHeader, []byte, error) {
	if len(data) < CentroidsHeaderSize || string(data[:4]) != CentroidsTag || binary.LittleEndian.Uint32(data[4:8]) != CentroidsFormatVer {
		return CentroidsHeader{}, nil, merr.WrapErrDataIntegrityMsg("invalid MCCN centroid file header")
	}
	count := int64(binary.LittleEndian.Uint64(data[8:16]))
	dim := int64(binary.LittleEndian.Uint64(data[16:24]))
	dtype := schemapb.DataType(binary.LittleEndian.Uint32(data[24:28]))
	metricCode := binary.LittleEndian.Uint32(data[28:32])
	checksum := binary.LittleEndian.Uint32(data[32:36])

	elemBytes := MCCNElementBytes(dtype)
	if count <= 0 || dim <= 0 || elemBytes == 0 {
		return CentroidsHeader{}, nil, merr.WrapErrDataIntegrityMsg("invalid MCCN centroid geometry count=%d dim=%d dtype=%s", count, dim, dtype)
	}
	if count > math.MaxInt64/dim || count*dim > math.MaxInt64/int64(elemBytes) {
		return CentroidsHeader{}, nil, merr.WrapErrDataIntegrityMsg("MCCN centroid payload size overflow")
	}
	payload := data[CentroidsHeaderSize:]
	if int64(len(payload)) != count*dim*int64(elemBytes) {
		return CentroidsHeader{}, nil, merr.WrapErrDataIntegrityMsg("MCCN centroid payload length mismatch: got %d want %d", len(payload), count*dim*int64(elemBytes))
	}
	if crc32.Checksum(payload, crc32c) != checksum {
		return CentroidsHeader{}, nil, merr.WrapErrDataIntegrityMsg("MCCN centroid payload checksum mismatch")
	}
	return CentroidsHeader{
		Count:      count,
		Dim:        dim,
		DataType:   dtype,
		MetricType: MCCNMetricName(metricCode),
	}, payload, nil
}

// MarshalFloat32CentroidsMCCN is a convenience helper for float32 centroid matrices.
func MarshalFloat32CentroidsMCCN(centroids []float32, count, dim int64, metricType string) ([]byte, error) {
	if int64(len(centroids)) != count*dim {
		return nil, merr.WrapErrServiceInternalMsg("float32 centroid length %d != %d*%d", len(centroids), count, dim)
	}
	payload := make([]byte, len(centroids)*4)
	for i, v := range centroids {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, merr.WrapErrServiceInternalMsg("nonfinite float32 centroid value at index %d", i)
		}
		binary.LittleEndian.PutUint32(payload[i*4:], math.Float32bits(v))
	}
	return MarshalCentroidsMCCN(count, dim, schemapb.DataType_FloatVector, metricType, payload)
}
