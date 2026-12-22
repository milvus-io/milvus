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

package adaptor

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// pkIndexWALAdapter bridges RecoverySnapshot.PKIndex (owned by RecoveryStorage)
// to the write-path interceptors without exposing the full Recovery or
// PChannelIndexManager to the interceptors package.
type pkIndexWALAdapter struct {
	rec     *snpkindex.Recovery
	onFatal func(error)
}

func newPKIndexWALAdapter(rec *snpkindex.Recovery, onFatal func(error)) *pkIndexWALAdapter {
	return &pkIndexWALAdapter{
		rec:     rec,
		onFatal: onFatal,
	}
}

// Lookup implements interceptors.PKIndexLookup.
func (a *pkIndexWALAdapter) Lookup(vchannel string) (interceptors.PKIndexTarget, bool, error) {
	dec, dt, err := a.rec.Manager().Lookup(vchannel)
	if err != nil {
		return interceptors.PKIndexTarget{}, false, err
	}
	if dec == nil {
		return interceptors.PKIndexTarget{}, false, nil
	}
	return interceptors.PKIndexTarget{Decider: dec, PKDataType: dt}, true, nil
}

// OpenCollection opens the primary key index for a newly created collection on
// the write path while the vchannel exclusive lock is held. A failure marks
// the WAL unavailable so the collection cannot serve without its index.
func (a *pkIndexWALAdapter) OpenCollection(ctx context.Context, vchannel string, collectionID int64, pkDataType schemapb.DataType) error {
	_, _, err := a.rec.Manager().CreateCollection(ctx, vchannel, collectionID, pkDataType)
	if err != nil && a.onFatal != nil {
		a.onFatal(merr.Wrap(err, "open primary key index for collection"))
	}
	return err
}

// ReportCorrupted marks vchannel for local directory wipe at Close and marks
// the WAL unavailable so the next open downloads clean SSTs from the manifest.
func (a *pkIndexWALAdapter) ReportCorrupted(vchannel string, err error) {
	a.rec.ReportCorrupted(vchannel, err)
}
