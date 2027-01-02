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

package snapshot

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/tests/integration"
)

type BatchSnapshotAPISuite struct {
	integration.MiniClusterSuite
	address string
}

func TestBatchSnapshotAPI(t *testing.T) {
	port := strconv.Itoa(funcutil.GetAvailablePort())
	s := &BatchSnapshotAPISuite{address: "localhost:" + port}
	s.WithMilvusConfig("proxy.port", port)
	s.WithMilvusConfig("dataCoord.snapshot.batchCreateEnabled", "true")
	suite.Run(t, s)
}

func (s *BatchSnapshotAPISuite) post(ctx context.Context, path, body string) gjson.Result {
	s.T().Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+s.address+"/v2/vectordb/"+path, strings.NewReader(body))
	s.Require().NoError(err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Type-Allow-Int64", "false")
	resp, err := http.DefaultClient.Do(req)
	s.Require().NoError(err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	s.Require().NoError(err)
	s.Require().Equal(http.StatusOK, resp.StatusCode, string(raw))
	result := gjson.ParseBytes(raw)
	s.Require().True(result.Get("code").Exists(), string(raw))
	s.Require().Zero(result.Get("code").Int(), string(raw))
	return result.Get("data")
}

func (s *BatchSnapshotAPISuite) TestCrossDatabaseSnapshots() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	sdk, err := milvusclient.New(ctx, &milvusclient.ClientConfig{Address: s.address})
	s.Require().NoError(err)
	defer sdk.Close(ctx)

	const otherDB = "other"
	s.Require().NoError(sdk.CreateDatabase(ctx, milvusclient.NewCreateDatabaseOption(otherDB)))
	databases := []string{"default", otherDB}
	for _, db := range databases {
		s.Require().NoError(sdk.UseDatabase(ctx, milvusclient.NewUseDatabaseOption(db)))
		collection := "books_" + db
		schema := entity.NewSchema().ReadProto(integration.ConstructSchema(collection, 8, false))
		s.Require().NoError(sdk.CreateCollection(ctx, milvusclient.NewCreateCollectionOption(collection, schema)))
	}

	// Submit from a client connected to a non-default database. Both entry
	// points must cover the entire cluster and report the same durable job.
	sdkID, err := sdk.CreateAllSnapshots(ctx, milvusclient.NewCreateAllSnapshotsOption("from_sdk").
		WithDescription("SDK backup").WithCompactionProtectionSeconds(30))
	s.Require().NoError(err)
	s.verifyBatch(ctx, sdk, sdkID, "from_sdk", "SDK backup", databases)

	created := s.post(ctx, "snapshots/create_all", `{"snapshotName":"from_rest","description":"REST backup","compactionProtectionSeconds":30}`)
	s.Require().Equal(gjson.String, created.Get("jobId").Type)
	restID, err := strconv.ParseInt(created.Get("jobId").String(), 10, 64)
	s.Require().NoError(err)
	s.Require().NotEqual(sdkID, restID)
	s.verifyBatch(ctx, sdk, restID, "from_rest", "REST backup", databases)

	duplicate, err := sdk.CreateAllSnapshots(ctx, milvusclient.NewCreateAllSnapshotsOption("from_rest"))
	s.Require().Error(err)
	s.Require().Zero(duplicate)
}

func (s *BatchSnapshotAPISuite) verifyBatch(ctx context.Context, sdk *milvusclient.Client, jobID int64, name, description string, databases []string) {
	s.T().Helper()
	s.Require().Positive(jobID)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		info, err := sdk.GetCreateAllSnapshotsState(ctx, milvusclient.NewGetCreateAllSnapshotsStateOption(jobID))
		s.Require().NoError(err)
		s.Require().Equal(jobID, info.GetJobId())
		s.Require().Equal(name, info.GetSnapshotName())
		s.Require().NotEqual(milvuspb.BatchSnapshotJobState_BatchSnapshotJobFailed, info.GetState(), info.GetReason())
		if info.GetState() == milvuspb.BatchSnapshotJobState_BatchSnapshotJobCompleted {
			s.Require().EqualValues(100, info.GetProgress())
			s.Require().EqualValues(len(databases), info.GetTotalCollections())
			s.Require().EqualValues(len(databases), info.GetSucceededCollections())
			s.Require().Zero(info.GetSkippedCollections())
			s.Require().Zero(info.GetFailedCollections())
			break
		}
		select {
		case <-ctx.Done():
			s.FailNow("batch snapshot timed out", "last state %v", info)
		case <-ticker.C:
		}
	}

	state := s.post(ctx, "jobs/snapshot/describe_create_all", fmt.Sprintf(`{"jobId":"%d"}`, jobID))
	s.Require().Equal(strconv.FormatInt(jobID, 10), state.Get("jobId").String())
	s.Require().Equal(name, state.Get("snapshotName").String())
	s.Require().Equal("BatchSnapshotJobCompleted", state.Get("state").String())
	s.Require().EqualValues(100, state.Get("progress").Int())
	s.Require().EqualValues(len(databases), state.Get("succeededCollections").Int())
	for _, db := range databases {
		collection := "books_" + db
		snapshot, err := sdk.DescribeSnapshot(ctx, milvusclient.NewDescribeSnapshotOption(name, collection).WithDbName(db))
		s.Require().NoError(err)
		s.Require().Equal(name, snapshot.GetName())
		s.Require().Equal(collection, snapshot.GetCollectionName())
		s.Require().Equal(description, snapshot.GetDescription())
	}
}
