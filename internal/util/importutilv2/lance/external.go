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

package lance

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ExternalSource is an S3-compatible bucket outside Milvus's storage that
// holds the Lance dataset, given by the import's storage.* options.
type ExternalSource struct {
	Endpoint        string // host or host:port, without a scheme
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	Region          string
	UseSSL          bool
	UseVirtualHost  bool
}

// externalSpecContext describes the dataset in an external bucket the way an
// external collection describes its source, so milvus-storage reads it with
// that bucket's credentials through extfs.<id>.* properties while explore
// still writes its manifest to Milvus's storage.
//
// The source URI has the Milvus form scheme://endpoint/bucket/key: the
// "minio" scheme selects plain HTTP and "s3" selects HTTPS. cloud_provider
// "minio" keeps the endpoint as given, without AWS endpoint derivation, which
// fits any S3-compatible endpoint with static keys.
func externalSpecContext(source *ExternalSource, datasetKey string, version uint64) (packed.ExternalSpecContext, error) {
	if source == nil {
		return packed.ExternalSpecContext{}, nil
	}
	if source.Endpoint == "" || source.Bucket == "" {
		return packed.ExternalSpecContext{}, merr.WrapErrServiceInternalMsg("lance external source requires an endpoint and a bucket")
	}
	scheme := "minio"
	if source.UseSSL {
		scheme = "s3"
	}
	extfs := map[string]string{
		"cloud_provider":   "minio",
		"access_key_id":    source.AccessKeyID,
		"access_key_value": source.SecretAccessKey,
		"use_ssl":          strconv.FormatBool(source.UseSSL),
		"use_virtual_host": strconv.FormatBool(source.UseVirtualHost),
		// Without a region milvus-storage signs for the one of the machine it runs on.
		"region": cmp.Or(source.Region, "us-east-1"),
	}
	spec, err := json.Marshal(map[string]any{
		"format":      specutil.FormatLanceTable,
		"snapshot_id": version,
		"extfs":       extfs,
	})
	if err != nil {
		return packed.ExternalSpecContext{}, merr.WrapErrServiceInternalErr(err, "marshal lance external spec")
	}
	return packed.ExternalSpecContext{
		// extfs keys are namespaced by this id; an import reads one source.
		CollectionID: 0,
		Source:       fmt.Sprintf("%s://%s/%s/%s", scheme, source.Endpoint, source.Bucket, strings.TrimLeft(datasetKey, "/")),
		Spec:         string(spec),
	}, nil
}
