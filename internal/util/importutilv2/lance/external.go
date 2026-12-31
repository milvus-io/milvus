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

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// externalSpecContext describes the dataset in an external bucket the way an
// external collection describes its source, so milvus-storage reads it with
// that bucket's credentials through extfs.<id>.* properties while explore
// still writes its manifest to Milvus's storage.
//
// The source URI has the Milvus form scheme://endpoint/bucket/key: the
// "minio" scheme selects plain HTTP and "s3" selects HTTPS. cloud_provider
// "minio" keeps the endpoint as given, without AWS endpoint derivation, which
// fits any S3-compatible endpoint with static keys.
func externalSpecContext(source *common.SourceStorageConfig, datasetKey string) (packed.ExternalSpecContext, error) {
	if source == nil {
		return packed.ExternalSpecContext{}, nil
	}
	scheme := "minio"
	if source.UseSSL {
		scheme = "s3"
	}
	extfs := map[string]string{
		specutil.ExtfsKeyCloudProvider:  "minio",
		specutil.ExtfsKeyAccessKeyID:    source.AccessKeyID,
		specutil.ExtfsKeyAccessKeyValue: source.SecretAccessKey,
		specutil.ExtfsKeyUseSSL:         strconv.FormatBool(source.UseSSL),
		specutil.ExtfsKeyUseVirtualHost: strconv.FormatBool(source.UseVirtualHost),
		// Without a region milvus-storage signs for the one of the machine it runs on.
		specutil.ExtfsKeyRegion: cmp.Or(source.Region, "us-east-1"),
	}
	spec, err := json.Marshal(map[string]any{
		"format": specutil.FormatLanceTable,
		"extfs":  extfs,
	})
	if err != nil {
		return packed.ExternalSpecContext{}, merr.WrapErrServiceInternalErr(err, "marshal lance external spec")
	}
	return packed.ExternalSpecContext{
		// extfs keys are namespaced by this id; an import reads one source.
		CollectionID: 0,
		Source:       fmt.Sprintf("%s://%s/%s/%s", scheme, source.Endpoint, source.Bucket, datasetKey),
		Spec:         string(spec),
	}, nil
}
