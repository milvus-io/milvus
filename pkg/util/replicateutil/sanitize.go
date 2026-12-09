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

package replicateutil

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
)

// RedactedConnectionToken is what a read returns in place of a stored
// connection token. It is distinct from the empty string, which means the
// cluster has no token, so a configuration that is written back states for
// each cluster whether its token is "the stored one" or "none".
const RedactedConnectionToken = "<redacted>"

// SanitizeReplicateConfiguration returns a deep copy of the configuration
// with every stored connection token replaced by RedactedConnectionToken. A
// cluster without a token keeps the empty string.
func SanitizeReplicateConfiguration(config *commonpb.ReplicateConfiguration) *commonpb.ReplicateConfiguration {
	if config == nil {
		return nil
	}

	// Deep copy to avoid modifying original
	sanitized := proto.Clone(config).(*commonpb.ReplicateConfiguration)

	for _, cluster := range sanitized.Clusters {
		if cluster.ConnectionParam != nil && cluster.ConnectionParam.Token != "" {
			cluster.ConnectionParam.Token = RedactedConnectionToken
		}
	}

	return sanitized
}

// FillRedactedConnectionTokens returns a copy of incoming in which a cluster
// whose connection token is RedactedConnectionToken takes the token stored for
// the same cluster in current.
//
// A caller that reads the configuration, edits the topology and writes it back
// was never given the tokens and sends the placeholder it received. The
// validator requires connection parameters to be unchanged, so without this the
// read-modify-write round trip is always rejected with
// "connection_param.token cannot be changed".
//
// Any other incoming token is left untouched, the empty string included: an
// empty token means "no token" and an actual attempt to change a token is still
// rejected by the validator. A placeholder for which current stores no token
// is left in place; see UnresolvedRedactedTokenClusters.
func FillRedactedConnectionTokens(incoming, current *commonpb.ReplicateConfiguration) *commonpb.ReplicateConfiguration {
	if incoming == nil || current == nil {
		return incoming
	}

	stored := make(map[string]string, len(current.GetClusters()))
	for _, cluster := range current.GetClusters() {
		if token := cluster.GetConnectionParam().GetToken(); token != "" {
			stored[cluster.GetClusterId()] = token
		}
	}
	if len(stored) == 0 {
		return incoming
	}

	filled := proto.Clone(incoming).(*commonpb.ReplicateConfiguration)
	for _, cluster := range filled.GetClusters() {
		if cluster.GetConnectionParam().GetToken() != RedactedConnectionToken {
			continue
		}
		if token, ok := stored[cluster.GetClusterId()]; ok {
			cluster.ConnectionParam.Token = token
		}
	}
	return filled
}

// UnresolvedRedactedTokenClusters returns the ids of the clusters whose
// connection token is still RedactedConnectionToken. After
// FillRedactedConnectionTokens these are the clusters the caller asked to keep
// the stored token for while no token is stored for them. Such a configuration
// must not be stored: the placeholder is not a credential.
func UnresolvedRedactedTokenClusters(config *commonpb.ReplicateConfiguration) []string {
	var ids []string
	for _, cluster := range config.GetClusters() {
		if cluster.GetConnectionParam().GetToken() == RedactedConnectionToken {
			ids = append(ids, cluster.GetClusterId())
		}
	}
	return ids
}
