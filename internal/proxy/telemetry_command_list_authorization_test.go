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

package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	mhttp "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// telemetryCommandsCoordinator holds one pending command whose target scope
// names a database.
type telemetryCommandsCoordinator struct {
	*diagnosticsCoordinator
	listCalls int
}

func (c *telemetryCommandsCoordinator) ListClientCommands(context.Context, *rootcoordpb.ListClientCommandsRequest, ...grpc.CallOption) (*rootcoordpb.ListClientCommandsResponse, error) {
	c.listCalls++
	return &rootcoordpb.ListClientCommandsResponse{
		Status:   merr.Success(),
		Commands: []*commonpb.ClientCommand{{CommandId: "cmd-1", CommandType: "push_config", TargetScope: "database:tenant_b"}},
	}, nil
}

// The telemetry command list shows pending commands, whose target scopes can
// name databases. Like every other telemetry route it requires root. The test
// goes through the route registration and the telemetry middleware, so it also
// covers how the route is mounted.
func TestConsoleTelemetryCommandListRequiresRoot(t *testing.T) {
	gin.SetMode(gin.TestMode)
	base, _ := setupMetadataPrivileges(t)
	coord := &telemetryCommandsCoordinator{diagnosticsCoordinator: &diagnosticsCoordinator{metadataPrivilegeCoordinator: base}}
	node := &Proxy{mixCoord: coord}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	const password = "test-only-password"
	// grant replaces the grants and re-creates the privilege cache, so the
	// callers' credentials are cached again for the telemetry middleware.
	grant := func(t *testing.T, global []commonpb.ObjectPrivilege) {
		coord.grantDiagnostics(t, global, nil)
		for _, user := range []string{util.UserRoot, "reader", "operator"} {
			privilege.GetPrivilegeCache().UpdateCredential(&internalpb.CredentialInfo{
				Username: user, Sha256Password: crypto.SHA256(password, user),
			})
		}
	}
	// The group middleware stands in for the metrics port authentication,
	// which stores the caller it verified under the "username" key.
	serve := func(user, pass string, prepare func(*http.Request) *http.Request) *httptest.ResponseRecorder {
		router := gin.New()
		group := router.Group("/api/v1", func(c *gin.Context) {
			if user != "" {
				c.Set("username", user)
			}
		})
		node.RegisterRestRouter(group)
		req := httptest.NewRequest(http.MethodGet, "/api/v1"+mhttp.TelemetryCommandsPath, nil)
		if user != "" {
			req.SetBasicAuth(user, pass)
		}
		if prepare != nil {
			req = prepare(req)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		return w
	}
	requireList := func(t *testing.T, w *httptest.ResponseRecorder) {
		t.Helper()
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "database:tenant_b")
	}
	// requireRefused serves the request and checks it is refused with status
	// and an error naming reason, before anything reaches the coordinator.
	// The call count is read before the request is served: Go does not order
	// a field read against a function call in the same argument list.
	requireRefused := func(t *testing.T, status int, reason, user, pass string, prepare func(*http.Request) *http.Request) {
		t.Helper()
		calls := coord.listCalls
		w := serve(user, pass, prepare)
		require.Equal(t, status, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), reason)
		assert.Equal(t, calls, coord.listCalls, "a refused caller must not reach the coordinator")
		assert.NotContains(t, w.Body.String(), "tenant_b")
		assert.NotContains(t, w.Body.String(), "cmd-1")
	}

	for _, tc := range []struct {
		name         string
		user         string
		global       []commonpb.ObjectPrivilege
		clusterAdmin bool
	}{
		{"user", "reader", nil, false},
		// operator holds the built-in admin role, and reader the ClusterAdmin
		// group: both pass the cluster admin check, not the telemetry one.
		{"admin_role", "operator", nil, true},
		{"cluster_admin_group", "reader", builtinPrivileges(util.ClusterAdminPrivileges), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grant(t, tc.global)
			// Confirm the caller holds exactly the grant the case names.
			err := authorizeClusterDiagnostics(NewContextWithMetadata(context.Background(), tc.user, ""), nil, "test")
			if tc.clusterAdmin {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, merr.ErrPrivilegeNotPermitted)
			}
			// The telemetry routes answer a refusal with 500 and an error.
			requireRefused(t, http.StatusInternalServerError, "requires root user", tc.user, password, nil)
		})
	}

	t.Run("wrong_password", func(t *testing.T) {
		grant(t, nil)
		requireRefused(t, http.StatusUnauthorized, "invalid username or password", util.UserRoot, "wrong", nil)
	})

	t.Run("root", func(t *testing.T) {
		grant(t, nil)
		requireList(t, serve(util.UserRoot, password, nil))
	})

	t.Run("management_gate", func(t *testing.T) {
		require.NoError(t, Params.Save(Params.CommonCfg.AdminAuthEnabled.Key, "true"))
		mhttp.RegisterManagementVerifier(mhttp.VerifierSlotProxy, func(context.Context, string, string) error { return nil })
		t.Cleanup(func() {
			Params.Reset(Params.CommonCfg.AdminAuthEnabled.Key)
			mhttp.RegisterManagementVerifier(mhttp.VerifierSlotProxy, nil)
		})
		grant(t, nil)
		// Without the gate's verification the route refuses.
		requireRefused(t, http.StatusUnauthorized, "authentication required", "", "", nil)
		// A request the gate verified as root gets the list.
		requireList(t, serve("", "", func(req *http.Request) *http.Request {
			req.SetBasicAuth(util.UserRoot, password)
			req.Header.Set(mhttp.AdminRequestHeader, "true")
			decision := mhttp.CheckAdminRequest(req, mhttp.TelemetryCommandsPath, false)
			require.True(t, decision.Allowed())
			return decision.AuthenticatedRequest(req)
		}))
	})

	t.Run("authorization_disabled", func(t *testing.T) {
		require.NoError(t, Params.Save(Params.CommonCfg.AuthorizationEnabled.Key, "false"))
		t.Cleanup(func() { Params.Save(Params.CommonCfg.AuthorizationEnabled.Key, "true") })
		requireList(t, serve("", "", nil))
	})
}
