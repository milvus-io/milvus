package httpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type pinProxy struct {
	*mocks.MockProxy
	call func(string, string, querypb.CollectionPinRequest_Action, int64)
}

func (p *pinProxy) CollectionPin(_ context.Context, db, name string, action querypb.CollectionPinRequest_Action, ms int64) (*querypb.CollectionPinResponse, error) {
	p.call(db, name, action, ms)
	return &querypb.CollectionPinResponse{Status: merr.Success(), State: "warming", Progress: 37}, nil
}

func TestCollectionPinREST(t *testing.T) {
	params := paramtable.Get()
	quota := &params.QuotaConfig.QuotaAndLimitsEnabled
	old := quota.GetValue()
	require.NoError(t, params.Save(quota.Key, "false"))
	defer params.Save(quota.Key, old)
	p := &pinProxy{MockProxy: mocks.NewMockProxy(t)}
	engine := initHTTPServerV2(p, false)
	checkRejection := func(handler http.Handler, body string, want error) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, "pin"), strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var result struct{ Code int32 }
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Equal(t, merr.Code(want), result.Code)
	}
	checkRejection(engine, `{"collectionName":"items","partitionNames":["p1"],"duration":"1h"}`, merr.ErrParameterInvalid)
	checkRejection(initHTTPServerV2(p.MockProxy, false), `{"collectionName":"items","duration":"1h"}`, merr.ErrServiceUnimplemented)
	for _, tc := range []struct {
		route, duration string
		action          querypb.CollectionPinRequest_Action
		ms              int64
		valid           bool
	}{
		{"pin", "30m", querypb.CollectionPinRequest_Pin, 1800000, true},
		{"pin", "never", querypb.CollectionPinRequest_Pin, -1, true},
		{"pin", "0s", 0, 0, false},
		{"pin", "-1s", 0, 0, false},
		{"pin", "0.001ms", 0, 0, false},
		{"pin", "", 0, 0, false},
		{"unpin", "", querypb.CollectionPinRequest_Unpin, 0, true},
		{"get_pin_state", "", querypb.CollectionPinRequest_Get, 0, true},
	} {
		t.Run(tc.route+tc.duration, func(t *testing.T) {
			called := false
			p.call = func(db, name string, action querypb.CollectionPinRequest_Action, ms int64) {
				called = true
				require.Equal(t, "default", db)
				require.Equal(t, "items", name)
				require.Equal(t, tc.action, action)
				require.Equal(t, tc.ms, ms)
			}
			req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, tc.route), strings.NewReader(`{"collectionName":"items","duration":"`+tc.duration+`"}`))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code)
			var result struct {
				Code int32
				Data struct {
					State    string
					Progress int32
				}
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
			require.Equal(t, tc.valid, called, w.Body.String())
			if tc.valid {
				require.Zero(t, result.Code)
				require.Equal(t, "warming", result.Data.State)
				require.EqualValues(t, 37, result.Data.Progress)
			} else {
				require.Equal(t, merr.Code(merr.ErrParameterInvalid), result.Code)
			}
		})
	}
}
