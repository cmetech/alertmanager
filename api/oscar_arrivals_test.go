// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/common/route"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/dispatch"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/provider/mem"
	"github.com/prometheus/alertmanager/silence"
)

// OSC-1761 AC-1 and AC-4: the list can be read while all slots for GET requests are
// taken, and it does not exist without a key.
func TestArrivalsMountedOutsideGetLimitAC1AC4(t *testing.T) {
	t.Parallel()
	groups := func(context.Context, func(*dispatch.Route) bool, dispatch.AlertFilter) (dispatch.AlertGroups, map[model.Fingerprint][]string, error) {
		return nil, nil, nil
	}
	key := strings.Repeat("k", 32)
	for _, configured := range []string{key, ""} {
		alerts, err := mem.NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), prometheus.NewRegistry(), nil)
		require.NoError(t, err)
		t.Cleanup(alerts.Close)
		a, err := New(Options{
			Alerts: alerts, Silences: &silence.Silences{}, GroupFunc: groups, Concurrency: 1, ArrivalsKey: []byte(configured), Registry: prometheus.NewRegistry(),
			RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "d"}, []string{"handler", "method", "code"}),
		})
		require.NoError(t, err)
		mux := a.Register(route.New(), "/native")
		get := func(path string) int {
			r := httptest.NewRequest(http.MethodGet, "/native/api/v2/"+path, nil)
			r.Header.Set("X-Oscar-Arrivals-Key", key)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			return w.Code
		}
		if configured == "" {
			require.Equal(t, http.StatusNotFound, get("oscar/arrivals"))
			continue
		}
		a.inFlightSem <- struct{}{}
		require.Equal(t, http.StatusServiceUnavailable, get("alerts"))
		require.Equal(t, http.StatusOK, get("oscar/arrivals"))
	}
}
