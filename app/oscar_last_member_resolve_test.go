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

package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	v2 "github.com/prometheus/alertmanager/api/v2"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/dispatch"
	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/notify"
)

// OSC-544 AC-1/AC-2: a tracked member that joins a group already notified is
// delivered in a partial flush. The group log must record it as firing;
// otherwise, once a sibling's resolve is logged, the member's own later
// resolve looks never-notified and dedup drops it silently.
func TestOscarActionTrackedJoinerIsLoggedFiring(t *testing.T) {
	seen := make(chan string, 64)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data struct {
			Alerts []struct {
				Status string
				Labels map[string]string
			}
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&data))
		for _, a := range data.Alerts {
			select {
			case seen <- a.Status + ":" + a.Labels["host"]:
			default: // repeats beyond the buffer are not needed
			}
		}
	}))
	defer sink.Close()
	cfg, err := config.Load(fmt.Sprintf("route:\n  receiver: team\n  group_by: [alertname]\n  group_wait: 100ms\n  group_interval: 300ms\n  repeat_interval: 1h\nreceivers:\n- name: team\n  incidentio_configs:\n  - url: %s\n    send_resolved: true\n    alert_source_token: test\n", sink.URL))
	require.NoError(t, err)
	r := newTestReloader(t)
	t.Cleanup(func() { _ = r.stop() })
	a := newNativeActions(nil, nil, r.logger)
	a.version = 1
	r.actions = a
	j := &terminalFixtureJournal{state: "pending", projections: map[*alert.Alert]v2.EpisodeProjection{}}
	require.NoError(t, a.Bind(j))
	require.NoError(t, r.reload(cfg))
	wait := func(host string) {
		t.Helper()
		for {
			select {
			case h := <-seen:
				if h == host {
					return
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s not delivered", host)
			}
		}
	}

	now := time.Now()
	direct := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "Alarm", "host": "A"}, StartsAt: now, EndsAt: now.Add(time.Hour)}, now, false)
	require.NoError(t, r.alerts.Put(t.Context(), direct))
	wait("firing:A")

	joiner := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "Alarm", "host": "B", "severity": "major"}, StartsAt: now, EndsAt: now.Add(time.Hour)}, now, false)
	require.NoError(t, r.alerts.Put(t.Context(), joiner))
	stored, err := r.alerts.Get(joiner.Fingerprint())
	require.NoError(t, err)
	j.mu.Lock()
	j.projections[stored] = transportProjection(t, stored, "33333333-3333-4333-8333-000000000001", "firing")
	j.mu.Unlock()
	wait("firing:B")

	recv := &nflogpb.Receiver{GroupName: "team", Integration: "incidentio"}
	key := dispatch.GroupKeyForAlert(direct, dispatch.NewRoute(cfg.Route, nil))
	require.Eventually(t, func() bool {
		entries, err := r.notificationLog.Query(nflog.QGroupKey(key), nflog.QReceiver(recv))
		return err == nil && len(entries) == 1 && slices.Contains(entries[0].FiringAlerts, notify.HashAlert(stored))
	}, 3*time.Second, 20*time.Millisecond, "AC-2: the delivered tracked joiner is logged firing")

	// A resolves first, then the joiner resolves alone: its resolve must reach the receiver.
	end := time.Now()
	require.NoError(t, r.alerts.Put(t.Context(), alert.New(model.Alert{Labels: direct.Labels, StartsAt: now, EndsAt: end}, end, false)))
	wait("resolved:A")
	end = time.Now()
	j.mu.Lock()
	delete(j.projections, stored)
	// Project the resolved joiner as the same tracked episode the moment it is inspected.
	j.inspectSource = func(s *alert.Alert) error {
		if _, ok := j.projections[s]; !ok && s.Labels["host"] == "B" && s.Resolved() {
			j.projections[s] = transportProjection(t, s, "33333333-3333-4333-8333-000000000001", "resolved")
		}
		return nil
	}
	j.mu.Unlock()
	require.NoError(t, r.alerts.Put(t.Context(), alert.New(model.Alert{Labels: joiner.Labels, StartsAt: now, EndsAt: end}, end, false)))
	wait("resolved:B") // AC-1
}
