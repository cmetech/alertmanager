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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/prometheus/alertmanager/alert"
	v2 "github.com/prometheus/alertmanager/api/v2"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/silence"
	"github.com/prometheus/alertmanager/silence/silencepb"
)

// An alarm that ends and returns between two group notifications is sent with the next one, once.
func TestReturnedAlarmIsSentWithTheNextGroupNotification(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"actions off", "actions on, not in the journal", "actions on, tracked", "a new configuration before the notification", "silenced when it returns"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var mtx sync.Mutex
			var bodies []string
			calls := func() []string { mtx.Lock(); defer mtx.Unlock(); return append([]string(nil), bodies...) }
			sink := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				var body json.RawMessage
				_ = json.NewDecoder(r.Body).Decode(&body)
				mtx.Lock()
				defer mtx.Unlock()
				bodies = append(bodies, string(body))
			}))
			defer sink.Close()
			cfg, err := config.Load(fmt.Sprintf("route:\n  receiver: default\n  group_by: [alertname, severity]\n  group_wait: 1s\n  group_interval: 3s\n  repeat_interval: 4h\nreceivers:\n- name: default\n  incidentio_configs:\n  - url: %s\n    send_resolved: true\n    alert_source_token: test\n", sink.URL))
			require.NoError(t, err)
			r := newTestReloader(t)
			t.Cleanup(func() { _ = r.stop() })
			j := &terminalFixtureJournal{state: "pending", projections: map[*alert.Alert]v2.EpisodeProjection{}}
			if strings.HasPrefix(mode, "actions on") {
				a := newNativeActions(nil, nil, r.logger)
				a.version = 1
				r.actions = a
				require.NoError(t, a.Bind(j))
			}
			put := func(start, end time.Time, id int) {
				s := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "Alarm", "severity": "major"}, StartsAt: start, EndsAt: end}, time.Now(), false)
				j.mu.Lock()
				defer j.mu.Unlock()
				require.NoError(t, r.alerts.Put(t.Context(), s))
				s, err := r.alerts.Get(s.Fingerprint())
				require.NoError(t, err)
				if mode == "actions on, tracked" && !s.Resolved() {
					j.projections[s] = transportProjection(t, s, fmt.Sprintf("22222222-2222-4222-8222-%012d", id), "firing")
					if id > 1 {
						j.covered = fmt.Sprintf("22222222-2222-4222-8222-%012d", 1)
					}
				}
			}
			silences, err := silence.New(silence.Options{Metrics: prometheus.NewRegistry(), Logger: r.logger})
			require.NoError(t, err)
			r.silencer = silence.NewSilencer(silences, r.logger, eventrecorder.NopRecorder())
			begin := time.Now()
			put(begin, begin.Add(time.Hour), 1)
			require.NoError(t, r.reload(cfg))
			require.Eventually(t, func() bool { return len(calls()) == 1 }, 5*time.Second, 10*time.Millisecond)
			put(begin, time.Now(), 1)
			time.Sleep(time.Second)
			sil := &silencepb.Silence{
				MatcherSets: []*silencepb.MatcherSet{{Matchers: []*silencepb.Matcher{{Name: "alertname", Pattern: "Alarm"}}}},
				StartsAt:    timestamppb.Now(), EndsAt: timestamppb.New(time.Now().Add(time.Hour)),
			}
			if mode == "silenced when it returns" {
				require.NoError(t, silences.Set(t.Context(), sil))
			}
			put(time.Now(), time.Now().Add(time.Hour), 2)
			if mode == "silenced when it returns" {
				require.Never(t, func() bool { return len(calls()) > 1 }, 4*time.Second, 50*time.Millisecond)
				require.NoError(t, silences.Expire(t.Context(), sil.Id))
			}
			if mode == "a new configuration before the notification" {
				require.NoError(t, r.reload(cfg))
			}
			require.Eventually(t, func() bool { return len(calls()) == 2 }, 5*time.Second, 10*time.Millisecond)
			require.Contains(t, calls()[1], "firing")
			j.mu.Lock()
			j.covered = "22222222-2222-4222-8222-000000000002" // OSCAR has admitted the new occurrence.
			j.mu.Unlock()
			require.Never(t, func() bool { return len(calls()) > 2 }, 7*time.Second, 50*time.Millisecond)
		})
	}
}
