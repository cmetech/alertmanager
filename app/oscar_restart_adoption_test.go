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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/provider/mem"
)

const restartEpisodeID = "44444444-4444-4444-8444-444444444444"

// restartedNative is a fresh native process (nothing resident) whose journal
// still holds the firing episode the previous process opened at start.
type restartedNative struct {
	t           *testing.T
	instance    *App
	provider    *mem.Alerts
	actions     *nativeActions
	labels      model.LabelSet
	fp          string
	start       time.Time
	hold        atomic.Bool // Boot recovery stays incomplete while set.
	acquired    atomic.Bool
	mu          sync.Mutex
	row         map[string]any
	states      []any // Each project-episode write's state, in order.
	seqs        []any // Each write's lifecycle; a repeated closure rewrites its own.
	sourceReads int
}

func startRestartedNative(t *testing.T, hold bool) *restartedNative {
	t.Helper()
	const (
		rowID    = "33333333-3333-4333-8333-333333333333"
		storeKey = "jjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjj"
	)
	n := &restartedNative{t: t, labels: model.LabelSet{"alertname": "ReproX", "severity": "major"}}
	n.fp = n.labels.Fingerprint().String()
	n.start = time.Now().Add(-10 * time.Minute).Truncate(time.Second).Add(123456 * time.Microsecond).UTC()
	n.hold.Store(hold)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if r.Header.Get("Authorization") != "Bearer "+storeKey {
			w.WriteHeader(http.StatusServiceUnavailable) // Notifications are not part of this test.
			return
		}
		var cmd map[string]any
		if err := json.Unmarshal(raw, &cmd); err != nil {
			w.WriteHeader(400)
			return
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		var response any = []any{}
		switch filepath.Base(r.URL.Path) {
		case "acquire-authority", "renew-authority":
			if n.row == nil {
				start := n.start.Format(time.RFC3339Nano)
				n.row = map[string]any{
					"id":             rowID,
					"episode_ref":    map[string]any{"authority_id": cmd["authority_id"], "episode_id": restartEpisodeID, "generation": 1, "variant_revision": 1},
					"native_variant": map[string]any{"fingerprint": n.fp, "starts_at": start},
					"lifecycle_seq":  1, "active_since": start, "state": "firing", "source_severity": "major", "managed_owner": nil,
					"floor": "", "severity_revision": 0,
				}
			}
			n.acquired.Store(true)
			response = map[string]any{"protocol": "native-action-store-v1", "terminal_observations": 2, "recovery_selectors": 1, "ordinary_cohort": 2, "recipient_binding": 2, "recipient_key": strings.Repeat("a", 64), "native_delivery_receipts": 1, "authority_id": cmd["authority_id"], "owner_id": cmd["owner_id"], "epoch": 1, "expires_at": time.Now().UTC().Add(30 * time.Second), "renew_seconds": 10}
		case "recover":
			switch cmd["projection"] {
			case "episodes":
				if n.row["state"] == "firing" && cmd["after_id"] == nil {
					response = []any{n.row}
				}
			case "membership":
				if n.hold.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if cmd["after_key"] == nil {
					response = []any{n.fp}
				}
			case "source":
				n.sourceReads++
				if n.row["state"] == "firing" && cmd["fingerprint"] == n.fp {
					response = []any{n.row}
				}
			case "terminal":
				v := cmd["native_variant"].(map[string]any)
				if n.row["state"] == "resolved" && v["fingerprint"] == n.fp && v["starts_at"] == n.row["native_variant"].(map[string]any)["starts_at"] {
					response = []any{n.row}
				}
			case "episode":
				response = nil
				if cmd["episode_id"] == restartEpisodeID {
					response = n.row
				}
			}
		case "project-episode":
			u := cmd["update"].(map[string]any)
			if u["episode_ref"].(map[string]any)["episode_id"] != restartEpisodeID {
				t.Errorf("an ordinary re-send opened a new episode: %v", u)
				w.WriteHeader(409)
				return
			}
			u["id"], u["floor"], u["severity_revision"] = rowID, "", 0
			n.row = u
			n.states = append(n.states, u["state"])
			n.seqs = append(n.seqs, u["lifecycle_seq"])
			response = u
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}))
	t.Cleanup(server.Close)
	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}

	opts := testOptions(t)
	opts.DispatchStartDelay = 0
	write := func(name, value string) string {
		path := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.WriteFile(path, []byte(value), 0o600))
		return path
	}
	opts.ConversionCallbackKey = []byte(strings.Repeat("c", 32))
	opts.ActionOwner.Enabled = true
	opts.ActionOwner.Scheme = "http"
	opts.ActionOwner.StoreKeyFile = write("store", storeKey)
	opts.ActionOwner.OperatorKeyFile = write("operator", strings.Repeat("o", 32))
	opts.ActionOwner.PolicyKeyFile = write("policy", strings.Repeat("p", 32))
	opts.ProbeHandler = func(p *mem.Alerts) http.Handler { n.provider = p; return http.NotFoundHandler() }
	n.actions = newNativeActions(func(owner, fp string, visit func(*alert.Alert)) {
		n.provider.ReadActionSource(owner, fp, visit)
	}, opts.ConversionCallbackKey, opts.Logger)
	opts.ActionOwner.Dispatch = n.actions
	require.NoError(t, os.WriteFile(opts.ConfigFile, []byte("route:\n  receiver: team\n  group_wait: 1h\nreceivers:\n- name: team\n  webhook_configs:\n  - url: http://direct.example/direct\n    send_resolved: true\n"), 0o600))
	var err error
	n.instance, err = newWithActionDialer(opts, dial)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.instance.Stop(context.Background()) })
	require.NoError(t, n.instance.Start())
	require.Eventually(t, n.acquired.Load, 15*time.Second, 10*time.Millisecond)
	return n
}

// post sends one ordinary, unsigned alert as the trap/webhook/SMTP receivers do.
func (n *restartedNative) post(start, end time.Time) {
	n.t.Helper()
	ends := ""
	if !end.IsZero() {
		ends = fmt.Sprintf(`,"endsAt":%q`, end.Format(time.RFC3339Nano))
	}
	body := fmt.Sprintf(`[{"labels":{"alertname":"ReproX","severity":"major"},"startsAt":%q%s}]`, start.Format(time.RFC3339Nano), ends)
	res, err := http.Post("http://"+n.instance.Addr()+"/api/v2/alerts", "application/json", bytes.NewBufferString(body))
	require.NoError(n.t, err)
	res.Body.Close()
	require.Equal(n.t, http.StatusOK, res.StatusCode)
}

// visible waits until the API lists the alert, then checks its start.
func (n *restartedNative) visible(start time.Time) {
	n.t.Helper()
	listed := func() bool {
		res, err := http.Get("http://" + n.instance.Addr() + "/api/v2/alerts")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		var alerts []struct{ Fingerprint string }
		if json.NewDecoder(res.Body).Decode(&alerts) != nil {
			return false
		}
		for _, a := range alerts {
			if a.Fingerprint == n.fp {
				return true
			}
		}
		return false
	}
	require.Eventually(n.t, listed, 30*time.Second, 50*time.Millisecond, "the alert must be visible, not held")
	resident, err := n.provider.Get(n.labels.Fingerprint())
	require.NoError(n.t, err)
	require.True(n.t, resident.StartsAt.Equal(start), "member start %s, want %s", resident.StartsAt, start)
	require.NotNil(n.t, n.actions.ReadView(resident))
}

// resolved waits for the journal row to close and checks it closed once.
func (n *restartedNative) resolved() {
	n.t.Helper()
	require.Eventually(n.t, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.row["state"] == "resolved"
	}, 30*time.Second, 50*time.Millisecond, "the clear must resolve the journal episode")
	n.mu.Lock()
	defer n.mu.Unlock()
	require.Equal(n.t, restartEpisodeID, n.row["episode_ref"].(map[string]any)["episode_id"])
	require.EqualValues(n.t, 1, n.row["episode_ref"].(map[string]any)["generation"])
	closure := map[any]bool{}
	for i, state := range n.states {
		if state == "resolved" {
			closure[n.seqs[i]] = true
		}
	}
	require.Len(n.t, closure, 1, "the episode closed at exactly one lifecycle")
	require.Contains(n.t, closure, n.row["lifecycle_seq"])
}

// AC-1, AC-2: one re-send after recovery with the report's own time, then the
// receivers' start=end clear.
func TestOscarActionRestartResendThroughApp(t *testing.T) {
	n := startRestartedNative(t, false)
	require.Eventually(t, func() bool { return n.actions.Version() == 1 }, 15*time.Second, 10*time.Millisecond)
	n.post(n.start.Add(30*time.Second), time.Time{})
	n.visible(n.start)
	n.mu.Lock()
	reads := n.sourceReads
	n.mu.Unlock()
	time.Sleep(3 * time.Second)
	n.mu.Lock()
	require.LessOrEqual(t, n.sourceReads-reads, 2, "no per-second reconciliation loop")
	// The adopted copy's hand-off drain writes one firing lifecycle edge, as an exact re-send does.
	require.Equal(t, []any{"firing"}, n.states)
	n.mu.Unlock()
	clear := time.Now().UTC()
	n.post(clear, clear)
	n.resolved()
	// A second receiver's later start=end clear repeats the closure only.
	again := time.Now().UTC()
	n.post(again, again)
	time.Sleep(2 * time.Second)
	n.resolved()
}

// AC-1, AC-2: repeated reports while boot recovery is incomplete reach the
// episode through a hand-off; the clear then carries the millisecond start
// read back from the API or History.
func TestOscarActionRestartResendsDuringRecoveryThroughApp(t *testing.T) {
	n := startRestartedNative(t, true)
	n.post(n.start.Add(30*time.Second), time.Time{})
	n.post(n.start.Add(90*time.Second), time.Time{})
	n.hold.Store(false)
	n.visible(n.start)
	n.post(n.start.Truncate(time.Millisecond), time.Now().UTC())
	n.resolved()
}

// The problem cleared and re-fired while recovery was incomplete: native saw
// the clear, so the open episode closes and the re-fire is its next generation.
func TestOscarActionRestartFlapDuringRecoveryThroughApp(t *testing.T) {
	n := startRestartedNative(t, true)
	first := n.start.Add(30 * time.Second)
	n.post(first, time.Time{})
	cleared := time.Now().Add(-time.Minute).UTC()
	n.post(first, cleared)
	refired := time.Now().Add(-30 * time.Second).UTC()
	n.post(refired, time.Time{})
	n.hold.Store(false)
	n.visible(refired)
	n.mu.Lock()
	defer n.mu.Unlock()
	require.Equal(t, []any{"resolved", "firing"}, n.states[len(n.states)-2:], "the open episode closed before the re-fire")
	require.Equal(t, "firing", n.row["state"])
	require.EqualValues(t, 2, n.row["episode_ref"].(map[string]any)["generation"])
	require.Equal(t, refired.Format(time.RFC3339Nano), n.row["native_variant"].(map[string]any)["starts_at"])
}
