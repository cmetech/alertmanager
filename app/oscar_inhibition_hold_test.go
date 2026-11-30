// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/config"
	common "github.com/prometheus/alertmanager/config/common"
	"github.com/prometheus/alertmanager/dispatch"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/inhibit"
	"github.com/prometheus/alertmanager/pkg/labels"
)

// A managed rule that holds a tracked child only through one of its native
// dispatch views must still produce one bounded observation, keyed by the
// provider fingerprint OSCAR History uses.
func TestNativeHoldRecordsBoundedObservationUnderProviderIdentity(t *testing.T) {
	bodies := make(chan []byte, 16)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies <- b
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	key := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(key, []byte(strings.Repeat("k", 32)), 0o600))
	cfg, err := eventrecorder.FixedObservationConfig(eventrecorder.Config{}, eventrecorder.ObservationOptions{Enabled: true, URL: sink.URL, KeyFile: key})
	require.NoError(t, err)
	rec := eventrecorder.NewRecorderFromConfig(cfg, "instance", nil, nil)
	defer rec.Close()
	rec.SetObservationOptions(true, true)

	matcher := func(v string) common.Matchers {
		m, err := labels.NewMatcher(labels.MatchEqual, "severity", v)
		require.NoError(t, err)
		return common.Matchers{m}
	}
	rule := common.InhibitRule{Name: "oscar-inh-7-r1", SourceMatchers: matcher("critical"), TargetMatchers: matcher("minor"), Equal: []string{"cluster"}, ManagedOrigin: true}
	ih := inhibit.NewInhibitor(nil, []common.InhibitRule{rule}, promslog.NewNopLogger(), rec)
	now := time.Now()
	newAlert := func(host, severity string) *alert.Alert {
		return alert.New(model.Alert{Labels: model.LabelSet{"host": model.LabelValue(host), "cluster": "one", "severity": model.LabelValue(severity)}, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
	}
	parent := newAlert("parent", "critical")
	ih.UpdateProjection(parent.Fingerprint(), parent)
	escalate := func(s *alert.Alert, severity string) *alert.Alert {
		p := restoredFixture(t, s)
		view, err := alert.BuildDispatchView(s, p.EpisodeRef, severity, p.SeverityRevision)
		require.NoError(t, err)
		return view.NotificationMember()
	}

	conf, err := config.Load("route:\n  receiver: base\nreceivers:\n- name: base\n")
	require.NoError(t, err)
	g := &actionGraph{routes: dispatch.NewRoute(conf.Route, nil), inhibitor: ih}
	ctx := eventrecorder.WithEventRecording(context.Background())

	observations := func(want int) []map[string]any {
		var got []map[string]any
		deadline := time.After(2 * time.Second)
		for len(got) < want {
			select {
			case b := <-bodies:
				var batch []map[string]any
				require.NoError(t, json.Unmarshal(b, &batch))
				for _, e := range batch {
					got = append(got, e["data"].(map[string]any)["inhibitionMutedAlert"].(map[string]any)["observation"].(map[string]any))
				}
			case <-deadline:
				t.Fatalf("got %d observations, want %d", len(got), want)
			}
		}
		select {
		case b := <-bodies:
			t.Fatalf("unexpected extra observation: %s", b)
		case <-time.After(300 * time.Millisecond):
		}
		return got
	}
	fingerprints := func(o map[string]any) (string, string) {
		return o["source"].(map[string]any)["fingerprint"].(string), o["target"].(map[string]any)["fingerprint"].(string)
	}

	// The child's provider labels match the rule; its escalated view does not,
	// so the pipeline mute stage never sees the inhibition.
	child := newAlert("child", "minor")
	member := escalate(child, "major")
	require.False(t, ih.MutesAlert(ctx, member.NotificationCopy(now)))
	for range 3 { // repeated native scans of the same held child
		contacts, err := g.matchContacts(ctx, child, member, []*alert.Alert{child, member}, nil)
		require.NoError(t, err)
		require.Empty(t, contacts)
	}
	got := observations(1)
	src, tgt := fingerprints(got[0])
	require.Equal(t, parent.Fingerprint().String(), src)
	require.Equal(t, child.Fingerprint().String(), tgt)
	require.Equal(t, "managed", got[0]["ruleOrigin"])

	// An escalated member that matches the rule is recorded by the mute stage
	// under its provider fingerprint, not the effective-label fingerprint.
	other := newAlert("other", "info")
	escalated := escalate(other, "minor")
	require.NotEqual(t, other.Fingerprint(), escalated.Fingerprint())
	require.True(t, ih.MutesAlert(ctx, escalated.NotificationCopy(now)))
	got = observations(1)
	_, tgt = fingerprints(got[0])
	require.Equal(t, other.Fingerprint().String(), tgt)
}
