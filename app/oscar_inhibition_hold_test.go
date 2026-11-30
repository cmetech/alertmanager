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

type holdFixture struct {
	ih       *inhibit.Inhibitor
	parent   *alert.Alert
	now      time.Time
	ctx      context.Context
	bodies   chan []byte
	newAlert func(host, severity string) *alert.Alert
}

// newHoldFixture projects a critical parent under a managed rule
// critical => minor (equal: cluster) with a real observation sink.
func newHoldFixture(t *testing.T) *holdFixture {
	t.Helper()
	f := &holdFixture{now: time.Now(), ctx: eventrecorder.WithEventRecording(context.Background()), bodies: make(chan []byte, 16)}
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.bodies <- b
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(sink.Close)
	key := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(key, []byte(strings.Repeat("k", 32)), 0o600))
	cfg, err := eventrecorder.FixedObservationConfig(eventrecorder.Config{}, eventrecorder.ObservationOptions{Enabled: true, URL: sink.URL, KeyFile: key})
	require.NoError(t, err)
	rec := eventrecorder.NewRecorderFromConfig(cfg, "instance", nil, nil)
	t.Cleanup(func() { _ = rec.Close() })
	rec.SetObservationOptions(true, true)
	matcher := func(v string) common.Matchers {
		m, err := labels.NewMatcher(labels.MatchEqual, "severity", v)
		require.NoError(t, err)
		return common.Matchers{m}
	}
	rule := common.InhibitRule{Name: "oscar-inh-7-r1", SourceMatchers: matcher("critical"), TargetMatchers: matcher("minor"), Equal: []string{"cluster"}, ManagedOrigin: true}
	f.ih = inhibit.NewInhibitor(nil, []common.InhibitRule{rule}, promslog.NewNopLogger(), rec)
	f.newAlert = func(host, severity string) *alert.Alert {
		return alert.New(model.Alert{Labels: model.LabelSet{"host": model.LabelValue(host), "cluster": "one", "severity": model.LabelValue(severity)}, StartsAt: f.now.Add(-time.Minute), EndsAt: f.now.Add(time.Hour)}, f.now, false)
	}
	f.parent = f.newAlert("parent", "critical")
	f.ih.UpdateProjection(f.parent.Fingerprint(), f.parent)
	return f
}

// observations waits for exactly want observations and no extra one.
func (f *holdFixture) observations(t *testing.T, want int) []map[string]any {
	t.Helper()
	var got []map[string]any
	deadline := time.After(2 * time.Second)
	for len(got) < want {
		select {
		case b := <-f.bodies:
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
	case b := <-f.bodies:
		t.Fatalf("unexpected extra observation: %s", b)
	case <-time.After(300 * time.Millisecond):
	}
	return got
}

func fingerprints(o map[string]any) (string, string) {
	return o["source"].(map[string]any)["fingerprint"].(string), o["target"].(map[string]any)["fingerprint"].(string)
}

// A managed rule that holds a tracked child only through one of its native
// dispatch views must still produce one bounded observation, keyed by the
// provider fingerprint OSCAR History uses.
func TestNativeHoldRecordsBoundedObservationUnderProviderIdentity(t *testing.T) {
	f := newHoldFixture(t)
	ih, parent, now, ctx, newAlert := f.ih, f.parent, f.now, f.ctx, f.newAlert
	escalate := func(s *alert.Alert, severity string) *alert.Alert {
		p := restoredFixture(t, s)
		view, err := alert.BuildDispatchView(s, p.EpisodeRef, severity, p.SeverityRevision)
		require.NoError(t, err)
		return view.NotificationMember()
	}
	conf, err := config.Load("route:\n  receiver: base\nreceivers:\n- name: base\n")
	require.NoError(t, err)
	g := &actionGraph{routes: dispatch.NewRoute(conf.Route, nil), inhibitor: ih}
	observations := func(want int) []map[string]any { return f.observations(t, want) }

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

// A hold first caught by the final entry fence (for example a parent that
// arrived after planning) is recorded once; a context without event
// recording (the operator API) records nothing.
func TestNativeEntryFenceRecordsHold(t *testing.T) {
	f := newHoldFixture(t)
	a := newNativeActions(nil, nil, promslog.NewNopLogger())
	g := &actionGraph{inhibitor: f.ih, adapter: a}
	a.graph = g
	child := f.newAlert("child", "minor")
	enter := func(ctx context.Context) bool {
		return a.finalPublication(g, []*alert.Alert{child}, []ordinaryContact{{}}, map[*alert.Alert]bool{child: true}, entryTransition{ctx: ctx}, func() {})
	}
	require.False(t, enter(context.Background()))
	f.observations(t, 0)
	for range 3 {
		require.False(t, enter(f.ctx))
	}
	got := f.observations(t, 1)
	src, tgt := fingerprints(got[0])
	require.Equal(t, f.parent.Fingerprint().String(), src)
	require.Equal(t, child.Fingerprint().String(), tgt)
}
