// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	v2 "github.com/prometheus/alertmanager/api/v2"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/notify"
)

var errReconcile = errors.New("ACTION_RECONCILIATION_REQUIRED")

// heldNative runs the resident recovery worker on a real graph. Classification
// fails for every source while stuck reports true for it.
type heldNative struct {
	t       *testing.T
	reg     *prometheus.Registry
	actions *nativeActions
	j       *recoveryFixture
}

func startHeldNative(t *testing.T, stuck func(*alert.Alert) bool) *heldNative {
	t.Helper()
	r := newTestReloader(t)
	t.Cleanup(func() { _ = r.stop() })
	h := &heldNative{t: t, reg: prometheus.NewRegistry()}
	h.j = &recoveryFixture{classify: func(_ context.Context, _ uint64, s *alert.Alert) (*v2.EpisodeProjection, error) {
		if stuck(s) {
			return nil, errReconcile
		}
		return nil, nil
	}}
	h.actions = newNativeActions(nil, nil, r.logger)
	registerLedgerMetrics(h.reg, h.actions)
	r.actions = h.actions
	require.NoError(t, h.actions.Bind(h.j))
	cfg, err := config.Load("route:\n  receiver: team\n  group_wait: 1h\nreceivers:\n- name: team\n  webhook_configs:\n  - url: http://127.0.0.1:1/never\n")
	require.NoError(t, err)
	require.NoError(t, r.reload(cfg))
	h.j.epoch.Store(1)
	require.Eventually(t, func() bool { return h.actions.Version() == 1 }, 10*time.Second, time.Millisecond)
	return h
}

func heldSource(name string) *alert.Alert {
	now := time.Now()
	return alert.New(model.Alert{Labels: model.LabelSet{"alertname": model.LabelValue(name)}, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
}

func (h *heldNative) resident(s *alert.Alert) *actionResident {
	h.actions.mu.RLock()
	defer h.actions.mu.RUnlock()
	return h.actions.residents[residentKey(s.ActionOwner(), s)]
}

// backdate moves the start of s's hold into the past.
func (h *heldNative) backdate(s *alert.Alert, age time.Duration) {
	h.actions.mu.Lock()
	defer h.actions.mu.Unlock()
	r := h.actions.residents[residentKey(s.ActionOwner(), s)]
	require.False(h.t, r.heldSince.IsZero(), "the resident is held")
	r.heldSince = time.Now().Add(-age)
}

func (h *heldNative) installed(s *alert.Alert) func() bool {
	return func() bool { return h.actions.ReadView(s) != nil }
}

// TestOscarReconciliationHoldAC1Metrics: a failed classification holds the
// alert (gauge) and counts the decision by reason; installing it releases it.
func TestOscarReconciliationHoldAC1Metrics(t *testing.T) {
	stuck := heldSource("Stuck")
	var clear atomic.Bool
	h := startHeldNative(t, func(s *alert.Alert) bool { return s == stuck && !clear.Load() })
	h.actions.ObserveSource("", stuck, false, true)
	require.Eventually(t, func() bool {
		return gaugeValue(t, h.reg, "alertmanager_oscar_native_reconciliation_held") == 1
	}, 5*time.Second, time.Millisecond)
	require.GreaterOrEqual(t, testutil.ToFloat64(h.actions.ledgerMetrics.holds.WithLabelValues("ACTION_RECONCILIATION_REQUIRED")), 1.0)
	require.Equal(t, 1, testutil.CollectAndCount(h.actions.ledgerMetrics.holds), "one reason label only")
	clear.Store(true)
	require.Eventually(t, h.installed(stuck), 5*time.Second, time.Millisecond)
	require.Zero(t, gaugeValue(t, h.reg, "alertmanager_oscar_native_reconciliation_held"))
	require.True(t, h.resident(stuck).heldSince.IsZero())
}

// TestOscarReconciliationHoldAC3Backoff: the first retry follows after 1 s, later
// retries after the hold's age (doubling), never more than 30 s apart.
func TestOscarReconciliationHoldAC3Backoff(t *testing.T) {
	a := newNativeActions(nil, nil, slog.New(slog.DiscardHandler))
	g := &actionGraph{}
	r := &actionResident{source: heldSource("Backoff")}
	retry := func() time.Duration {
		a.mu.Lock()
		defer a.mu.Unlock()
		before := time.Now()
		a.retryLocked(g, r, errReconcile)
		return r.retry.Sub(before)
	}
	require.InDelta(t, time.Second, retry(), float64(50*time.Millisecond), "the first retry is not delayed")
	require.Equal(t, 1, a.held)
	require.Len(t, g.queued, 1)
	for _, c := range []struct{ age, want time.Duration }{
		{time.Second, time.Second}, {2 * time.Second, 2 * time.Second}, {4 * time.Second, 4 * time.Second},
		{16 * time.Second, 16 * time.Second}, {31 * time.Second, 30 * time.Second}, {time.Hour, 30 * time.Second},
	} {
		r.heldSince = time.Now().Add(-c.age)
		require.InDelta(t, c.want, retry(), float64(50*time.Millisecond), "age %s", c.age)
	}
	require.Equal(t, 1, a.held, "a held alert is counted once")
}

// TestOscarReconciliationHoldAC3QueueAndRecovery: a backed-off alert delays
// neither other alerts nor its own re-send.
func TestOscarReconciliationHoldAC3QueueAndRecovery(t *testing.T) {
	stuck := heldSource("Stuck")
	var clear atomic.Bool
	h := startHeldNative(t, func(s *alert.Alert) bool { return s.Labels["alertname"] == "Stuck" && !clear.Load() })
	h.actions.ObserveSource("", stuck, false, true)
	require.Eventually(t, func() bool { r := h.resident(stuck); return r != nil && !r.heldSince.IsZero() }, 5*time.Second, time.Millisecond)
	h.backdate(stuck, time.Hour)
	require.Eventually(t, func() bool {
		h.actions.mu.RLock()
		defer h.actions.mu.RUnlock()
		return time.Until(h.actions.residents[residentKey("", stuck)].retry) > 20*time.Second
	}, 5*time.Second, time.Millisecond, "the stuck alert backs off to 30 s")

	fresh := heldSource("Fresh")
	h.actions.ObserveSource("", fresh, false, true)
	require.Eventually(t, h.installed(fresh), 2*time.Second, time.Millisecond, "a backed-off alert does not delay the queue")

	clear.Store(true)
	resent := heldSource("Stuck")
	h.actions.ObserveSource("", resent, false, true)
	require.Eventually(t, h.installed(resent), 2*time.Second, time.Millisecond, "a re-send is classified at once")
	require.Zero(t, gaugeValue(t, h.reg, "alertmanager_oscar_native_reconciliation_held"))
}

// TestOscarReconciliationHoldAC2Warn: one WARN per alert per 10 minutes once it
// has been held for more than 5 minutes, with fingerprint, reason and age.
func TestOscarReconciliationHoldAC2Warn(t *testing.T) {
	var logs bytes.Buffer
	a := newNativeActions(nil, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	g := &actionGraph{}
	s := heldSource("Warn")
	r := &actionResident{source: s}
	fail := func(age time.Duration, err error) []map[string]any {
		a.mu.Lock()
		defer a.mu.Unlock()
		logs.Reset()
		r.heldSince = time.Now().Add(-age)
		a.retryLocked(g, r, err)
		var out []map[string]any
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			if line != "" {
				var e map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &e))
				out = append(out, e)
			}
		}
		return out
	}
	require.Empty(t, fail(4*time.Minute, errReconcile), "no warning within 5 minutes")
	warned := fail(6*time.Minute, errReconcile)
	require.Len(t, warned, 1)
	require.Equal(t, "WARN", warned[0]["level"])
	require.Equal(t, s.Fingerprint().String(), warned[0]["fingerprint"])
	require.Equal(t, "ACTION_RECONCILIATION_REQUIRED", warned[0]["reason"])
	require.Contains(t, warned[0]["age"], "6m")
	require.Empty(t, fail(15*time.Minute, errReconcile), "at most one warning per 10 minutes")
	r.warned = time.Now().Add(-10 * time.Minute)
	again := fail(16*time.Minute, context.DeadlineExceeded)
	require.Len(t, again, 1)
	require.Equal(t, "TIMEOUT", again[0]["reason"], "the reason label stays bounded")
}

// TestOscarReconciliationHoldAC4BriefHoldIsQuiet: a flush hold of an alert held
// for less than one group interval logs at debug level; a longer one at error.
func TestOscarReconciliationHoldAC4BriefHoldIsQuiet(t *testing.T) {
	stuck := heldSource("Stuck")
	h := startHeldNative(t, func(s *alert.Alert) bool { return s == stuck })
	h.actions.ObserveSource("", stuck, false, true)
	require.Eventually(t, func() bool { r := h.resident(stuck); return r != nil && !r.heldSince.IsZero() }, 5*time.Second, time.Millisecond)
	g := h.actions.snapshot()
	flush := func(s *alert.Alert) error {
		m := s.NotificationCopy(time.Now())
		ctx := notify.WithGroupInterval(g.dispatcher.SelectedContext(t.Context(), g.routes, m), time.Minute)
		_, err := h.actions.prepare(ctx, g, "team", "webhook", 0, []*alert.Alert{m}, func([]*alert.Alert) bool { return true })
		return err
	}
	err := flush(stuck)
	require.ErrorIs(t, err, actionHeld)
	require.Equal(t, "ACTION_RECONCILIATION_REQUIRED", err.Error())
	require.Equal(t, slog.LevelDebug, notify.FailureLevel(t.Context(), err), "a hold younger than one group interval")
	h.backdate(stuck, 2*time.Minute)
	require.Equal(t, slog.LevelError, notify.FailureLevel(t.Context(), flush(stuck)), "a hold older than one group interval")

	// A re-send installed while the group still holds the previous member.
	routine := heldSource("Routine")
	h.actions.ObserveSource("", routine, false, true)
	require.Eventually(t, h.installed(routine), 5*time.Second, time.Millisecond)
	h.actions.ObserveSource("", heldSource("Routine"), false, false)
	err = flush(routine)
	require.ErrorIs(t, err, actionHeld)
	require.Equal(t, slog.LevelDebug, notify.FailureLevel(t.Context(), err), "a stale member of a re-sent alert")
}
