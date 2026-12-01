// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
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

func startHeldNative(t *testing.T, stuck func(*alert.Alert) bool, logger *slog.Logger) *heldNative {
	t.Helper()
	r := newTestReloader(t)
	t.Cleanup(func() { _ = r.stop() })
	h := &heldNative{t: t, reg: prometheus.NewRegistry()}
	h.j = &recoveryFixture{candidate: func(*alert.Alert) bool { return true }, classify: func(_ context.Context, _ uint64, s *alert.Alert) (*v2.EpisodeProjection, error) {
		if stuck(s) {
			return nil, errReconcile
		}
		return nil, nil
	}}
	if logger == nil {
		logger = r.logger
	}
	h.actions = newNativeActions(nil, nil, logger)
	registerLedgerMetrics(h.reg, h.actions)
	r.actions = h.actions
	require.NoError(t, h.actions.Bind(h.j))
	cfg, err := config.Load("route:\n  receiver: team\n  group_wait: 1h\nreceivers:\n- name: team\n  webhook_configs:\n  - url: http://127.0.0.1:1/never\ninhibit_rules:\n- source_matchers: ['alertname=Src']\n  target_matchers: ['alertname=Tgt']\n")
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

// held reads whether s's resident is held for reconciliation, and its next retry.
func (h *heldNative) held(s *alert.Alert) (bool, time.Time) {
	h.actions.mu.RLock()
	defer h.actions.mu.RUnlock()
	r := h.actions.residents[residentKey(s.ActionOwner(), s)]
	if r == nil {
		return false, time.Time{}
	}
	return !r.heldSince.IsZero(), r.retry
}

func (h *heldNative) isHeld(s *alert.Alert) func() bool {
	return func() bool { held, _ := h.held(s); return held }
}

func (h *heldNative) gauge() float64 {
	return gaugeValue(h.t, h.reg, "alertmanager_oscar_native_reconciliation_held")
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
	h := startHeldNative(t, func(s *alert.Alert) bool { return s.Labels["alertname"] == "Stuck" && !clear.Load() }, nil)
	h.actions.ObserveSource("", stuck, false, true)
	require.Eventually(t, func() bool { return h.gauge() == 1 }, 5*time.Second, time.Millisecond)
	require.GreaterOrEqual(t, testutil.ToFloat64(h.actions.ledgerMetrics.holds.WithLabelValues("ACTION_RECONCILIATION_REQUIRED")), 1.0)
	require.Equal(t, 1, testutil.CollectAndCount(h.actions.ledgerMetrics.holds), "one reason label only")
	clear.Store(true)
	require.Eventually(t, h.installed(stuck), 5*time.Second, time.Millisecond)
	require.Zero(t, h.gauge())
	require.False(t, h.isHeld(stuck)())

	// The gauge also drops when a held alert is removed or re-sent untracked.
	clear.Store(false)
	again := heldSource("Stuck")
	h.actions.ObserveSource("", again, false, true)
	require.Eventually(t, func() bool { return h.gauge() == 1 }, 5*time.Second, time.Millisecond)
	h.actions.ObserveSource("", again, true, false)
	require.Zero(t, h.gauge(), "removed")
	other := heldSource("Stuck")
	h.actions.ObserveSource("", other, false, true)
	require.Eventually(t, func() bool { return h.gauge() == 1 }, 5*time.Second, time.Millisecond)
	h.actions.ObserveSource("", heldSource("Stuck"), false, false)
	require.Zero(t, h.gauge(), "re-sent untracked")
}

// TestOscarReconciliationHoldAC3Backoff: retries back off exponentially from
// 1 s (the first retry is not delayed) to at most 30 s.
func TestOscarReconciliationHoldAC3Backoff(t *testing.T) {
	a := newNativeActions(nil, nil, slog.New(slog.DiscardHandler))
	g := &actionGraph{}
	r := &actionResident{source: heldSource("Backoff")}
	for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		a.mu.Lock()
		before := time.Now()
		a.retryLocked(g, r, errReconcile)
		got := r.retry.Sub(before)
		a.mu.Unlock()
		require.InDelta(t, want, got, float64(50*time.Millisecond))
	}
	require.Len(t, a.held, 1, "a held alert is counted once")
	require.Len(t, g.queued, 1)
	a.mu.Lock()
	a.releaseLocked(r)
	a.mu.Unlock()
	require.Empty(t, a.held)
	require.Zero(t, r.backoff, "the next hold starts at 1 s again")
}

// TestOscarReconciliationHoldAC3QueueAndRecovery: a backed-off alert delays
// neither other alerts nor its own re-send.
func TestOscarReconciliationHoldAC3QueueAndRecovery(t *testing.T) {
	stuck := heldSource("Stuck")
	var clear atomic.Bool
	h := startHeldNative(t, func(s *alert.Alert) bool { return s.Labels["alertname"] == "Stuck" && !clear.Load() }, nil)
	h.actions.ObserveSource("", stuck, false, true)
	require.Eventually(t, h.isHeld(stuck), 5*time.Second, time.Millisecond)
	h.actions.mu.Lock()
	h.actions.residents[residentKey("", stuck)].backoff = 16 * time.Second
	h.actions.mu.Unlock()
	require.Eventually(t, func() bool { _, retry := h.held(stuck); return time.Until(retry) > 20*time.Second }, 5*time.Second, time.Millisecond, "the stuck alert backs off to 30 s")

	fresh := heldSource("Fresh")
	h.actions.ObserveSource("", fresh, false, true)
	require.Eventually(t, h.installed(fresh), 2*time.Second, time.Millisecond, "a backed-off alert does not delay the queue")

	clear.Store(true)
	resent := heldSource("Stuck")
	h.actions.ObserveSource("", resent, false, true)
	require.Eventually(t, h.installed(resent), 2*time.Second, time.Millisecond, "a re-send is classified at once")
	require.Zero(t, h.gauge())
}

// TestOscarReconciliationHoldAC3Rescan: more held alerts than the 256-entry
// queue keep their backoff through rescans.
func TestOscarReconciliationHoldAC3Rescan(t *testing.T) {
	var calls atomic.Int64
	h := startHeldNative(t, func(s *alert.Alert) bool { calls.Add(1); return true }, nil)
	sources := make([]*alert.Alert, 300)
	for i := range sources {
		sources[i] = heldSource(fmt.Sprintf("Stuck%03d", i))
		h.actions.ObserveSource("", sources[i], false, true)
	}
	require.Eventually(t, func() bool { return h.gauge() == 300 }, 10*time.Second, time.Millisecond)
	h.actions.mu.Lock()
	for _, s := range sources {
		r := h.actions.residents[residentKey("", s)]
		r.backoff, r.retry = 30*time.Second, time.Now().Add(30*time.Second)
	}
	h.actions.mu.Unlock()
	before := calls.Load()
	time.Sleep(2 * time.Second)
	require.LessOrEqual(t, calls.Load()-before, int64(10), "backed-off alerts are not reclassified by rescans")
}

// TestOscarReconciliationHoldAC3NewEpoch: a new lease epoch classifies held
// alerts at once instead of waiting out their backoff.
func TestOscarReconciliationHoldAC3NewEpoch(t *testing.T) {
	stuck := heldSource("Stuck")
	var clear atomic.Bool
	h := startHeldNative(t, func(s *alert.Alert) bool { return s == stuck && !clear.Load() }, nil)
	h.actions.ObserveSource("", stuck, false, true)
	require.Eventually(t, h.isHeld(stuck), 5*time.Second, time.Millisecond)
	h.actions.mu.Lock()
	r := h.actions.residents[residentKey("", stuck)]
	r.backoff, r.retry = 30*time.Second, time.Now().Add(30*time.Second)
	h.actions.mu.Unlock()
	clear.Store(true)
	h.j.epoch.Store(2)
	require.Eventually(t, h.installed(stuck), 3*time.Second, time.Millisecond)
	require.Zero(t, h.gauge())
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
		for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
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

// lockedBuffer collects log output written by the test and the recovery worker.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) count(s string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), s)
}

func (h *heldNative) flush(s *alert.Alert) error {
	g := h.actions.snapshot()
	m := s.NotificationCopy(time.Now())
	ctx := notify.WithGroupInterval(g.dispatcher.SelectedContext(h.t.Context(), g.routes, m), time.Minute)
	_, err := h.actions.prepare(ctx, g, "team", "webhook", 0, []*alert.Alert{m}, func([]*alert.Alert) bool { return true })
	return err
}

// warnings counts the hold WARN lines for s.
func warnings(logs *lockedBuffer, s *alert.Alert) int {
	return logs.count(`"level":"WARN","msg":"Native alert held for reconciliation","fingerprint":"` + s.Fingerprint().String())
}

// flushesAtDebug flushes s n times and requires each failure to be a hold
// logged at debug level.
func (h *heldNative) flushesAtDebug(s *alert.Alert, n int) {
	for range n {
		err := h.flush(s)
		require.ErrorIs(h.t, err, actionHeld)
		require.EqualError(h.t, err, "ACTION_RECONCILIATION_REQUIRED")
		require.Equal(h.t, slog.LevelDebug, notify.FailureLevel(h.t.Context(), err), "no per-flush error line")
	}
}

// TestOscarReconciliationHoldAC4StuckAlertLogsOnlyWarn: however long a re-sent
// alert stays unclassified, the flushes of its group copy fail at debug level.
// The per-alert WARN, at most one per 10 minutes after 5 minutes, is the only
// operator line.
func TestOscarReconciliationHoldAC4StuckAlertLogsOnlyWarn(t *testing.T) {
	var logs lockedBuffer
	var failing atomic.Bool
	h := startHeldNative(t, func(s *alert.Alert) bool { return s.Labels["alertname"] == "Stuck" && failing.Load() }, slog.New(slog.NewJSONHandler(&logs, nil)))
	routed := heldSource("Stuck")
	h.actions.ObserveSource("", routed, false, true)
	require.Eventually(t, h.installed(routed), 5*time.Second, time.Millisecond)
	failing.Store(true)
	h.actions.ObserveSource("", heldSource("Stuck"), false, true) // The re-send stays unclassified.
	require.Eventually(t, h.isHeld(routed), 5*time.Second, time.Millisecond)
	h.flushesAtDebug(routed, 20)
	require.Zero(t, warnings(&logs, routed), "no warning within 5 minutes")
	h.backdate(routed, 6*time.Minute)
	h.flushesAtDebug(routed, 50)
	require.Equal(t, 1, warnings(&logs, routed), "one warning per 10 minutes")
	h.actions.mu.Lock()
	h.actions.residents[residentKey("", routed)].warned = time.Now().Add(-10 * time.Minute)
	h.actions.mu.Unlock()
	h.flushesAtDebug(routed, 50)
	require.Equal(t, 2, warnings(&logs, routed), "the next warning 10 minutes later")
	require.Zero(t, logs.count(`"level":"ERROR"`))
}

// TestOscarReconciliationHoldAC4InstalledHoldsAreTracked: a flush hold of an
// installed alert (an inhibition dependency on an unclassified source, a lost
// lease) is counted and warned about like any hold, and logged at debug level.
// It ends three group intervals after the last flush that met it.
func TestOscarReconciliationHoldAC4InstalledHoldsAreTracked(t *testing.T) {
	var logs lockedBuffer
	h := startHeldNative(t, func(s *alert.Alert) bool { return s.Labels["alertname"] == "Src" }, slog.New(slog.NewJSONHandler(&logs, nil)))
	target := heldSource("Tgt")
	h.actions.ObserveSource("", target, false, true)
	require.Eventually(t, h.installed(target), 5*time.Second, time.Millisecond)
	require.NoError(t, h.flush(target), "deliverable while no source is unclassified")

	source := heldSource("Src")
	h.actions.ObserveSource("", source, false, true)
	require.Eventually(t, h.isHeld(source), 5*time.Second, time.Millisecond)
	h.flushesAtDebug(target, 1)
	require.InDelta(t, 2, h.gauge(), 0, "the source and its dependent target")
	h.backdate(target, 6*time.Minute)
	h.flushesAtDebug(target, 20)
	require.Equal(t, 1, warnings(&logs, target))

	h.actions.mu.Lock()
	h.actions.residents[residentKey("", target)].heldUntil = time.Now().Add(-time.Second)
	h.actions.mu.Unlock()
	require.InDelta(t, 1, h.gauge(), 0, "the target's hold ended three group intervals after its last flush")

	// A lost lease holds an installed alert the same way.
	lease := heldSource("Lease")
	h.actions.ObserveSource("", lease, false, true)
	require.Eventually(t, h.installed(lease), 5*time.Second, time.Millisecond)
	h.j.epoch.Store(0)
	h.flushesAtDebug(lease, 1)
	require.True(t, h.isHeld(lease)())
	require.Zero(t, logs.count(`"level":"ERROR"`))
}

// TestOscarReconciliationHoldAC4OtherFailuresStayLoud: backoff, timeouts and
// unavailability are not reconciliation holds; they keep their error level.
func TestOscarReconciliationHoldAC4OtherFailuresStayLoud(t *testing.T) {
	h := startHeldNative(t, func(*alert.Alert) bool { return false }, nil)
	s := heldSource("Installed")
	h.actions.ObserveSource("", s, false, true)
	require.Eventually(t, h.installed(s), 5*time.Second, time.Millisecond)
	for _, err := range []error{errRetryBackoff, context.DeadlineExceeded, errors.New("NATIVE_UNAVAILABLE"), errors.Join(actionHeld, errRetryBackoff)} {
		require.False(t, h.actions.trackHold(t.Context(), s, err), err.Error())
	}
	require.Zero(t, h.gauge())
}

// blockingJournal admits every tracked member of a cohort except the refused ones.
type blockingJournal struct {
	recoveryFixture
	refuse func(*alert.Alert) bool
}

func (*blockingJournal) CohortReady() bool     { return true }
func (*blockingJournal) CohortSupported() bool { return true }

func (*blockingJournal) InspectCohort(_ context.Context, members []v2.OrdinaryCandidate) []string {
	states := make([]string, len(members))
	for i := range states {
		states[i] = "due"
	}
	return states
}

func (j *blockingJournal) AdmitCohort(_ context.Context, members []v2.OrdinaryCandidate) []v2.OrdinaryAdmission {
	rows := make([]v2.OrdinaryAdmission, len(members))
	for i, m := range members {
		if j.refuse(m.Member.ProviderSource()) {
			rows[i].Err = errReconcile
			continue
		}
		rows[i] = v2.OrdinaryAdmission{Entry: &fixturePermit{m.Member.ProviderSource()}, TargetKey: m.Projection.EpisodeRef.EpisodeID}
	}
	return rows
}

func (*blockingJournal) SettleCohort(context.Context, []v2.OrdinaryReceipt) error { return nil }

// TestOscarReconciliationHoldAC4HeldMemberBlockingGroup: on a prepared
// integration, one held member holds back its firing sibling. The flush still
// fails at debug level, and the held alert's WARN names the blocked group.
func TestOscarReconciliationHoldAC4HeldMemberBlockingGroup(t *testing.T) {
	var logs lockedBuffer
	r := newTestReloader(t)
	t.Cleanup(func() { _ = r.stop() })
	now := time.Now()
	source := func(name string) *alert.Alert {
		return alert.New(model.Alert{Labels: model.LabelSet{"alertname": model.LabelValue(name), "severity": "major"}, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
	}
	blocked, sibling := source("Blocked"), source("Sibling")
	projections := map[*alert.Alert]v2.EpisodeProjection{}
	for n, s := range []*alert.Alert{blocked, sibling} {
		p := restoredFixture(t, s)
		p.Floor = ""
		p.ID = fmt.Sprintf("22222222-2222-4222-8222-%012d", n+1)
		p.EpisodeRef.EpisodeID = p.ID
		projections[s] = p
	}
	j := &blockingJournal{refuse: func(s *alert.Alert) bool { return s == blocked }}
	j.projections = projections
	j.classify = func(_ context.Context, _ uint64, s *alert.Alert) (*v2.EpisodeProjection, error) {
		p := projections[s]
		return &p, nil
	}
	a := newNativeActions(nil, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	reg := prometheus.NewRegistry()
	registerLedgerMetrics(reg, a)
	r.actions = a
	require.NoError(t, a.Bind(j))
	cfg, err := config.Load("route:\n  receiver: team\n  group_wait: 1h\nreceivers:\n- name: team\n  webhook_configs:\n  - url: 'http://127.0.0.1:1/{{ .CommonLabels.severity }}'\n")
	require.NoError(t, err)
	require.NoError(t, r.reload(cfg))
	j.epoch.Store(1)
	require.Eventually(t, func() bool { return a.Version() == 1 }, 10*time.Second, time.Millisecond)
	a.ObserveSource("", blocked, false, true)
	a.ObserveSource("", sibling, false, true)
	require.Eventually(t, func() bool { return a.ReadView(blocked) != nil && a.ReadView(sibling) != nil }, 5*time.Second, time.Millisecond)
	g := a.snapshot()
	require.NotNil(t, g.targets["team"][0].prepared, "a templated webhook is a prepared integration")
	h := &heldNative{t: t, reg: reg, actions: a}
	clock := time.Now()
	g.ledger.now = func() time.Time { return clock } // Each flush is past the refused member's ledger backoff.
	flush := func() {
		clock = clock.Add(time.Hour)
		members := []*alert.Alert{blocked.NotificationCopy(time.Now()), sibling.NotificationCopy(time.Now())}
		ctx := notify.WithGroupInterval(g.dispatcher.SelectedContext(t.Context(), g.routes, members[0]), time.Minute)
		batch, err := a.prepare(ctx, g, "team", "webhook", 0, members, func([]*alert.Alert) bool { return true })
		require.NoError(t, err)
		require.Len(t, batch.Members, 2)
		v := batch.Invoke(ctx, &notify.Integration{}, batch.Members)
		require.ErrorIs(t, v.Err(), actionHeld)
		require.Equal(t, slog.LevelDebug, notify.FailureLevel(t.Context(), v.Err()), "no per-flush error line")
	}
	for range 10 {
		flush()
	}
	require.True(t, h.isHeld(blocked)())
	require.False(t, h.isHeld(sibling)(), "the sibling is not itself held")
	h.backdate(blocked, 6*time.Minute)
	for range 20 {
		flush()
	}
	require.Equal(t, 1, warnings(&logs, blocked), "one warning per 10 minutes")
	require.Equal(t, 1, logs.count(`"group_blocked":true`))
	require.Equal(t, 1, logs.count(`"blocked_alerts":1`))
	require.Zero(t, logs.count(`"level":"ERROR"`))
}
