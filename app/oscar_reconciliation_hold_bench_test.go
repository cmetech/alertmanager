// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	v2 "github.com/prometheus/alertmanager/api/v2"
	"github.com/prometheus/alertmanager/config"
)

// benchResident returns a published graph whose classification always
// succeeds, and two copies of one alert as an ordinary re-send produces them.
func benchResident(b *testing.B) (*nativeActions, *actionGraph, [2]*alert.Alert) {
	r := newTestReloader(b)
	b.Cleanup(func() { _ = r.stop() })
	j := &recoveryFixture{classify: func(context.Context, uint64, *alert.Alert) (*v2.EpisodeProjection, error) { return nil, nil }}
	a := newNativeActions(nil, nil, r.logger)
	r.actions = a
	require.NoError(b, a.Bind(j))
	cfg, err := config.Load("route:\n  receiver: team\nreceivers:\n- name: team\n")
	require.NoError(b, err)
	require.NoError(b, r.reload(cfg))
	j.epoch.Store(1)
	require.Eventually(b, func() bool { return a.Version() == 1 }, 10*time.Second, time.Millisecond)
	now := time.Now()
	var sources [2]*alert.Alert
	for i := range sources {
		sources[i] = alert.New(model.Alert{Labels: model.LabelSet{"alertname": "Bench"}, StartsAt: now, EndsAt: now.Add(time.Hour)}, now, false)
	}
	return a, a.snapshot(), sources
}

// BenchmarkOscarResidentObserve is the ingest observer for an untracked re-send.
func BenchmarkOscarResidentObserve(b *testing.B) {
	a, _, sources := benchResident(b)
	i := 0
	for b.Loop() {
		a.ObserveSource("", sources[i&1], false, false)
		i++
	}
}

// BenchmarkOscarResidentClassify is a possibly tracked re-send, classified and
// installed by the recovery worker.
func BenchmarkOscarResidentClassify(b *testing.B) {
	a, g, sources := benchResident(b)
	i := 0
	for b.Loop() {
		a.ObserveSource("", sources[i&1], false, true)
		for a.recoverOne(g) {
		}
		i++
	}
}
