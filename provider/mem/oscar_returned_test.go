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

package mem

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/provider"
)

// The provider alone sees clear and return in order, so it decides what a return is (OSC-1487).
func TestReturnedAtFollowsAnExplicitClear(t *testing.T) {
	t.Parallel()
	now := time.Now().Add(-time.Minute)
	at := func(s float64) time.Time { return now.Add(time.Duration(s * float64(time.Second))) }
	type report struct {
		start, end, received float64
		gc                   bool
	}
	for name, c := range map[string]struct {
		reports []report
		want    float64 // 0: not returned
	}{
		"clear, later start":                          {[]report{{0, 3600, 0, false}, {0, 10, 10, false}, {15, 3600, 15, false}}, 15},
		"clear before an announced end":               {[]report{{0, 12, 0, false}, {0, 10, 10, false}, {15, 3600, 15, false}}, 15},
		"clear from a clock that is ahead":            {[]report{{0, 3600, 0, false}, {0, 11, 10, false}, {15, 3600, 15, false}}, 15},
		"the end ran out":                             {[]report{{0, 20, 0, false}, {25, 3600, 25, false}}, 0},
		"still open, overlapping report":              {[]report{{0, 3600, 0, false}, {15, 3600, 15, false}}, 0},
		"clear, same start":                           {[]report{{0, 3600, 0, false}, {0, 10, 10, false}, {0, 3600, 15, false}}, 0},
		"returned, sent again":                        {[]report{{0, 3600, 0, false}, {0, 10, 10, false}, {15, 3600, 15, false}, {15, 3600, 20, false}}, 15},
		"returned, then the end ran out, new start":   {[]report{{0, 3600, 0, false}, {0, 10, 10, false}, {15, 21, 15, false}, {25, 3600, 25, false}}, 15},
		"returned twice":                              {[]report{{0, 3600, 0, false}, {0, 10, 10, false}, {15, 3600, 15, false}, {15, 20, 20, false}, {25, 3600, 25, false}}, 25},
		"garbage collection between clear and return": {[]report{{0, 3600, 0, false}, {0, 10, 10, true}, {15, 3600, 15, false}}, 15},
		"clear, a report that is over already":        {[]report{{0, 3600, 0, false}, {0, 10, 10, false}, {12, 14, 15, false}}, 0},
		"never seen before":                           {[]report{{15, 3600, 15, false}}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), prometheus.NewRegistry(), nil)
			require.NoError(t, err)
			defer p.Close()
			var fp model.Fingerprint
			for _, r := range c.reports {
				s := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "A"}, StartsAt: at(r.start), EndsAt: at(r.end)}, at(r.received), false)
				fp = s.Fingerprint()
				require.NoError(t, p.Put(t.Context(), s))
				if r.gc {
					p.gc()
					_, err = p.Get(fp)
					require.Error(t, err)
				}
			}
			s, err := p.Get(fp)
			require.NoError(t, err)
			if c.want == 0 {
				require.Zero(t, s.ReturnedAt)
				return
			}
			require.True(t, s.ReturnedAt.Equal(at(c.want)), s.ReturnedAt.Sub(now))
		})
	}
}

// A very short resolve timeout ends close to the receipt, but it still only ran out.
func TestReturnedAtIgnoresTimeouts(t *testing.T) {
	t.Parallel()
	p, err := NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), prometheus.NewRegistry(), nil)
	require.NoError(t, err)
	defer p.Close()
	now := time.Now().Add(-time.Minute)
	put := func(start time.Time) *alert.Alert {
		s := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "A"}, StartsAt: start, EndsAt: start.Add(time.Second)}, start, true)
		require.NoError(t, p.Put(t.Context(), s))
		s, err := p.Get(s.Fingerprint())
		require.NoError(t, err)
		return s
	}
	put(now)
	require.Zero(t, put(now.Add(5*time.Second)).ReturnedAt)
}

func TestManagedAlertReturnedAt(t *testing.T) {
	t.Parallel()
	p := clearProvider(t, &clearCallback{})
	p.EnableManaged()
	apply := func(generation int64, a *alert.Alert) *alert.Alert {
		require.NoError(t, p.ApplyManaged(t.Context(), "episode", a, provider.ManagedStamp{Generation: generation}, func() error { return nil }))
		stored, err := p.Get(a.Fingerprint())
		require.NoError(t, err)
		return stored
	}
	require.Zero(t, apply(1, managedFixture(1, "problem")).ReturnedAt)
	again := managedFixture(1, "problem")
	again.StartsAt = time.Now()
	require.Zero(t, apply(2, again).ReturnedAt, "a later start without a clear")
	require.Zero(t, apply(3, managedFixture(2, "problem")).ReturnedAt) // retires the first one
	back := managedFixture(1, "problem")
	back.StartsAt = time.Now()
	require.True(t, apply(4, back).ReturnedAt.Equal(back.StartsAt))

	// Garbage collection between the retirement and the return.
	require.Zero(t, apply(5, managedFixture(3, "problem")).ReturnedAt)
	p.gc()
	_, err := p.Get(back.Fingerprint())
	require.Error(t, err)
	once := managedFixture(1, "problem")
	once.StartsAt = time.Now()
	require.True(t, apply(6, once).ReturnedAt.Equal(once.StartsAt))
}

// The sender's order decides here before the intervals are compared.
func TestOrderedWebhookReturnedAt(t *testing.T) {
	t.Parallel()
	p, err := NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), prometheus.NewRegistry(), nil)
	require.NoError(t, err)
	defer p.Close()
	now := time.Now().Add(-time.Minute).Truncate(time.Microsecond)
	put := func(kind string, sent, start, end time.Time) *alert.Alert {
		order := model.LabelValue("v1:" + strings.Repeat("a", 64) + ":" + kind + ":" + strconv.FormatInt(sent.UnixMicro(), 10))
		s := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "A"}, Annotations: model.LabelSet{alert.WebhookOrder: order}, StartsAt: start, EndsAt: end}, sent, false)
		require.NoError(t, p.Put(t.Context(), s))
		s, err := p.Get(s.Fingerprint())
		require.NoError(t, err)
		return s
	}
	cleared, back := now.Add(10*time.Second), now.Add(15*time.Second)
	require.Zero(t, put("f", now, now, now.Add(time.Hour)).ReturnedAt)
	require.Zero(t, put("c", cleared, now, cleared).ReturnedAt)
	require.True(t, put("f", back, back, now.Add(time.Hour)).ReturnedAt.Equal(back))
}
