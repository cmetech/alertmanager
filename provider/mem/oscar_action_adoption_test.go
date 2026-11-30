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
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
)

// TestAdoptActionStartReplacesOnlyTheExactMember checks the provider
// side of OSC-401: an exact compare-and-swap that bypasses the earliest-start merge.
func TestAdoptActionStartReplacesOnlyTheExactMember(t *testing.T) {
	t.Parallel()
	journal := time.Now().Add(-time.Hour).Truncate(time.Second).Add(123456 * time.Microsecond)
	for _, tc := range []struct {
		name   string
		member func(*alert.Alert)
		stale  bool
		adopt  bool
	}{
		{name: "later firing report", adopt: true},
		{name: "millisecond-truncated resolve keeps the later journal start", member: func(a *alert.Alert) {
			a.StartsAt, a.EndsAt = journal.Truncate(time.Millisecond), time.Now().Add(-time.Second)
		}, adopt: true},
		{name: "a newer report replaced the member", stale: true},
		{name: "resolve ending before the journal start", member: func(a *alert.Alert) {
			a.StartsAt, a.EndsAt = journal.Truncate(time.Millisecond), journal.Truncate(time.Millisecond)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, err := NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), nil, nil)
			require.NoError(t, err)
			t.Cleanup(p.Close)
			now := time.Now()
			a := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "ReproX"}, StartsAt: journal.Add(time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
			if tc.member != nil {
				tc.member(a)
			}
			require.NoError(t, p.Put(t.Context(), a))
			current, err := p.Get(a.Fingerprint())
			require.NoError(t, err)
			if tc.stale {
				newer := *current
				newer.UpdatedAt = now.Add(time.Second)
				require.NoError(t, p.Put(t.Context(), &newer))
			}
			before, err := p.Get(a.Fingerprint())
			require.NoError(t, err)
			p.AdoptActionStart(t.Context(), current, journal)
			after, err := p.Get(a.Fingerprint())
			require.NoError(t, err)
			if !tc.adopt {
				require.Same(t, before, after, "nothing changes")
				return
			}
			require.NotSame(t, current, after)
			require.True(t, after.StartsAt.Equal(journal))
			require.True(t, after.EndsAt.Equal(current.EndsAt))
			require.Equal(t, current.Labels, after.Labels)
		})
	}
}
