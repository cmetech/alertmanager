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

	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/provider"
)

type restoredMarks struct{ got []bool }

func (o *restoredMarks) Upserted(_ *alert.Alert, restored bool) { o.got = append(o.got, restored) }
func (o *restoredMarks) Deleted(*alert.Alert)                   {}

// OSC-1761 AC-5: every way to load an alert again marks it, and a new one is not marked.
func TestStateObserverRestoredAC5(t *testing.T) {
	t.Parallel()
	p := clearProvider(t, &clearCallback{})
	o := &restoredMarks{}
	p.SetStateObserver(o)
	want := func(restored bool) {
		t.Helper()
		require.Equal(t, []bool{restored}, o.got)
		o.got = nil
	}
	ok := func() error { return nil }
	again := provider.WithRestored(t.Context())

	require.NoError(t, p.Put(again, managedFixture(1, "problem")))
	want(true)
	a := managedFixture(2, "problem")
	require.NoError(t, p.Put(t.Context(), a))
	want(false)
	p.AdoptActionStart(t.Context(), a, a.StartsAt.Add(-time.Hour))
	want(true)

	p.EnableManaged()
	require.NoError(t, p.Put(again, managedFixture(3, "problem")))
	want(true)
	require.NoError(t, p.Put(t.Context(), managedFixture(4, "problem")))
	want(false)
	require.NoError(t, p.ApplyManaged(again, "restored", managedFixture(5, "problem"), provider.ManagedStamp{Generation: 1}, ok))
	want(true)
	require.NoError(t, p.ApplyManaged(t.Context(), "new", managedFixture(6, "problem"), provider.ManagedStamp{Generation: 1}, ok))
	want(false)
	for i, restore := range []bool{true, false} {
		m := managedFixture(7+i, "problem")
		m.ManualEpisode, m.ManualStamp = m.Fingerprint().String(), "a"
		require.NoError(t, p.ApplyManual(t.Context(), m.ActionOwner(), m, provider.ManagedStamp{Generation: 1, Digest: "a"}, provider.ManagedStamp{}, restore, ok))
		want(restore)
	}
}
