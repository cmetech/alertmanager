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

package v2

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/provider"
	"github.com/prometheus/alertmanager/provider/mem"
)

const arrivalsTestKey = "0123456789abcdef0123456789abcdef"

// observedStore shows whether the store has an observer.
type observedStore struct {
	*mem.Alerts
	observed atomic.Bool
}

func (s *observedStore) SetStateObserver(o mem.StateObserver) {
	s.observed.Store(o != nil)
	s.Alerts.SetStateObserver(o)
}

func arrivalsFixture(t *testing.T) (*observedStore, http.Handler) {
	t.Helper()
	p, err := mem.NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), prometheus.NewRegistry(), nil)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	store := &observedStore{Alerts: p}
	h, err := NewArrivals(store, []byte(arrivalsTestKey), promslog.NewNopLogger())
	require.NoError(t, err)
	return store, h
}

func arrivalsRequest(epoch string, after uint64) *http.Request {
	r := httptest.NewRequest(http.MethodGet, ArrivalsPath+"?"+url.Values{"epoch": {epoch}, "after": {strconv.FormatUint(after, 10)}}.Encode(), nil)
	r.Header.Set(oscarArrivalsHeader, arrivalsTestKey)
	return r
}

func readArrivals(t *testing.T, h http.Handler, last arrivalsAnswer) arrivalsAnswer {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, arrivalsRequest(last.Epoch, last.Next))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var answer arrivalsAnswer
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
	return answer
}

func arrivingAlert(name string) *alert.Alert {
	now := time.Now()
	return alert.New(model.Alert{
		Labels: model.LabelSet{"alertname": model.LabelValue(name), "alert_type": "problem"}, Annotations: model.LabelSet{"summary": "text"},
		StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour), GeneratorURL: "http://source",
	}, now, true)
}

// OSC-1761 AC-1: an alert, its clear and a managed alert are in the next answer.
func TestArrivalsNormalAndManagedAC1(t *testing.T) {
	t.Parallel()
	store, h := arrivalsFixture(t)
	last := readArrivals(t, h, arrivalsAnswer{})
	require.True(t, last.Gap)
	require.Empty(t, last.Alerts)

	firing := arrivingAlert("normal")
	require.NoError(t, store.Put(t.Context(), firing))
	last = readArrivals(t, h, last)
	require.False(t, last.Gap)
	require.Len(t, last.Alerts, 1)
	got := last.Alerts[0]
	require.Equal(t, firing.Labels, got.Labels)
	require.Equal(t, firing.Annotations, got.Annotations)
	require.Equal(t, firing.Fingerprint().String(), got.Fingerprint)
	require.True(t, firing.StartsAt.Equal(got.StartsAt))
	require.True(t, firing.EndsAt.Equal(got.EndsAt))
	require.Equal(t, firing.GeneratorURL, got.GeneratorURL)
	require.True(t, got.Timeout)
	require.False(t, got.Restored)

	ended := *firing
	ended.EndsAt, ended.UpdatedAt, ended.Timeout = time.Now(), time.Now(), false
	require.NoError(t, store.Put(t.Context(), &ended))
	last = readArrivals(t, h, last)
	require.Len(t, last.Alerts, 1)
	require.True(t, ended.EndsAt.Equal(last.Alerts[0].EndsAt))
	require.False(t, last.Alerts[0].Timeout)

	store.EnableManaged()
	managed := arrivingAlert("managed")
	require.NoError(t, store.ApplyManaged(t.Context(), "episode", managed, provider.ManagedStamp{Generation: 1}, func() error { return nil }))
	last = readArrivals(t, h, last)
	require.Len(t, last.Alerts, 1)
	require.Equal(t, managed.Labels, last.Alerts[0].Labels)
	require.NoError(t, store.ApplyManaged(t.Context(), "episode", nil, provider.ManagedStamp{Generation: 2}, func() error { return nil }))
	last = readArrivals(t, h, last)
	require.Len(t, last.Alerts, 1)
	require.Equal(t, managed.Fingerprint().String(), last.Alerts[0].Fingerprint)
	require.False(t, last.Alerts[0].EndsAt.After(time.Now()), "the end of a managed alert")

	require.NoError(t, store.Put(provider.WithRestored(t.Context()), arrivingAlert("again")))
	last = readArrivals(t, h, last)
	require.Len(t, last.Alerts, 1)
	require.True(t, last.Alerts[0].Restored)
	require.Empty(t, readArrivals(t, h, last).Alerts)
}

func sizedAlert(name string, text int) *alert.Alert {
	a := arrivingAlert(name)
	rest := text - len(a.GeneratorURL)
	for _, set := range []model.LabelSet{a.Labels, a.Annotations} {
		for k, v := range set {
			rest -= len(k) + len(v)
		}
	}
	a.Annotations["summary"] += model.LabelValue(strings.Repeat("x", rest))
	return a
}

// OSC-1761 AC-3: the real limits, 4 MiB for an answer and 32 MiB for the list.
func TestArrivalsTextLimitsAC3(t *testing.T) {
	t.Parallel()
	const page = 4 << 20
	store, h := arrivalsFixture(t)
	last := readArrivals(t, h, arrivalsAnswer{})
	for name, tc := range map[string]struct {
		text  []int
		pages []int
	}{
		"below":       {[]int{1000, page - 1001}, []int{2}},
		"at":          {[]int{1000, page - 1000}, []int{2}},
		"above":       {[]int{1000, page - 999}, []int{1, 1}},
		"large alone": {[]int{1000, page + 1, 1000}, []int{1, 1, 1}},
	} {
		var sent, got []*alert.Alert
		for i, n := range tc.text {
			sent = append(sent, sizedAlert(name+strconv.Itoa(i), n))
			require.NoError(t, store.Put(t.Context(), sent[i]))
		}
		for i, want := range tc.pages {
			last = readArrivals(t, h, last)
			require.False(t, last.Gap, name)
			require.Len(t, last.Alerts, want, name)
			require.Equal(t, i < len(tc.pages)-1, last.More, name)
			for _, a := range last.Alerts {
				got = append(got, &alert.Alert{Alert: model.Alert{Labels: a.Labels, Annotations: a.Annotations}})
			}
		}
		for i := range sent {
			require.True(t, sent[i].Labels.Equal(got[i].Labels), name)
			require.True(t, sent[i].Annotations.Equal(got[i].Annotations), "%s: complete", name)
		}
	}

	// Seven full pages and two alerts are 32 MiB, or one byte more.
	for extra := range 2 {
		last = readArrivals(t, h, last)
		dropped := last.Dropped
		for i := range 7 {
			require.NoError(t, store.Put(t.Context(), sizedAlert("full"+strconv.Itoa(i), page)))
		}
		require.NoError(t, store.Put(t.Context(), sizedAlert("nearly", page-1000+extra)))
		require.NoError(t, store.Put(t.Context(), sizedAlert("last", 1000)))
		held := 0
		for more := true; more; more = last.More {
			last = readArrivals(t, h, last)
			require.Equal(t, extra == 1 && held == 0, last.Gap)
			held += len(last.Alerts)
		}
		require.Equal(t, 9-extra, held)
		require.EqualValues(t, extra, last.Dropped-dropped)
	}

	// One alert above both limits pushes out the others and arrives complete.
	last = readArrivals(t, h, last)
	require.NoError(t, store.Put(t.Context(), sizedAlert("small", 1000)))
	huge := sizedAlert("huge", 8*page+1)
	require.NoError(t, store.Put(t.Context(), huge))
	last = readArrivals(t, h, last)
	require.True(t, last.Gap)
	require.Len(t, last.Alerts, 1)
	require.True(t, huge.Annotations.Equal(last.Alerts[0].Annotations))
}

type stuckWriter struct {
	http.ResponseWriter
	writing, release chan struct{}
}

func (w stuckWriter) Write(b []byte) (int, error) {
	close(w.writing)
	<-w.release
	return len(b), nil
}

// OSC-1761 AC-2: storing goes on while an answer is stuck and when the reader is gone.
func TestArrivalsReaderHangsAC2(t *testing.T) {
	t.Parallel()
	store, h := arrivalsFixture(t)
	last := readArrivals(t, h, arrivalsAnswer{})
	require.NoError(t, store.Put(t.Context(), arrivingAlert("first")))
	w := stuckWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	done := make(chan struct{})
	go func() { defer close(done); h.ServeHTTP(w, arrivalsRequest(last.Epoch, last.Next)) }()
	<-w.writing

	stored := make(chan error, 1)
	go func() {
		for i := range arrivalsHeld + 5 {
			if err := store.Put(t.Context(), arrivingAlert("a"+strconv.Itoa(i))); err != nil {
				stored <- err
				return
			}
		}
		stored <- nil
	}()
	select {
	case err := <-stored:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		t.Fatal("a stuck answer holds up new alerts")
	}
	snapshot, _ := store.SnapshotWithSequence(func() uint64 { return 0 })
	require.Len(t, snapshot, arrivalsHeld+6)

	// AC-3: the reader comes back and learns what it missed.
	last = readArrivals(t, h, last)
	require.True(t, last.Gap)
	require.EqualValues(t, 6, last.Dropped)
	total := len(last.Alerts)
	for last.More {
		require.Len(t, last.Alerts, arrivalsPage)
		last = readArrivals(t, h, last)
		require.False(t, last.Gap)
		total += len(last.Alerts)
	}
	require.Equal(t, arrivalsHeld, total)
	close(w.release)
	<-done
}

// OSC-1761 AC-4: without the key, without a read and 60 seconds after the last one
// the store has no observer.
func TestArrivalsOffAC4(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, h := arrivalsFixture(t)
		query := func(q string) func(*http.Request) { return func(r *http.Request) { r.URL.RawQuery = q } }
		for name, tc := range map[string]struct {
			code   int
			change func(*http.Request)
		}{
			"no key":            {403, func(r *http.Request) { r.Header.Del(oscarArrivalsHeader) }},
			"wrong key":         {403, func(r *http.Request) { r.Header.Set(oscarArrivalsHeader, strings.Repeat("x", 32)) }},
			"POST":              {405, func(r *http.Request) { r.Method = http.MethodPost }},
			"negative position": {400, query("after=-1")},
			"empty position":    {400, query("after=")},
			"broken encoding":   {400, query("after=%zz")},
			"position too high": {400, query("after=18446744073709551616")},
		} {
			r := arrivalsRequest("", 0)
			tc.change(r)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			require.Equal(t, tc.code, w.Code, name)
			require.False(t, store.observed.Load(), name)
		}
		require.NoError(t, store.Put(t.Context(), arrivingAlert("before")))

		first := readArrivals(t, h, arrivalsAnswer{})
		require.Empty(t, first.Alerts)
		require.True(t, store.observed.Load())
		time.Sleep(arrivalsIdle - time.Second)
		require.Equal(t, first.Epoch, readArrivals(t, h, first).Epoch)
		time.Sleep(arrivalsIdle - time.Second)
		synctest.Wait()
		require.True(t, store.observed.Load(), "a read puts off the end")
		time.Sleep(time.Second)
		synctest.Wait()
		require.False(t, store.observed.Load())
		require.NoError(t, store.Put(t.Context(), arrivingAlert("while off")))

		// The reader sees that alerts may be missing.
		second := readArrivals(t, h, first)
		require.True(t, second.Gap)
		require.NotEqual(t, first.Epoch, second.Epoch)
		require.Empty(t, second.Alerts)
		time.Sleep(arrivalsIdle)
		synctest.Wait()
		require.False(t, store.observed.Load())
	})
}

// A read that wins the lock against a timer that has already fired keeps the list.
func TestArrivalsLateTimerKeepsRenewedList(t *testing.T) {
	t.Parallel()
	store, h := arrivalsFixture(t)
	first := readArrivals(t, h, arrivalsAnswer{})
	h.(*arrivals).expire()
	require.True(t, store.observed.Load())
	require.Equal(t, first.Epoch, readArrivals(t, h, first).Epoch)
}

// A read after 60 seconds gets a new list, also when the timer is late.
func TestArrivalsLateTimerCannotRenewExpiredList(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, h := arrivalsFixture(t)
		first := readArrivals(t, h, arrivalsAnswer{})
		require.NoError(t, store.Put(t.Context(), arrivingAlert("old")))
		l := h.(*arrivals)
		l.timer.Stop()
		time.Sleep(arrivalsIdle)
		second := readArrivals(t, h, first)
		require.True(t, second.Gap)
		require.NotEqual(t, first.Epoch, second.Epoch)
		require.Empty(t, second.Alerts)
		l.expire()
		require.NoError(t, store.Put(t.Context(), arrivingAlert("new")))
		require.Len(t, readArrivals(t, h, second).Alerts, 1)
	})
}

// OSC-1807: an older webhook clear is ignored, so the reader must not see an end.
func TestArrivalsIgnoredWebhookClear(t *testing.T) {
	t.Parallel()
	store, h := arrivalsFixture(t)
	last := readArrivals(t, h, arrivalsAnswer{})
	now := time.Now()
	put := func(kind string, at time.Time) {
		a := arrivingAlert("webhook")
		a.StartsAt = now.Add(-time.Hour)
		if kind == "c" {
			a.EndsAt, a.Timeout = at, false
		}
		a.Annotations[alert.WebhookOrder] = model.LabelValue("v1:" + strings.Repeat("a", 64) + ":" + kind + ":" + strconv.FormatInt(at.UnixMicro(), 10))
		require.NoError(t, store.Put(t.Context(), a))
	}
	put("f", now.Add(-time.Minute))
	last = readArrivals(t, h, last)
	require.Len(t, last.Alerts, 1)
	put("c", now.Add(-2*time.Minute))
	last = readArrivals(t, h, last)
	require.Empty(t, last.Alerts)
	put("c", now.Add(-time.Second))
	last = readArrivals(t, h, last)
	require.Len(t, last.Alerts, 1)
	require.False(t, last.Alerts[0].EndsAt.After(time.Now()))
}
