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
	require.Empty(t, readArrivals(t, h, last).Alerts)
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
		for name, change := range map[string]func(*http.Request){
			"no key":       func(r *http.Request) { r.Header.Del(oscarArrivalsHeader) },
			"wrong key":    func(r *http.Request) { r.Header.Set(oscarArrivalsHeader, strings.Repeat("x", 32)) },
			"POST":         func(r *http.Request) { r.Method = http.MethodPost },
			"bad position": func(r *http.Request) { r.URL.RawQuery = "after=-1" },
		} {
			r := arrivalsRequest("", 0)
			change(r)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			require.Contains(t, []int{403, 405, 400}, w.Code, name)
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
