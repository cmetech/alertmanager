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
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/oscarstate"
	"github.com/prometheus/alertmanager/provider/mem"
)

func benchAlert(text int) *alert.Alert {
	labels, annotations := model.LabelSet{"alert_type": "problem"}, model.LabelSet{}
	for i := range 20 {
		labels[model.LabelName(fmt.Sprint("label_", i))] = model.LabelValue(fmt.Sprint("value of label ", i))
		annotations[model.LabelName(fmt.Sprint("annotation_", i))] = model.LabelValue(fmt.Sprint("value of annotation ", i))
	}
	if text > 0 {
		annotations["text"] = model.LabelValue(strings.Repeat("x", text))
	}
	now := time.Now()
	return alert.New(model.Alert{Labels: labels, Annotations: annotations, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
}

func benchStore(b *testing.B) *mem.Alerts {
	b.Helper()
	p, err := mem.NewAlerts(b.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), nil, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(p.Close)
	return p
}

func reportSpread(b *testing.B, took []time.Duration) {
	slices.Sort(took)
	b.ReportMetric(float64(took[len(took)/2]), "p50-ns")
	b.ReportMetric(float64(took[len(took)*99/100]), "p99-ns")
	b.ReportMetric(float64(took[len(took)-1]), "max-ns")
}

// BenchmarkArrivalsPut times every store of an alert that is already known, as
// fast as possible, against the limits in the plan of OSC-1761 (AC-2).
func BenchmarkArrivalsPut(b *testing.B) {
	for _, tc := range []struct {
		name        string
		text        int
		on, read    bool
		wantDropped bool
	}{
		{name: "off"},
		{name: "on-full-unread", on: true, wantDropped: true},
		{name: "on-reader-catches-up", on: true, read: true},
		{name: "off-32KiB", text: 32 << 10},
		{name: "on-32KiB-full-by-text-unread", text: 32 << 10, on: true, wantDropped: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			p := benchStore(b)
			feed := oscarstate.NewBoundedFeed(arrivalsHeld, arrivalsHeldText)
			var stored atomic.Uint64
			if tc.on {
				p.SetStateObserver(arrivalsObserver{feed})
				for range arrivalsHeld {
					feed.Publish(oscarstate.Change{Alert: benchAlert(tc.text)})
				}
			}
			before := feed.Cursor().Sequence
			stop, stopped := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(stopped)
				for next := (oscarstate.Cursor{}); tc.read; {
					select {
					case <-stop:
						return
					default:
						next = feed.Take(next, arrivalsPage, arrivalsPageText).Next
					}
				}
			}()
			a := benchAlert(tc.text)
			took := make([]time.Duration, 0, 1<<20)
			b.ReportAllocs()
			for b.Loop() {
				next := *a
				next.UpdatedAt = time.Now()
				start := time.Now()
				if err := p.Put(b.Context(), &next); err != nil {
					b.Fatal(err)
				}
				took = append(took, time.Since(start))
				stored.Add(1)
			}
			close(stop)
			<-stopped
			if tc.on && feed.Cursor().Sequence-before != stored.Load() {
				b.Fatal("a store made no entry")
			}
			if tc.wantDropped && feed.Take(oscarstate.Cursor{}, 1, 1).Dropped == 0 {
				b.Fatal("the list was not full")
			}
			reportSpread(b, took)
		})
	}
}

// BenchmarkArrivalsPushOutAll stores one alert of 33 MiB that pushes out 10,000.
// Only the metrics count; ns/op includes filling the list.
func BenchmarkArrivalsPushOutAll(b *testing.B) {
	big, small := benchAlert(33<<20), benchAlert(0)
	p := benchStore(b)
	feed := oscarstate.NewBoundedFeed(arrivalsHeld, arrivalsHeldText)
	p.SetStateObserver(arrivalsObserver{feed})
	var took []time.Duration
	for b.Loop() {
		for range arrivalsHeld {
			feed.Publish(oscarstate.Change{Alert: small})
		}
		start := time.Now()
		if err := p.Put(b.Context(), big); err != nil {
			b.Fatal(err)
		}
		took = append(took, time.Since(start))
		if page := feed.Take(oscarstate.Cursor{}, 2, arrivalsPageText); len(page.Changes) != 1 || page.More {
			b.Fatal("not everything was pushed out")
		}
	}
	reportSpread(b, took)
}

// BenchmarkArrivalsTakePage confirms one full page and copies the next. Only the
// metrics count; ns/op includes filling the list.
func BenchmarkArrivalsTakePage(b *testing.B) {
	a := benchAlert(0)
	feed := oscarstate.NewBoundedFeed(arrivalsHeld, arrivalsHeldText)
	next := feed.Cursor()
	fill := func() {
		for range arrivalsPage {
			feed.Publish(oscarstate.Change{Alert: a})
		}
	}
	fill()
	var took []time.Duration
	for b.Loop() {
		fill()
		start := time.Now()
		page := feed.Take(next, arrivalsPage, arrivalsPageText)
		took = append(took, time.Since(start))
		if len(page.Changes) != arrivalsPage || page.Gap || !page.More {
			b.Fatal("not a full page")
		}
		next = page.Next
	}
	reportSpread(b, took)
}

// BenchmarkArrivalsEmptyPoll is the cost of a poll that finds nothing.
func BenchmarkArrivalsEmptyPoll(b *testing.B) {
	h, err := NewArrivals(benchStore(b), []byte(arrivalsTestKey), promslog.NewNopLogger())
	if err != nil {
		b.Fatal(err)
	}
	r := arrivalsRequest("", 0)
	b.ReportAllocs()
	for b.Loop() {
		h.ServeHTTP(httptest.NewRecorder(), r)
	}
}
