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
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/oscarstate"
	"github.com/prometheus/alertmanager/provider"
)

type benchArrivals struct{ feed *oscarstate.Feed }

func (o benchArrivals) Upserted(a *alert.Alert, restored bool) {
	o.feed.Publish(oscarstate.Change{Fingerprint: a.Fingerprint(), Alert: a, Restored: restored})
}
func (benchArrivals) Deleted(*alert.Alert) {}

// BenchmarkManagedBatchObserver commits the largest managed batch, with and
// without the arrival list of OSC-1761. The metrics are per change.
func BenchmarkManagedBatchObserver(b *testing.B) {
	variant := func(i int) *alert.Alert {
		now := time.Now()
		labels, annotations := model.LabelSet{"alert_type": "problem", "variant": model.LabelValue(fmt.Sprint(i))}, model.LabelSet{}
		for j := range 20 {
			labels[model.LabelName(fmt.Sprint("label_", j))] = model.LabelValue(fmt.Sprint("value ", j))
			annotations[model.LabelName(fmt.Sprint("annotation_", j))] = model.LabelValue(fmt.Sprint("value ", j))
		}
		return alert.New(model.Alert{Labels: labels, Annotations: annotations, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
	}
	for _, name := range []string{"off", "on"} {
		b.Run(name, func(b *testing.B) {
			var took []time.Duration
			for b.Loop() {
				b.StopTimer()
				p, err := NewAlerts(b.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				p.EnableManaged()
				p.variants["episode"] = map[model.Fingerprint]bool{}
				for i := range maxManagedBatchItems - 1 {
					a := variant(i)
					p.variants["episode"][a.Fingerprint()], p.owners[a.Fingerprint()] = true, "episode"
					if err := p.alerts.Set(a); err != nil {
						b.Fatal(err)
					}
				}
				feed := oscarstate.NewBoundedFeed(10_000, 32<<20)
				if name == "on" {
					p.SetStateObserver(benchArrivals{feed})
				}
				incoming := variant(maxManagedBatchItems)
				incoming.Labels["alert_type"] = "resolution"
				incoming = alert.New(incoming.Alert, incoming.UpdatedAt, false)
				b.StartTimer()
				start := time.Now()
				err = p.ApplyManaged(b.Context(), "episode", incoming, provider.ManagedStamp{Generation: 1}, func() error { return nil })
				took = append(took, time.Since(start)/maxManagedBatchItems)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if name == "on" && feed.Cursor().Sequence != maxManagedBatchItems {
					b.Fatal("a change made no entry")
				}
				p.Close()
				b.StartTimer()
			}
			slices.Sort(took)
			b.ReportMetric(float64(took[len(took)/2]), "p50-ns/change")
			b.ReportMetric(float64(took[len(took)-1]), "max-ns/change")
		})
	}
}
