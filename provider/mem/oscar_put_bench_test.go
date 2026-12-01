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

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
)

// BenchmarkPutResident measures a report for an already resident alert, the
// common provider path through the merge and store tail.
func BenchmarkPutResident(b *testing.B) {
	p, err := NewAlerts(b.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), nil, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	start := time.Now().Add(-time.Minute)
	labels := model.LabelSet{"alertname": "Hot", "severity": "major"}
	b.ReportAllocs()
	for b.Loop() {
		now := time.Now()
		if err := p.Put(b.Context(), alert.New(model.Alert{Labels: labels, StartsAt: start, EndsAt: now.Add(time.Hour)}, now, false)); err != nil {
			b.Fatal(err)
		}
	}
}
