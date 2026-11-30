// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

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
