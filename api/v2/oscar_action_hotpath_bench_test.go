// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package v2

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/alertmanager/alert"
)

// hotPathEpisode is a resident ordinary alert whose slot already holds its
// exact firing episode: the common case on every flush and classification.
func hotPathEpisode(tb testing.TB) (*nativeActionOwner, *alert.Alert, EpisodeProjection, *int) {
	tb.Helper()
	now := time.Now()
	a := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "Hot", "severity": "major"}, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
	ref := EpisodeRef{AuthorityID: defaultActionAuthority, EpisodeID: "22222222-2222-4222-8222-222222222222", Generation: 1, VariantRevision: 1}
	p := EpisodeProjection{ID: "11111111-1111-4111-8111-111111111111", episodeUpdate: episodeUpdate{EpisodeRef: ref, NativeVariant: variantOf(a), ActiveSince: variantOf(a).StartsAt, State: "firing", SourceSeverity: "major", LifecycleSeq: 1}}
	calls := new(int)
	o := newNativeActionOwner(defaultActionAuthority, actionRPCFunc(func(context.Context, string, map[string]any, any) error {
		*calls++
		return unavailable
	}), testActionDispatch{})
	o.recovered = true
	o.maxEpisodes = testActionEpisodes
	o.lease = actionLease{Epoch: 1, ExpiresAt: now.Add(time.Hour)}
	s := o.slot(sourceKey("", a.Fingerprint().String()), true)
	s.source, s.projection = a, p
	return o, a, p, calls
}

// TestOscarActionHotPathMakesNoJournalCall pins the common case: classifying
// an exactly matching resident performs no journal call.
func TestOscarActionHotPathMakesNoJournalCall(t *testing.T) {
	t.Parallel()
	o, a, p, calls := hotPathEpisode(t)
	got, err := o.ClassifyResident(t.Context(), 1, a)
	if err != nil || got == nil || got.EpisodeRef != p.EpisodeRef || *calls != 0 {
		t.Fatalf("got %v, %v after %d journal calls", got, err, *calls)
	}
}

func BenchmarkOscarClassifyResidentHotPath(b *testing.B) {
	o, a, _, calls := hotPathEpisode(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := o.ClassifyResident(ctx, 1, a); err != nil {
			b.Fatal(err)
		}
	}
	if *calls != 0 {
		b.Fatalf("%d journal calls", *calls)
	}
}

func BenchmarkOscarNextUpdateHotPath(b *testing.B) {
	o, a, p, _ := hotPathEpisode(b)
	for _, closed := range []bool{false, true} {
		name := "firing repeat"
		if closed {
			name = "close"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := o.nextUpdate(p, actionEvent{a, closed}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
