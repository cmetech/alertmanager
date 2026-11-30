// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package v2

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/provider/mem"
)

// adoptionJournal is a fake native store holding one episode per fingerprint.
type adoptionJournal struct {
	mu     sync.Mutex
	rows   map[string]EpisodeProjection
	writes []episodeUpdate
}

func (j *adoptionJournal) call(_ context.Context, cmd string, args map[string]any, out any) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	switch cmd {
	case "recover":
		rows := []EpisodeProjection{}
		switch args["projection"] {
		case "source":
			if p, ok := j.rows[args["fingerprint"].(string)]; ok && p.State == "firing" {
				rows = append(rows, p)
			}
		case "terminal":
			v := args["native_variant"].(alert.NativeVariant)
			if p, ok := j.rows[v.Fingerprint]; ok && p.State == "resolved" && sameVariant(p.NativeVariant, v) {
				rows = append(rows, p)
			}
		default:
			return fmt.Errorf("unexpected projection %v", args["projection"])
		}
		*out.(*[]EpisodeProjection) = rows
	case "project-episode":
		u := args["update"].(episodeUpdate)
		p := EpisodeProjection{episodeUpdate: u, ID: u.EpisodeRef.EpisodeID}
		if old, ok := j.rows[u.NativeVariant.Fingerprint]; ok && old.EpisodeRef.EpisodeID == u.EpisodeRef.EpisodeID {
			p.ID = old.ID
		}
		j.rows[u.NativeVariant.Fingerprint] = p
		j.writes = append(j.writes, u)
		*out.(*EpisodeProjection) = p
	default:
		return fmt.Errorf("unexpected command %s", cmd)
	}
	return nil
}

func (j *adoptionJournal) row(fp string) (EpisodeProjection, int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.rows[fp], len(j.writes)
}

const (
	adoptionRowID     = "11111111-1111-4111-8111-111111111111"
	adoptionEpisodeID = "22222222-2222-4222-8222-222222222222"
)

// A restarted owner: recovered lease, membership from the boot scan, and an
// empty provider. The journal still holds the episode opened before the restart.
func restartedOwner(t *testing.T, j *adoptionJournal) *nativeActionOwner {
	t.Helper()
	o := newNativeActionOwner(defaultActionAuthority, actionRPCFunc(j.call), testActionDispatch{})
	o.recovered = true
	o.maxEpisodes = testActionEpisodes
	o.lease = actionLease{Epoch: 1, ExpiresAt: time.Now().Add(time.Hour)}
	for fp, p := range j.rows {
		owner := ""
		if p.ManagedOwner != nil {
			owner = p.ManagedOwner.EpisodeKey
		}
		bucket, bit := membershipBit(sourceKey(owner, fp))
		if p.State == "firing" {
			o.membership[bucket] |= bit
		} else {
			o.terminalMembership[bucket] |= bit
		}
	}
	return o
}

func journalEpisode(fp string, start time.Time, state string) EpisodeProjection {
	ref := EpisodeRef{AuthorityID: defaultActionAuthority, EpisodeID: adoptionEpisodeID, Generation: 1, VariantRevision: 1}
	v := alert.NativeVariant{Fingerprint: fp, StartsAt: start.UTC().Format(time.RFC3339Nano)}
	seq := uint64(1)
	if state == "resolved" {
		seq = 2
	}
	return EpisodeProjection{ID: adoptionRowID, episodeUpdate: episodeUpdate{EpisodeRef: ref, NativeVariant: v, ActiveSince: v.StartsAt, State: state, SourceSeverity: "major", LifecycleSeq: seq}}
}

// The journal start has sub-millisecond digits, as native records it.
func adoptionStart() time.Time {
	return time.Now().Add(-10 * time.Minute).Truncate(time.Second).Add(123456 * time.Microsecond)
}

// TestOscarActionRestartResendAdoptsJournalStart drives a real provider and the
// native owner through the post-restart classification of ordinary re-sends.
func TestOscarActionRestartResendAdoptsJournalStart(t *testing.T) {
	t.Parallel()
	labels := model.LabelSet{"alertname": "ReproX", "severity": "major"}
	fp := labels.Fingerprint().String()
	for _, tc := range []struct {
		name       string
		start, end func(journal time.Time) time.Time
		state      string // resulting journal state; "" means unchanged (held as today)
	}{
		{"AC-1 firing with a later start", func(j time.Time) time.Time { return j.Add(30 * time.Second) }, nil, "firing"},
		{"AC-2 resolved with a later start", func(j time.Time) time.Time { return j.Add(30 * time.Second) }, func(j time.Time) time.Time { return j.Add(time.Minute) }, "resolved"},
		{"AC-2 resolved with start equal to end", func(j time.Time) time.Time { return j.Add(time.Minute) }, func(j time.Time) time.Time { return j.Add(time.Minute) }, "resolved"},
		{"AC-2 resolved with a millisecond-truncated start", func(j time.Time) time.Time { return j.Truncate(time.Millisecond) }, func(j time.Time) time.Time { return j.Add(time.Minute) }, "resolved"},
		{"AC-3 firing with an earlier start", func(j time.Time) time.Time { return j.Add(-30 * time.Second) }, nil, ""},
		{"AC-3 firing with a millisecond-truncated start", func(j time.Time) time.Time { return j.Truncate(time.Millisecond) }, nil, ""},
		{"AC-3 resolved ending before the journal start", func(j time.Time) time.Time { return j.Truncate(time.Millisecond) }, func(j time.Time) time.Time { return j.Truncate(time.Millisecond) }, ""},
		{"AC-3 resolved before the millisecond floor", func(j time.Time) time.Time { return j.Truncate(time.Millisecond).Add(-time.Millisecond) }, func(j time.Time) time.Time { return j.Add(time.Minute) }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			journalStart := adoptionStart()
			j := &adoptionJournal{rows: map[string]EpisodeProjection{fp: journalEpisode(fp, journalStart, "firing")}}
			o := restartedOwner(t, j)
			provider, err := mem.NewAlerts(t.Context(), time.Hour, 0, nil, promslog.NewNopLogger(), eventrecorder.NopRecorder(), prometheus.NewRegistry(), nil)
			require.NoError(t, err)
			t.Cleanup(provider.Close)
			o.readSource = provider.ReadActionSource
			o.adoptStart = provider.AdoptActionStart
			provider.SetActionObserver(o.observe)

			now := time.Now()
			start := tc.start(journalStart)
			end := now.Add(time.Hour)
			if tc.end != nil {
				end = tc.end(journalStart)
			}
			require.NoError(t, provider.Put(t.Context(), alert.New(model.Alert{Labels: labels, StartsAt: start, EndsAt: end}, now, false)))
			classify := func() (*EpisodeProjection, error) {
				resident, err := provider.Get(labels.Fingerprint())
				require.NoError(t, err)
				return o.ClassifyResident(t.Context(), 1, resident)
			}

			var p *EpisodeProjection
			for range 3 {
				if p, err = classify(); err == nil {
					break
				}
			}
			resident, getErr := provider.Get(labels.Fingerprint())
			require.NoError(t, getErr)
			row, writes := j.row(fp)
			if tc.state == "" {
				require.ErrorIs(t, err, reconcile, "today's behaviour: held for reconciliation")
				require.True(t, resident.StartsAt.Equal(start), "the provider member keeps its own start")
				require.Equal(t, "firing", row.State)
				require.Zero(t, writes)
				return
			}
			require.NoError(t, err)
			require.True(t, resident.StartsAt.Equal(journalStart), "the provider member adopts the journal start")
			require.True(t, resident.EndsAt.Equal(end))
			require.Equal(t, adoptionEpisodeID, p.EpisodeRef.EpisodeID, "the re-send is the journal's episode")
			require.Equal(t, tc.state, p.State)
			require.Equal(t, tc.state, row.State)
			require.Equal(t, adoptionEpisodeID, row.EpisodeRef.EpisodeID)
			if tc.state == "firing" {
				require.Zero(t, writes, "a firing re-send changes nothing durable")
				require.EqualValues(t, 1, p.LifecycleSeq)
			} else {
				require.Equal(t, 1, writes, "exactly one resolve projection")
				require.EqualValues(t, 2, p.LifecycleSeq)
			}
			// The adopted member stays stable: no further adoption or projection.
			again, err := classify()
			require.NoError(t, err)
			require.Equal(t, p.EpisodeRef, again.EpisodeRef)
			_, after := j.row(fp)
			require.Equal(t, writes, after)
		})
	}
}

// TestOscarActionRestartResendKeepsExactIdentity covers the sources and journal
// states that must keep today's decision (AC-3, AC-4).
func TestOscarActionRestartResendKeepsExactIdentity(t *testing.T) {
	t.Parallel()
	managedKey := strings.Repeat("a", 64)
	labels := model.LabelSet{"alertname": "ReproX", "severity": "major"}
	fp := labels.Fingerprint().String()
	for _, tc := range []struct {
		name    string
		journal func(time.Time) EpisodeProjection
		source  func(time.Time) *alert.Alert
		want    func(*testing.T, *EpisodeProjection, error)
	}{
		{
			name:    "AC-3 journal episode resolved",
			journal: func(j time.Time) EpisodeProjection { return journalEpisode(fp, j, "resolved") },
			source: func(j time.Time) *alert.Alert {
				return alert.New(model.Alert{Labels: labels, StartsAt: j.Add(time.Minute), EndsAt: time.Now().Add(time.Hour)}, time.Now(), false)
			},
			want: func(t *testing.T, p *EpisodeProjection, err error) {
				require.NoError(t, err)
				require.Nil(t, p, "a new interval after a closed episode is new, as today")
			},
		},
		{
			name:    "AC-4 signed conversion capsule",
			journal: func(j time.Time) EpisodeProjection { return journalEpisode(fp, j, "firing") },
			source: func(j time.Time) *alert.Alert {
				return alert.New(model.Alert{Labels: labels, Annotations: model.LabelSet{conversionAnnotation: "capsule"}, StartsAt: j.Add(time.Minute), EndsAt: time.Now().Add(time.Hour)}, time.Now(), false)
			},
			want: func(t *testing.T, _ *EpisodeProjection, err error) { require.ErrorIs(t, err, reconcile) },
		},
		{
			name: "AC-4 managed receiver",
			journal: func(j time.Time) EpisodeProjection {
				p := journalEpisode(fp, j, "firing")
				p.ManagedOwner = &sourceOwner{EpisodeKey: managedKey, Generation: 1}
				return p
			},
			source: func(j time.Time) *alert.Alert {
				a := alert.New(model.Alert{Labels: labels, StartsAt: j.Add(time.Minute), EndsAt: time.Now().Add(time.Hour)}, time.Now(), false)
				a.ManagedReceiver, a.ManagedOperationKind = true, "update"
				a.ManagedMember = alert.ManagedMembership{Episode: managedKey, Generation: 1, Event: adoptionRowID, Digest: strings.Repeat("b", 64)}
				return a
			},
			want: func(t *testing.T, _ *EpisodeProjection, err error) { require.ErrorIs(t, err, reconcile) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			journalStart := adoptionStart()
			j := &adoptionJournal{rows: map[string]EpisodeProjection{fp: tc.journal(journalStart)}}
			o := restartedOwner(t, j)
			source := tc.source(journalStart)
			o.readSource = func(_, _ string, read func(*alert.Alert)) { read(source) }
			o.adoptStart = func(context.Context, *alert.Alert, time.Time) {
				t.Error("exact-identity source adopted a journal start")
			}
			p, err := o.ClassifyResident(t.Context(), 1, source)
			tc.want(t, p, err)
			_, writes := j.row(fp)
			require.Zero(t, writes)
		})
	}
}

// BenchmarkOscarActionAdoptionPath measures the mismatch-only cost: the
// predicate and the edge applied on the journal episode's variant.
func BenchmarkOscarActionAdoptionPath(b *testing.B) {
	now := time.Now()
	labels := model.LabelSet{"alertname": "ReproX", "severity": "major"}
	p := journalEpisode(labels.Fingerprint().String(), adoptionStart(), "firing")
	a := alert.New(model.Alert{Labels: labels, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour)}, now, false)
	o := newNativeActionOwner(defaultActionAuthority, nil, testActionDispatch{})
	b.Run("predicate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if adoptedStart(p, a, false).IsZero() {
				b.Fatal("not adopted")
			}
		}
	})
	b.Run("nextUpdate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := o.nextUpdate(p, actionEvent{a, false}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
