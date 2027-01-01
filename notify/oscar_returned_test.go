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

package notify

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/featurecontrol"
	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
)

// returnedFlush is the part of a group flush that knows what an integration was told.
type returnedFlush struct {
	log *nflog.Log
	ctx context.Context
}

func newReturnedFlush(t testing.TB) returnedFlush {
	log, err := nflog.New(nflog.Options{Retention: time.Hour, Logger: promslog.NewNopLogger(), Metrics: prometheus.NewRegistry()})
	require.NoError(t, err)
	return returnedFlush{log, WithRepeatInterval(WithGroupKey(context.Background(), "g"), time.Hour)}
}

// due says what an integration would send; accept writes that it took it.
func (f returnedFlush) due(t testing.TB, integration string, alerts ...*alert.Alert) (sent []*alert.Alert, accept func()) {
	recv := &nflogpb.Receiver{GroupName: "r", Integration: integration}
	ctx, sent, err := NewDedupStage(sendResolved(true), f.log, recv).Exec(f.ctx, promslog.NewNopLogger(), alerts...)
	require.NoError(t, err)
	return sent, func() {
		_, _, err := NewSetNotifiesStage(f.log, recv, featurecontrol.NoopFlags{}).Exec(ctx, promslog.NewNopLogger(), sent...)
		require.NoError(t, err)
	}
}

func returnedMember(name string, started, returned time.Time) *alert.Alert {
	a := alert.New(model.Alert{Labels: model.LabelSet{"alertname": model.LabelValue(name)}, StartsAt: started}, started, false)
	a.ReturnedAt = returned
	return a
}

// OSC-1487: a member that was cleared and came back between two flushes is told once to each integration.
func TestReturnedMemberIsToldOnce(t *testing.T) {
	t.Parallel()
	t0 := time.Now().Add(-time.Minute)
	f := newReturnedFlush(t)
	sent, accept := f.due(t, "a", returnedMember("A", t0, time.Time{}), returnedMember("B", t0, time.Time{}))
	require.Len(t, sent, 2)
	accept() // also what an entry from before the upgrade looks like
	sent, _ = f.due(t, "a", returnedMember("A", t0, time.Time{}), returnedMember("B", t0, time.Time{}))
	require.Empty(t, sent, "unchanged")
	sent, _ = f.due(t, "a", returnedMember("A", t0.Add(time.Second), time.Time{}), returnedMember("B", t0, time.Time{}))
	require.Empty(t, sent, "a new start alone is no return")

	back := returnedMember("A", t0.Add(time.Second), t0.Add(time.Second))
	sent, _ = f.due(t, "a", back, returnedMember("B", t0, time.Time{}))
	require.Len(t, sent, 2)
	sent, accept = f.due(t, "a", back, returnedMember("B", t0, time.Time{}))
	require.Len(t, sent, 2, "it was not accepted, so it stays due")
	accept()
	sent, _ = f.due(t, "a", back, returnedMember("B", t0, time.Time{}))
	require.Empty(t, sent, "told")
	sent, _ = f.due(t, "a", returnedMember("A", t0.Add(2*time.Second), t0.Add(2*time.Second)), returnedMember("B", t0, time.Time{}))
	require.Len(t, sent, 2, "it returned once more")

	over := returnedMember("A", t0.Add(3*time.Second), t0.Add(3*time.Second))
	over.EndsAt = t0.Add(4 * time.Second)
	sent, accept = f.due(t, "a", over, returnedMember("B", t0, time.Time{}))
	require.Len(t, sent, 2, "its end is sent")
	accept()
	sent, _ = f.due(t, "a", over, returnedMember("B", t0, time.Time{}))
	require.Empty(t, sent, "a member that ended again has not returned")
}

func TestReturnedMemberPerIntegration(t *testing.T) {
	t.Parallel()
	t0 := time.Now().Add(-time.Minute)
	f := newReturnedFlush(t)
	for _, i := range []string{"a", "b"} {
		_, accept := f.due(t, i, returnedMember("A", t0, time.Time{}))
		accept()
	}
	back := returnedMember("A", t0.Add(time.Second), t0.Add(time.Second))
	_, accept := f.due(t, "a", back)
	accept()
	sent, _ := f.due(t, "a", back)
	require.Empty(t, sent)
	sent, _ = f.due(t, "b", back)
	require.Len(t, sent, 1, "b has not accepted it")
}

// A peer that flushes later reads the entry of the first one, like for every other notification.
func TestReturnedMemberIsToldByOnePeer(t *testing.T) {
	t.Parallel()
	t0 := time.Now().Add(-time.Minute)
	one, two := newReturnedFlush(t), newReturnedFlush(t)
	var gossip [][]byte
	one.log.SetBroadcast(func(b []byte) { gossip = append(gossip, b) })
	_, accept := one.due(t, "a", returnedMember("A", t0, time.Time{}))
	accept()
	back := func() *alert.Alert { return returnedMember("A", t0.Add(time.Second), t0.Add(time.Second)) }
	for _, b := range gossip {
		require.NoError(t, two.log.Merge(b))
	}
	sent, _ := two.due(t, "a", back())
	require.Len(t, sent, 1, "the first peer has not told it")
	gossip = nil
	_, accept = one.due(t, "a", back())
	accept()
	for _, b := range gossip {
		require.NoError(t, two.log.Merge(b))
	}
	sent, _ = two.due(t, "a", back())
	require.Empty(t, sent)
}

// With alert actions on, the integration can accept some members and hold others.
func TestReturnedMemberThatIsHeldStaysDue(t *testing.T) {
	t.Parallel()
	t0 := time.Now().Add(-time.Minute)
	f := newReturnedFlush(t)
	_, accept := f.due(t, "a", returnedMember("A", t0, time.Time{}), returnedMember("B", t0, time.Time{}))
	accept()
	a, b := returnedMember("A", t0.Add(time.Second), t0.Add(time.Second)), returnedMember("B", t0.Add(time.Second), t0.Add(time.Second))
	var known []bool
	accepted := []*alert.Alert{a}
	f.ctx = WithOrdinaryReader(f.ctx, func(ctx context.Context, _, _ string, _ int, members []*alert.Alert, due func([]*alert.Alert) bool) (OrdinaryBatch, error) {
		known = nil
		ack, _, _ := OrdinaryLogBaseline(ctx)
		var out []*alert.Alert
		for _, m := range members {
			known = append(known, ack(m))
			if due([]*alert.Alert{m}) {
				out = append(out, m)
			}
		}
		return OrdinaryBatch{Members: out, LogMembers: func() ([]*alert.Alert, error) { return accepted, nil }}, nil
	})
	sent, accept := f.due(t, "a", a, b)
	require.Equal(t, []*alert.Alert{a, b}, sent)
	require.Equal(t, []bool{false, false}, known)
	accept()
	sent, accept = f.due(t, "a", a, b)
	require.Equal(t, []*alert.Alert{b}, sent, "the held one only")
	require.Equal(t, []bool{true, false}, known)
	accepted = []*alert.Alert{b}
	accept()
	sent, _ = f.due(t, "a", a, b)
	require.Empty(t, sent, "what was told before is kept")
}

// BenchmarkReturnedGroup is one flush of a group that one integration takes.
// The returned members return again before each flush, so each flush reports them.
func BenchmarkReturnedGroup(b *testing.B) {
	t0 := time.Now().Add(-time.Minute)
	for _, size := range []int{1, 100, 1000} {
		for _, returned := range []int{0, 1, size} {
			b.Run(fmt.Sprintf("alerts=%d/returned=%d", size, returned), func(b *testing.B) {
				f := newReturnedFlush(b)
				alerts := make([]*alert.Alert, size)
				for i := range alerts {
					var at time.Time
					if i < returned {
						at = t0
					}
					alerts[i] = returnedMember(fmt.Sprint(i), t0, at)
				}
				_, accept := f.due(b, "a", alerts...)
				accept()
				b.ReportAllocs()
				for n := time.Duration(1); b.Loop(); n++ {
					for _, a := range alerts[:min(returned, size)] {
						a.ReturnedAt = t0.Add(n)
					}
					sent, tell := f.due(b, "a", alerts...)
					if returned > 0 {
						require.Len(b, sent, size)
						accept = tell
					}
					accept()
				}
			})
		}
	}
}

// BenchmarkReturnedAcknowledged asks for each member whether it is acknowledged, as the
// action reader does, in a group whose members have all returned and been told.
func BenchmarkReturnedAcknowledged(b *testing.B) {
	t0 := time.Now().Add(-time.Minute)
	for _, size := range []int{100, 1000} {
		for _, returned := range []bool{false, true} {
			b.Run(fmt.Sprintf("alerts=%d/returned=%t", size, returned), func(b *testing.B) {
				f := newReturnedFlush(b)
				alerts := make([]*alert.Alert, size)
				for i := range alerts {
					alerts[i] = returnedMember(fmt.Sprint(i), t0, time.Time{})
					if returned {
						alerts[i].ReturnedAt = t0
					}
				}
				_, accept := f.due(b, "a", alerts...)
				accept()
				f.ctx = WithOrdinaryReader(f.ctx, func(ctx context.Context, _, _ string, _ int, members []*alert.Alert, _ func([]*alert.Alert) bool) (OrdinaryBatch, error) {
					ack, _, _ := OrdinaryLogBaseline(ctx)
					for _, m := range members {
						require.True(b, ack(m))
					}
					return OrdinaryBatch{}, nil
				})
				b.ReportAllocs()
				for b.Loop() {
					f.due(b, "a", alerts...)
				}
			})
		}
	}
}

// BenchmarkReturnedReported is one flush through an action reader that reports every member:
// each has returned since the last flush, is found not acknowledged, and is accepted and logged.
func BenchmarkReturnedReported(b *testing.B) {
	t0 := time.Now().Add(-time.Minute)
	for _, size := range []int{100, 1000} {
		b.Run(fmt.Sprintf("alerts=%d", size), func(b *testing.B) {
			f := newReturnedFlush(b)
			alerts := make([]*alert.Alert, size)
			for i := range alerts {
				alerts[i] = returnedMember(fmt.Sprint(i), t0, time.Time{})
			}
			_, accept := f.due(b, "a", alerts...)
			accept()
			f.ctx = WithOrdinaryReader(f.ctx, func(ctx context.Context, _, _ string, _ int, members []*alert.Alert, _ func([]*alert.Alert) bool) (OrdinaryBatch, error) {
				ack, _, _ := OrdinaryLogBaseline(ctx)
				out := slices.DeleteFunc(slices.Clone(members), ack)
				return OrdinaryBatch{Members: out, LogMembers: func() ([]*alert.Alert, error) { return out, nil }}, nil
			})
			b.ReportAllocs()
			for n := time.Duration(1); b.Loop(); n++ {
				for _, a := range alerts {
					a.ReturnedAt = t0.Add(n)
				}
				sent, tell := f.due(b, "a", alerts...)
				require.Len(b, sent, size)
				tell()
			}
		})
	}
}
