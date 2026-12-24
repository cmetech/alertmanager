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

package oscarstate

import (
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
)

func textChange(n int) Change {
	return Change{Kind: Upsert, Alert: &alert.Alert{Alert: model.Alert{Annotations: model.LabelSet{"a": model.LabelValue(strings.Repeat("x", n-1))}}}}
}

func sequences(p Page) []uint64 {
	var got []uint64
	for _, c := range p.Changes {
		got = append(got, c.Sequence)
	}
	return got
}

// OSC-1761 AC-3: each row of the table "Positions" in the contract.
func TestTakePositionsAC3(t *testing.T) {
	t.Parallel()
	const all = 1 << 20
	f := NewBoundedFeed(3, all)
	at := func(sequence uint64) Cursor { return Cursor{Epoch: f.Cursor().Epoch, Sequence: sequence} }

	p := f.Take(Cursor{}, 10, all)
	require.True(t, p.Gap, "first read")
	require.Empty(t, p.Changes)
	require.Equal(t, at(0), p.Next)

	for range 2 {
		f.Publish(textChange(10))
	}
	p = f.Take(p.Next, 1, all)
	require.Equal(t, []uint64{1}, sequences(p))
	require.False(t, p.Gap)
	require.True(t, p.More)
	require.Equal(t, []uint64{1}, sequences(f.Take(at(0), 1, all)), "a lost answer is repeated")

	p = f.Take(at(1), 10, all)
	require.Equal(t, []uint64{2}, sequences(p))
	require.False(t, p.More)
	require.Equal(t, 10, f.text, "the confirmed change is freed")
	require.False(t, f.Take(at(1), 10, all).Gap, "the last confirmed position stays valid")

	// Nothing that is unknown may confirm anything.
	for name, c := range map[string]Cursor{"late request": at(0), "ahead": at(3), "other epoch": {Epoch: "old", Sequence: 2}, "none": {}} {
		p = f.Take(c, 10, all)
		require.True(t, p.Gap, name)
		require.Equal(t, []uint64{2}, sequences(p), name)
	}

	// A full ring pushes out the oldest: 2 is confirmed by nobody yet.
	for range 3 {
		f.Publish(textChange(10))
	}
	p = f.Take(at(2), 10, all)
	require.False(t, p.Gap, "2 was read, so nothing is missing")
	require.Equal(t, []uint64{3, 4, 5}, sequences(p))
	require.EqualValues(t, 1, p.Dropped)
	f.Publish(textChange(10))
	p = f.Take(at(2), 10, all)
	require.True(t, p.Gap)
	require.Equal(t, []uint64{4, 5, 6}, sequences(p))
	require.EqualValues(t, 2, p.Dropped)
	p = f.Take(p.Next, 10, all)
	require.False(t, p.Gap)
	require.Empty(t, p.Changes)
	require.Zero(t, f.text)
}

// OSC-1761 AC-3: text limits of the list and of one page.
func TestTakeTextLimitsAC3(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		publish []int
		held    []uint64
		pages   [][]uint64
	}{
		{"below", []int{49, 50}, []uint64{1, 2}, [][]uint64{{1}, {2}}},
		{"at", []int{50, 50}, []uint64{1, 2}, [][]uint64{{1}, {2}}},
		{"above", []int{50, 51}, []uint64{2}, [][]uint64{{2}}},
		{"page filled exactly", []int{20, 20, 20}, []uint64{1, 2, 3}, [][]uint64{{1, 2}, {3}}},
		{"large one alone in its page", []int{10, 80, 10}, []uint64{1, 2, 3}, [][]uint64{{1}, {2}, {3}}},
		{"larger than the list, alone", []int{500}, []uint64{1}, [][]uint64{{1}}},
		{"larger than the list, behind others", []int{10, 10, 500}, []uint64{3}, [][]uint64{{3}}},
		{"larger than the list, before another", []int{500, 10}, []uint64{2}, [][]uint64{{2}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := NewBoundedFeed(10, 100)
			for _, n := range tc.publish {
				f.Publish(textChange(n))
			}
			require.Equal(t, tc.held, sequences(f.Take(Cursor{}, 10, 1<<20)))
			next := Cursor{Epoch: f.Cursor().Epoch, Sequence: f.first}
			for i, want := range tc.pages {
				p := f.Take(next, 10, 40)
				require.Equal(t, want, sequences(p))
				require.Equal(t, i < len(tc.pages)-1, p.More)
				require.EqualValues(t, len(tc.publish)-len(tc.held), p.Dropped)
				require.Len(t, p.Changes[0].Alert.Annotations["a"], tc.publish[want[0]-1]-1, "complete")
				next = p.Next
			}
			f.Take(next, 10, 40)
			require.Zero(t, f.text)
		})
	}
}
