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

// Package oscarstate implements the bounded native alert feed. The arrival list
// of the sync service uses Take; Read serves only the proof tools.
// It never acquires a provider lock or performs I/O during publication.
package oscarstate

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/alertmanager/alert"
)

// Cursor identifies a committed position within one source process.
type Cursor struct {
	Epoch    string `json:"epoch"`
	Sequence uint64 `json:"sequence"`
}

// Kind identifies a provider mutation.
type Kind string

const (
	Upsert Kind = "upsert"
	Delete Kind = "delete"
)

// Change owns a copy of the stored native alert for an upsert.
type Change struct {
	Sequence    uint64            `json:"sequence"`
	PublishedAt time.Time         `json:"publishedAt"`
	Kind        Kind              `json:"kind"`
	Fingerprint model.Fingerprint `json:"fingerprint"`
	Alert       *alert.Alert      `json:"alert,omitempty"`
	// Restored marks an alert that was loaded again and is not a new arrival.
	Restored bool `json:"restored,omitempty"`

	text int
}

// Batch advances Continue only through delivered changes, independently of Head.
type Batch struct {
	Changes     []Change  `json:"changes"`
	Continue    Cursor    `json:"continue"`
	Head        Cursor    `json:"head"`
	HeadAt      time.Time `json:"headAt"`
	HeartbeatAt time.Time `json:"heartbeatAt"`
}

var (
	ErrEpoch  = errors.New("source epoch changed; snapshot required")
	ErrFuture = errors.New("cursor is ahead of source")
	ErrGap    = errors.New("changes evicted; snapshot required")
)

// Feed retains a fixed number of changes. Lock order is provider then feed.
type Feed struct {
	mu                  sync.Mutex
	ring                []Change
	head                Cursor
	headAt, heartbeatAt time.Time
	first               uint64 // Last sequence no longer held.
	text, maxText       int
	dropped             uint64
}

// NewFeed creates a ring. Empty epoch generates a random process epoch; explicit
// epochs support deterministic tests and must never be reused across restarts.
func NewFeed(capacity int, epoch string) *Feed {
	if capacity <= 0 {
		panic("feed capacity must be positive")
	}
	if epoch == "" {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			panic(err)
		}
		epoch = hex.EncodeToString(b[:])
	}
	return &Feed{ring: make([]Change, capacity), head: Cursor{Epoch: epoch}}
}

// NewBoundedFeed also limits the held text in bytes. The newest change is
// always kept, even when it alone is larger.
func NewBoundedFeed(capacity, maxText int) *Feed {
	f := NewFeed(capacity, "")
	f.maxText = maxText
	return f
}

// CopyAlert returns an independently owned native alert, preserving its fingerprint.
func CopyAlert(a *alert.Alert) *alert.Alert {
	if a == nil {
		return nil
	}
	c := *a
	c.Labels = a.Labels.Clone()
	c.Annotations = a.Annotations.Clone()
	return &c
}

func textSize(a *alert.Alert) int {
	if a == nil {
		return 0
	}
	n := len(a.GeneratorURL)
	for k, v := range a.Labels {
		n += len(k) + len(v)
	}
	for k, v := range a.Annotations {
		n += len(k) + len(v)
	}
	return n
}

// free forgets the oldest held change. The caller holds the mutex.
func (f *Feed) free() {
	oldest := &f.ring[f.first%uint64(len(f.ring))]
	f.text -= oldest.text
	*oldest = Change{}
	f.first++
}

// Publish assigns time and sequence and evicts the oldest entries over a limit.
func (f *Feed) Publish(c Change) {
	c.Alert = CopyAlert(c.Alert)
	c.text = textSize(c.Alert)
	f.mu.Lock()
	defer f.mu.Unlock()
	for held := f.head.Sequence - f.first; held > 0 && (held == uint64(len(f.ring)) || f.maxText > 0 && f.text+c.text > f.maxText); held-- {
		f.free()
		f.dropped++
	}
	f.text += c.text
	f.head.Sequence++
	c.Sequence = f.head.Sequence
	c.PublishedAt = time.Now().UTC()
	f.ring[(c.Sequence-1)%uint64(len(f.ring))] = c
	f.headAt = c.PublishedAt
}

// Cursor returns the current source head.
func (f *Feed) Cursor() Cursor { f.mu.Lock(); defer f.mu.Unlock(); return f.head }

// Heartbeat records provider-confirmed contact, without creating a change.
func (f *Feed) Heartbeat(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if now.After(f.heartbeatAt) {
		f.heartbeatAt = now.UTC()
	}
}

// Read returns at most limit changes, each with independent payload ownership.
func (f *Feed) Read(after Cursor, limit int) (Batch, error) {
	return f.read(after, limit, CopyAlert)
}

func (f *Feed) read(after Cursor, limit int, copyPayload func(*alert.Alert) *alert.Alert) (Batch, error) {
	batch, err := f.readRetained(after, limit)
	if err != nil {
		return batch, err
	}
	// Publish owns immutable payloads. Ring eviction replaces pointers rather
	// than mutating payloads, so copying after unlock remains safe on wraparound.
	for i := range batch.Changes {
		batch.Changes[i].Alert = copyPayload(batch.Changes[i].Alert)
	}
	return batch, nil
}

// readRetained captures metadata and value copies under the feed mutex. Its
// private payload references must be cloned before returning to consumers.
func (f *Feed) readRetained(after Cursor, limit int) (Batch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b := Batch{Continue: after, Head: f.head, HeadAt: f.headAt, HeartbeatAt: f.heartbeatAt, Changes: []Change{}}
	if after.Epoch != f.head.Epoch {
		return b, ErrEpoch
	}
	if after.Sequence > f.head.Sequence {
		return b, ErrFuture
	}
	if after.Sequence < f.first {
		return b, ErrGap
	}
	if limit <= 0 {
		return b, errors.New("limit must be positive")
	}
	count := min(uint64(limit), f.head.Sequence-after.Sequence)
	for i := range count {
		c := f.ring[(after.Sequence+i)%uint64(len(f.ring))]
		b.Changes = append(b.Changes, c)
		b.Continue.Sequence = c.Sequence
	}
	return b, nil
}

// Page is one answer of Take. Next is the position to confirm with.
type Page struct {
	Changes []Change
	Next    Cursor
	Gap     bool   // Changes may be missing before this page.
	More    bool   // Other changes wait behind this page.
	Dropped uint64 // Unconfirmed changes evicted since the feed began.
}

// Take confirms and frees every change up to after, then returns the following
// ones: at most limit changes, and at most maxText bytes unless the first one
// alone is larger. A position that this feed does not hold confirms nothing;
// the page then starts at the oldest held change and reports a gap.
// The payloads are shared and must not be modified.
func (f *Feed) Take(after Cursor, limit, maxText int) Page {
	f.mu.Lock()
	held := f.head.Sequence - f.first
	f.mu.Unlock()
	// Publish waits for the lock, so take must not allocate. One place is for a
	// change that arrives now: a page is never empty while changes wait.
	return f.take(after, make([]Change, 0, min(uint64(limit), held+1)), maxText)
}

// take fills changes up to its capacity.
func (f *Feed) take(after Cursor, changes []Change, maxText int) Page {
	f.mu.Lock()
	defer f.mu.Unlock()
	gap := after.Epoch != f.head.Epoch || after.Sequence < f.first || after.Sequence > f.head.Sequence
	if !gap {
		for f.first < after.Sequence {
			f.free()
		}
	}
	p := Page{Changes: changes, Next: Cursor{Epoch: f.head.Epoch, Sequence: f.first}, Gap: gap, Dropped: f.dropped}
	for text := 0; len(p.Changes) < cap(p.Changes) && p.Next.Sequence < f.head.Sequence; p.Next.Sequence++ {
		c := f.ring[p.Next.Sequence%uint64(len(f.ring))]
		if text += c.text; text > maxText && len(p.Changes) > 0 {
			break
		}
		p.Changes = append(p.Changes, c)
	}
	p.More = p.Next.Sequence < f.head.Sequence
	return p
}
