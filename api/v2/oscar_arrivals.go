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
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/oscarstate"
	"github.com/prometheus/alertmanager/provider"
	"github.com/prometheus/alertmanager/provider/mem"
)

// ArrivalsPath serves the list of accepted alerts to the OSCAR sync service.
// The contract is in doc/oscar-arrivals.md.
const ArrivalsPath = "/api/v2/oscar/arrivals"

const (
	oscarArrivalsHeader = "X-Oscar-Arrivals-Key"
	arrivalsIdle        = time.Minute
	arrivalsHeld        = 10_000
	arrivalsHeldText    = 32 << 20
	arrivalsPage        = 500
	arrivalsPageText    = 4 << 20
)

type stateObservable interface{ SetStateObserver(mem.StateObserver) }

// arrivals keeps a list only while the sync service reads it. Its mutex is taken
// before the one of the store; the observer takes neither.
type arrivals struct {
	store  stateObservable
	key    []byte
	logger *slog.Logger

	mu    sync.Mutex
	feed  *oscarstate.Feed
	timer *time.Timer
	last  time.Time
}

type arrival struct {
	Sequence     uint64         `json:"sequence"`
	StoredAt     time.Time      `json:"storedAt"`
	Restored     bool           `json:"restored"`
	Fingerprint  string         `json:"fingerprint"`
	Labels       model.LabelSet `json:"labels"`
	Annotations  model.LabelSet `json:"annotations"`
	StartsAt     time.Time      `json:"startsAt"`
	EndsAt       time.Time      `json:"endsAt"`
	UpdatedAt    time.Time      `json:"updatedAt"`
	GeneratorURL string         `json:"generatorURL"`
	Timeout      bool           `json:"timeout"`
}

type arrivalsAnswer struct {
	Epoch   string    `json:"epoch"`
	Next    uint64    `json:"next"`
	Gap     bool      `json:"gap"`
	More    bool      `json:"more"`
	Dropped uint64    `json:"dropped"`
	Alerts  []arrival `json:"alerts"`
}

// arrivalsObserver notes stored alerts. Garbage collection makes no entries: many
// ended alerts at once would push out new ones.
type arrivalsObserver struct{ feed *oscarstate.Feed }

func (o arrivalsObserver) Upserted(a *alert.Alert, restored bool) {
	o.feed.Publish(oscarstate.Change{Kind: oscarstate.Upsert, Fingerprint: a.Fingerprint(), Alert: a, Restored: restored})
}

func (arrivalsObserver) Deleted(*alert.Alert) {}

// NewArrivals returns the handler of ArrivalsPath.
func NewArrivals(alerts provider.Alerts, key []byte, logger *slog.Logger) (http.Handler, error) {
	store, ok := alerts.(stateObservable)
	if !ok || len(key) < 32 {
		return nil, errors.New("invalid arrival list configuration")
	}
	return &arrivals{store: store, key: key, logger: logger}, nil
}

func (l *arrivals) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if subtle.ConstantTimeCompare([]byte(r.Header.Get(oscarArrivalsHeader)), l.key) != 1 {
		http.Error(w, "arrival list access forbidden", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	after := oscarstate.Cursor{Epoch: query.Get("epoch")}
	if err == nil && query.Has("after") {
		after.Sequence, err = strconv.ParseUint(query.Get("after"), 10, 64)
	}
	if err != nil {
		http.Error(w, "after must be a whole number", http.StatusBadRequest)
		return
	}
	page := l.open().Take(after, arrivalsPage, arrivalsPageText)
	answer := arrivalsAnswer{Epoch: page.Next.Epoch, Next: page.Next.Sequence, Gap: page.Gap, More: page.More, Dropped: page.Dropped, Alerts: make([]arrival, len(page.Changes))}
	for i, c := range page.Changes {
		answer.Alerts[i] = arrival{
			Sequence: c.Sequence, StoredAt: c.PublishedAt, Restored: c.Restored, Fingerprint: c.Fingerprint.String(),
			Labels: c.Alert.Labels, Annotations: c.Alert.Annotations, StartsAt: c.Alert.StartsAt, EndsAt: c.Alert.EndsAt,
			UpdatedAt: c.Alert.UpdatedAt, GeneratorURL: c.Alert.GeneratorURL, Timeout: c.Alert.Timeout,
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(answer)
}

// open returns the list and puts off its end. It begins one when there is none
// or when the timer is late to end the old one.
func (l *arrivals) open() *oscarstate.Feed {
	l.mu.Lock()
	defer l.mu.Unlock()
	idle := time.Since(l.last)
	l.last = time.Now()
	if l.feed != nil {
		if idle < arrivalsIdle {
			l.timer.Reset(arrivalsIdle)
			return l.feed
		}
		l.timer.Stop()
	}
	l.feed = oscarstate.NewBoundedFeed(arrivalsHeld, arrivalsHeldText)
	l.store.SetStateObserver(arrivalsObserver{l.feed})
	l.timer = time.AfterFunc(arrivalsIdle, l.expire)
	l.logger.Info("Arrival list on")
	return l.feed
}

func (l *arrivals) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	// A read that came while this call waited has set the timer again.
	if time.Since(l.last) < arrivalsIdle {
		return
	}
	l.store.SetStateObserver(nil)
	l.feed = nil
	l.logger.Info("Arrival list off, no reader")
}
