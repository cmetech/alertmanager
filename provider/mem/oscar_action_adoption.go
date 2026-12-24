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
	"context"
	"time"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/provider"
)

// AdoptActionStart replaces the exact current ordinary member with a copy that
// carries the native journal's start for the same open episode. It is what an
// upstream merge would have kept had the earlier member still been resident.
// It changes nothing if current is no longer the unowned member or would end
// before start. The caller decides which members qualify. No I/O occurs.
func (a *Alerts) AdoptActionStart(ctx context.Context, current *alert.Alert, start time.Time) {
	stream := a.handoff.Load()
	var messages []*provider.Alert
	var targets []listeningAlerts
	if stream != nil {
		if err := stream.acquire(ctx, a.shutdown); err != nil {
			return
		}
		defer func() { a.drain(stream, targets, messages) }()
	}
	a.mtx.Lock()
	defer a.mtx.Unlock()
	fp := current.Fingerprint()
	if old, err := a.alerts.Get(fp); err != nil || old != current || a.owners[fp] != "" || current.EndsAt.Before(start) {
		return
	}
	adopted := *current
	adopted.StartsAt = start
	var sink *[]*provider.Alert
	if stream != nil {
		targets, sink = a.subscribers(), &messages
	}
	a.storeLocked(provider.WithRestored(ctx), sink, &adopted, true)
}
