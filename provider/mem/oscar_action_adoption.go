// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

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
// It reports false, changing nothing, if current is no longer the member, is
// owned, managed, manual or signed, or would end before start. No I/O occurs.
func (a *Alerts) AdoptActionStart(ctx context.Context, current *alert.Alert, start time.Time) bool {
	stream := a.handoff.Load()
	var messages []*provider.Alert
	var targets []listeningAlerts
	if stream != nil {
		if err := stream.acquire(ctx, a.shutdown); err != nil {
			return false
		}
		defer func() { a.drain(stream, targets, messages) }()
	}
	a.mtx.Lock()
	defer a.mtx.Unlock()
	fp := current.Fingerprint()
	if old, err := a.alerts.Get(fp); err != nil || old != current || a.owners[fp] != "" ||
		current.ManagedReceiver || current.ManualEpisode != "" || current.Annotations[conversionAnnotation] != "" ||
		current.StartsAt.Equal(start) || current.EndsAt.Before(start) {
		return false
	}
	adopted := *current
	adopted.StartsAt = start
	if stream != nil {
		targets = a.subscribers()
		a.storeLocked(ctx, &messages, &adopted, true)
	} else {
		a.storeLocked(ctx, nil, &adopted, true)
	}
	return true
}
