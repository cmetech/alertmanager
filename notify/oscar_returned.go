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
	"encoding/json"
	"slices"

	"github.com/prometheus/common/model"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
)

// returnsTold holds, in a group's log entry for one integration, the returns
// (alert.ReturnedAt) that the integration accepted. The entry itself knows
// labels only, so an alert that was cleared and came back between two flushes
// looks unchanged to it.
const returnsTold = "oscarReturnsTold"

type returns map[model.Fingerprint]int64

func returnsIn(data *nflog.Store) (r returns) {
	if s, ok := data.GetStr(returnsTold); ok {
		_ = json.Unmarshal([]byte(s), &r) // unreadable counts as not told
	}
	return r
}

// untold reports whether a firing member returned after a clear and is not noted.
func (told returns) untold(m *alert.Alert) bool {
	s := m.ProviderSource()
	if s.ReturnedAt.IsZero() || m.Resolved() {
		return false
	}
	at, ok := told[s.Fingerprint()]
	return !ok || at != s.ReturnedAt.UnixNano()
}

// returnUntold reports whether a member returned and the integration of this
// entry has not been told. It reads the entry only when a member has returned.
func returnUntold(entry *nflogpb.Entry, members ...*alert.Alert) bool {
	returned := func(m *alert.Alert) bool { return returns(nil).untold(m) }
	return slices.ContainsFunc(members, returned) && slices.ContainsFunc(members, returnsIn(nflog.NewStore(entry)).untold)
}

// tellReturns notes the returns among the accepted members and keeps what was
// noted before for the rest of the group.
func tellReturns(store *nflog.Store, group, accepted []*alert.Alert) {
	if store == nil {
		return
	}
	before, now := returnsIn(store), returns{}
	for _, m := range group {
		if at, ok := before[m.ProviderSource().Fingerprint()]; ok {
			now[m.ProviderSource().Fingerprint()] = at
		}
	}
	for _, m := range accepted {
		if s := m.ProviderSource(); !s.ReturnedAt.IsZero() && !m.Resolved() {
			now[s.Fingerprint()] = s.ReturnedAt.UnixNano()
		}
	}
	if len(now) == 0 {
		store.Delete(returnsTold)
		return
	}
	s, _ := json.Marshal(now)
	store.SetStr(returnsTold, string(s))
}
