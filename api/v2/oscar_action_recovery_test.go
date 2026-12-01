// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package v2

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/alert"
)

// journalFixture serves a lease and a large retained membership the way OSCAR's
// recover command pages it: ordered keys after the cursor, at most the requested limit.
type journalFixture struct {
	keys     int
	epoch    atomic.Uint64
	renewals atomic.Int64
	pages    atomic.Int64
	limit    atomic.Value // last requested membership page size
	owner    func() *nativeActionOwner
}

func (f *journalFixture) call(_ context.Context, cmd string, args map[string]any, out any) error {
	switch cmd {
	case "acquire-authority", "renew-authority":
		if cmd == "renew-authority" {
			f.renewals.Add(1)
		}
		o := f.owner()
		l := actionLease{Protocol: "native-action-store-v1", RecoverySelectors: 1, TerminalObservations: 2, RecipientBinding: recipientBinding, RecipientKey: strings.Repeat("ab", 32), OwnerID: o.owner, AuthorityID: o.authority, Epoch: f.epoch.Load(), ExpiresAt: time.Now().Add(30 * time.Second), RenewSeconds: 10}
		b, err := json.Marshal(l)
		if err != nil {
			return err
		}
		return json.Unmarshal(b, out)
	case "recover":
	default:
		return unavailable
	}
	f.pages.Add(1)
	if args["projection"] == "membership" {
		f.limit.Store(args["limit"])
	}
	switch args["projection"] {
	case "episodes":
		*out.(*[]EpisodeProjection) = []EpisodeProjection{}
	case "operations":
		*out.(*[]ActionResultV1) = []ActionResultV1{}
	case "membership":
		next := 1
		if after, ok := args["after_key"].(string); ok {
			n, err := strconv.ParseUint(after, 16, 64)
			if err != nil {
				return err
			}
			next = int(n) + 1
		}
		page := []string{}
		for k := next; k <= f.keys && len(page) < args["limit"].(int); k++ {
			page = append(page, fmt.Sprintf("%016x", k))
		}
		*out.(*[]string) = page
	default:
		return unavailable
	}
	return nil
}

// syncBuffer lets the maintain goroutines log while the test reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// AC-1, AC-2, AC-5: with tens of thousands of retained keys, boot recovery and the
// re-scan after a lease-epoch change each finish in one maintain turn instead of one
// page per second, and each logs one start and one completion line.
func TestOscarActionRecoveryReadsPagesBackToBack(t *testing.T) {
	t.Parallel()
	const keys = 54321 // homelab holds about 54,000 retained source keys
	f := &journalFixture{keys: keys}
	f.epoch.Store(1)
	o := newNativeActionOwner(defaultActionAuthority, actionRPCFunc(f.call), testActionDispatch{})
	f.owner = func() *nativeActionOwner { return o }
	var logs syncBuffer
	o.logger = slog.New(slog.NewTextHandler(&logs, nil))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	start := time.Now()
	go func() { defer close(done); o.maintain(ctx) }()
	defer func() { cancel(); <-done }()

	// The first maintain tick is 1 s after start; one page per tick would need ~545 s.
	require.Eventually(t, o.ready, 5*time.Second, 5*time.Millisecond, "boot recovery should not wait a tick per page")
	t.Logf("boot recovery of %d keys ready after %v (%d journal pages)", keys, time.Since(start), f.pages.Load())
	require.Equal(t, 100, f.limit.Load(), "AC-4: membership pages use OSCAR's cap")
	wantPages := 1 + keys/100 + 1 // one firing page, full key pages and the short last page
	require.Equal(t, 1, strings.Count(logs.String(), "native action recovery started"))
	require.Equal(t, 1, strings.Count(logs.String(), "native action recovery complete"))
	require.Contains(t, logs.String(), fmt.Sprintf(`msg="native action recovery complete" epoch=1 pages=%d keys=%d`, wantPages, keys))

	// AC-2: the lease lapses and is reacquired under a new epoch.
	f.epoch.Store(2)
	o.mu.Lock()
	o.lease.ExpiresAt = time.Time{}
	o.mu.Unlock()
	require.NoError(t, o.leaseTick(ctx))
	require.False(t, o.ready(), "a new epoch must re-scan before entry")
	rescan := time.Now()
	require.Eventually(t, o.ready, 3*time.Second, 5*time.Millisecond, "the re-scan should finish in one turn")
	t.Logf("epoch re-scan ready after %v", time.Since(rescan))
	require.Equal(t, 2, strings.Count(logs.String(), "native action recovery started"))
	require.Equal(t, 2, strings.Count(logs.String(), "native action recovery complete"))
	require.Contains(t, logs.String(), fmt.Sprintf(`msg="native action recovery complete" epoch=2 pages=%d keys=%d`, wantPages, keys))
}

// AC-4: a membership page over the requested cap, or a malformed key, is still refused
// and leaves recovery incomplete.
func TestOscarActionRecoveryRefusesOversizedAndMalformedKeyPages(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		page []string
		want error
	}{
		"oversized": {page: make([]string, 101), want: unavailable},
		"malformed": {page: []string{"not-a-key"}, want: reconcile},
		"unordered": {page: []string{"0000000000000002", "0000000000000001"}, want: reconcile},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for i := range tc.page {
				if tc.page[i] == "" {
					tc.page[i] = fmt.Sprintf("%016x", i+1)
				}
			}
			o := newNativeActionOwner(defaultActionAuthority, actionRPCFunc(func(_ context.Context, _ string, args map[string]any, out any) error {
				if args["projection"] == "episodes" {
					*out.(*[]EpisodeProjection) = []EpisodeProjection{}
					return nil
				}
				require.Equal(t, 100, args["limit"])
				*out.(*[]string) = tc.page
				return nil
			}), testActionDispatch{})
			o.lease = actionLease{Epoch: 1, ExpiresAt: time.Now().Add(time.Hour)}
			require.ErrorIs(t, o.recoverEpisodes(t.Context(), 1), tc.want)
			require.False(t, o.bootCursor.keysDone)
		})
	}
}

// The scan holds no lock across a journal page, so lease renewal proceeds while a
// page is in flight, and a lapse during the scan stops it at the next page.
func TestOscarActionRecoveryScanDoesNotStarveRenewal(t *testing.T) {
	t.Parallel()
	f := &journalFixture{keys: 1000}
	f.epoch.Store(1)
	inPage, release := make(chan struct{}), make(chan struct{})
	var o *nativeActionOwner
	var once sync.Once
	o = newNativeActionOwner(defaultActionAuthority, actionRPCFunc(func(ctx context.Context, cmd string, args map[string]any, out any) error {
		if cmd == "recover" && args["projection"] == "membership" && args["after_key"] != nil {
			err := f.call(ctx, cmd, args, out)
			once.Do(func() { close(inPage); <-release })
			return err
		}
		return f.call(ctx, cmd, args, out)
	}), testActionDispatch{})
	f.owner = func() *nativeActionOwner { return o }
	require.NoError(t, o.leaseTick(t.Context()))
	result := make(chan error, 1)
	go func() { result <- o.recoverAuthority(t.Context(), 1) }()
	select {
	case <-inPage:
	case err := <-result:
		t.Fatalf("recovery returned after one page: %v", err)
	}
	renewed := make(chan error, 1)
	go func() { renewed <- o.leaseTick(t.Context()) }()
	select {
	case err := <-renewed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("lease renewal blocked behind a recovery page")
	}
	require.EqualValues(t, 2, f.renewals.Load())
	// A lapse while the page is in flight fences the rest of the scan.
	o.mu.Lock()
	o.lease.ExpiresAt = time.Time{}
	o.mu.Unlock()
	pages := f.pages.Load()
	close(release)
	require.ErrorIs(t, <-result, unavailable)
	require.Equal(t, pages, f.pages.Load(), "no page is read after the lease lapsed")
	require.False(t, o.ready())
}

// AC-3: a lapse while a firing-episode page is in flight fences that page's rows and
// every later page; the per-page epoch check is the only fence in that loop.
func TestOscarActionRecoveryFencesFiringPageAfterLapse(t *testing.T) {
	t.Parallel()
	var o *nativeActionOwner
	var pages int
	o = newNativeActionOwner(defaultActionAuthority, actionRPCFunc(func(_ context.Context, _ string, args map[string]any, out any) error {
		require.Equal(t, "episodes", args["projection"], "no membership page after the lapse")
		require.Zero(t, pages, "no page is read after the lease lapsed")
		pages++
		rows := make([]EpisodeProjection, 100)
		for i := range rows {
			rows[i] = EpisodeProjection{ID: fmt.Sprintf("00000000-0000-4000-8000-%012x", pages*1000+i), episodeUpdate: episodeUpdate{
				EpisodeRef:    EpisodeRef{AuthorityID: defaultActionAuthority, EpisodeID: fmt.Sprintf("22222222-2222-4222-8222-%012x", pages*1000+i), Generation: 1, VariantRevision: 1},
				NativeVariant: alert.NativeVariant{Fingerprint: fmt.Sprintf("%016x", pages*1000+i), StartsAt: "2026-11-30T00:00:00Z"}, ActiveSince: "2026-11-30T00:00:00Z", LifecycleSeq: 1, State: "firing", SourceSeverity: "major",
			}}
		}
		*out.(*[]EpisodeProjection) = rows
		o.mu.Lock()
		o.lease.ExpiresAt = time.Time{}
		o.mu.Unlock()
		return nil
	}), testActionDispatch{})
	o.lease = actionLease{Epoch: 1, ExpiresAt: time.Now().Add(time.Hour)}
	require.ErrorIs(t, o.recoverEpisodes(t.Context(), 1), unavailable)
	require.Equal(t, 1, pages)
	require.Empty(t, o.byKey, "no row of the fenced page is restored")
}

// scanFault runs the membership scan of a 1,000-key journal and lets the test act while
// the given page is in flight; it records every membership cursor.
func scanFault(t *testing.T, page int, fault func(*nativeActionOwner)) (*nativeActionOwner, *[]string) {
	f := &journalFixture{keys: 1000}
	cursors := &[]string{}
	var o *nativeActionOwner
	o = newNativeActionOwner(defaultActionAuthority, actionRPCFunc(func(ctx context.Context, cmd string, args map[string]any, out any) error {
		if args["projection"] == "membership" {
			after, _ := args["after_key"].(string)
			*cursors = append(*cursors, after)
			if len(*cursors) == page {
				fault(o)
			}
		}
		return f.call(ctx, cmd, args, out)
	}), testActionDispatch{})
	o.lease = actionLease{Epoch: 1, ExpiresAt: time.Now().Add(time.Hour)}
	return o, cursors
}

// AC-3: a local lapse in the middle of the looping key scan, with the epoch unchanged,
// fences the in-flight page but keeps the pages already applied.
func TestOscarActionRecoverySameEpochLapseKeepsProgress(t *testing.T) {
	t.Parallel()
	o, cursors := scanFault(t, 3, func(o *nativeActionOwner) {
		o.mu.Lock()
		o.lease.ExpiresAt = time.Time{}
		o.mu.Unlock()
	})
	require.ErrorIs(t, o.recoverEpisodes(t.Context(), 1), unavailable)
	o.lease.ExpiresAt = time.Now().Add(time.Hour) // reacquired under the same epoch
	require.NoError(t, o.recoverEpisodes(t.Context(), 1))
	require.Equal(t, fmt.Sprintf("%016x", 200), (*cursors)[3], "the scan resumes after the last applied page")
	bucket, bit := membershipBit(sourceKey("", fmt.Sprintf("%016x", 1000)))
	require.NotZero(t, o.terminalMembership[bucket]&bit)
}

// AC-2/AC-3: an epoch swap in the middle of the looping key scan fences the rest of the
// old epoch's scan; the new epoch starts its own scan from the beginning.
func TestOscarActionRecoveryEpochSwapMidKeyScan(t *testing.T) {
	t.Parallel()
	o, cursors := scanFault(t, 3, func(o *nativeActionOwner) {
		o.mu.Lock()
		o.lease.Epoch = 2
		o.mu.Unlock()
	})
	require.ErrorIs(t, o.recoverEpisodes(t.Context(), 1), unavailable)
	require.Len(t, *cursors, 3, "no page is read after the swap")
	var applied [1 << 16]uint64 // the two pages read before the swap
	for k := 1; k <= 200; k++ {
		bucket, bit := membershipBit(sourceKey("", fmt.Sprintf("%016x", k)))
		applied[bucket] |= bit
	}
	require.Equal(t, applied, o.terminalMembership, "the in-flight page is not applied")
	require.NoError(t, o.recoverEpisodes(t.Context(), 2))
	require.Equal(t, "", (*cursors)[3], "the new epoch starts its own scan")
	require.Len(t, *cursors, 3+11)
}

// AC-5: completion is logged once, only when recovery is published, even when the
// operation page fails or the lease lapses after the last key page.
func TestOscarActionRecoveryLogsCompletionOnceWhenReady(t *testing.T) {
	t.Parallel()
	f := &journalFixture{keys: 250}
	var o *nativeActionOwner
	failed := false
	o = newNativeActionOwner(defaultActionAuthority, actionRPCFunc(func(ctx context.Context, cmd string, args map[string]any, out any) error {
		if args["projection"] == "operations" && !failed {
			failed = true
			o.mu.Lock()
			o.lease.ExpiresAt = time.Time{}
			o.mu.Unlock()
			return unavailable
		}
		return f.call(ctx, cmd, args, out)
	}), testActionDispatch{})
	var logs syncBuffer
	o.logger = slog.New(slog.NewTextHandler(&logs, nil))
	o.lease = actionLease{Epoch: 1, ExpiresAt: time.Now().Add(time.Hour)}
	require.Error(t, o.recoverAuthority(t.Context(), 1))
	require.False(t, o.ready())
	require.NotContains(t, logs.String(), "native action recovery complete", "nothing is published yet")
	o.lease.ExpiresAt = time.Now().Add(time.Hour) // the same epoch is reacquired
	require.NoError(t, o.recoverAuthority(t.Context(), 1))
	require.True(t, o.ready())
	o.recovered = false // a same-epoch re-recovery, e.g. after a rejected renewal
	require.NoError(t, o.recoverAuthority(t.Context(), 1))
	require.Equal(t, 1, strings.Count(logs.String(), "native action recovery complete"))
	require.Contains(t, logs.String(), `msg="native action recovery complete" epoch=1 pages=4 keys=250`)
}
