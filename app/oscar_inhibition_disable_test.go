// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// Turning managed inhibition off (no key flag) must stop applying the stored
// managed overlay without touching it, so re-enabling applies it again.
func TestManagedInhibitionDisabledIgnoresStoredOverlay(t *testing.T) {
	base := testOptions(t)
	key := []byte("dedicated-secret")
	start := func(key []byte, logs *bytes.Buffer) (*App, *prometheus.Registry) {
		opts := testOptions(t)
		opts.ConfigFile, opts.DataDir = base.ConfigFile, base.DataDir
		opts.InhibitionKey = key
		reg := prometheus.NewRegistry()
		opts.Registerer = reg
		if logs != nil {
			opts.Logger = slog.New(slog.NewTextHandler(logs, nil))
		}
		a, err := New(opts)
		require.NoError(t, err)
		return a, reg
	}
	rules := func(reg *prometheus.Registry) float64 {
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if f.GetName() == "alertmanager_inhibition_rules" {
				return f.GetMetric()[0].GetGauge().GetValue()
			}
		}
		t.Fatal("inhibition rule gauge missing")
		return 0
	}

	a, reg := start(key, nil)
	h := a.servers[0].Handler
	status := httptest.NewRequest(http.MethodGet, "http://native/api/v2/oscar/inhibition/status", nil)
	status.Header.Set("X-Oscar-Inhibition-Key", string(key))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, status)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	put := httptest.NewRequest(http.MethodPut, "http://native/api/v2/oscar/inhibition/rules", bytes.NewBufferString(
		`{"rules":[{"name":"oscar-inh-1-r1","source_matchers":[{"label":"severity","operator":"=","value":"critical"}],"target_matchers":[{"label":"severity","operator":"=","value":"minor"}],"equal":["cluster"]}]}`))
	put.Header.Set("X-Oscar-Inhibition-Key", string(key))
	put.Header.Set("If-Match", w.Header().Get("ETag"))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, put)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, 1.0, rules(reg))
	require.NoError(t, a.Stop(t.Context()))
	overlay := filepath.Join(base.DataDir, "oscar-inhibition.json")
	stored, err := os.ReadFile(overlay)
	require.NoError(t, err)

	var logs bytes.Buffer
	a, reg = start(nil, &logs)
	require.Equal(t, 0.0, rules(reg), "stored managed rules must not apply without the key flag")
	require.Equal(t, 1, bytes.Count(logs.Bytes(), []byte("ignoring stored OSCAR-managed inhibit rules")), logs.String())
	require.Contains(t, logs.String(), "rules=1")
	require.NoError(t, a.Stop(t.Context()))
	after, err := os.ReadFile(overlay)
	require.NoError(t, err)
	require.Equal(t, stored, after, "the stored overlay stays untouched")

	a, reg = start(key, nil)
	require.Equal(t, 1.0, rules(reg), "re-enabling applies the stored overlay again")
	require.NoError(t, a.Stop(t.Context()))
}
