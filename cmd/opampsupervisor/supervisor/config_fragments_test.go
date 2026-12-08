// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/open-telemetry/opamp-go/protobufs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/open-telemetry/opentelemetry-collector-contrib/cmd/opampsupervisor/supervisor/config"
)

func TestSupervisorReportsConfigFragments(t *testing.T) {
	const existingKey = "fragments/0001/generated:extra_telemetry"
	localFile := filepath.Join(t.TempDir(), "collector.yaml")
	require.NoError(t, os.WriteFile(localFile, []byte(`exporters:
  splunk_hec:
    index: local
    token: fixture-local
`), 0o600))
	s := Supervisor{
		runCtx:            t.Context(),
		telemetrySettings: newNopTelemetrySettings(),
		config: config.Supervisor{
			Capabilities: config.Capabilities{AcceptsRemoteConfig: true, ReportsEffectiveConfig: true},
			Agent: config.Agent{
				ConfigFiles:            []string{localFile},
				StartupFallbackConfigs: []string{localFile},
				ReportConfigFragments:  true,
			},
			Storage: config.Storage{Directory: t.TempDir()},
		},
		agentConfigOwnTelemetrySection: &atomic.Value{},
		agentDescription:               &atomic.Value{},
		cfgState:                       &atomic.Value{},
		effectiveConfig:                &atomic.Value{},
		agentConn:                      &atomic.Value{},
		persistentState:                &persistentState{},
		pidProvider:                    staticPIDProvider(1234),
	}
	s.agentDescription.Store(&protobufs.AgentDescription{})
	require.NoError(t, s.createTemplates())

	remote := &protobufs.AgentRemoteConfig{Config: &protobufs.AgentConfigMap{
		ConfigMap: map[string]*protobufs.AgentConfigObject{
			"z.yaml":       {Body: []byte("exporters: {splunk_hec: {index: z}}")},
			"a/group.yaml": {Body: []byte("exporters: {splunk_hec: {index: a}}")},
			"":             {Body: []byte("exporters: {splunk_hec: {index: final, token: fixture-instance}}")},
		},
	}}
	changed, err := s.composeMergedConfig(remote)
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, s.writeAgentConfig())
	require.Len(t, s.createEffectiveConfigMsg().GetConfigMap().GetConfigMap(), 1)

	var forwarded *protobufs.EffectiveConfig
	s.opampClient = &mockOpAMPClient{updateEffectiveConfigFunc: func(context.Context) error {
		forwarded = s.createEffectiveConfigMsg()
		return nil
	}}
	reportWrittenConfig := func() *protobufs.EffectiveConfig {
		t.Helper()
		writtenConfig, err := os.ReadFile(s.agentConfigFilePath())
		require.NoError(t, err)
		// The Collector masks the token before it sends either view.
		redacted := strings.NewReplacer("fixture-instance", "'[REDACTED]'", "fixture-local", "'[REDACTED]'").Replace(string(writtenConfig))
		report := &protobufs.EffectiveConfig{ConfigMap: &protobufs.AgentConfigMap{
			ConfigMap: map[string]*protobufs.AgentConfigObject{
				"":           {Body: []byte(redacted), ContentType: "text/yaml"},
				"raw":        {Body: []byte(redacted), ContentType: "text/yaml"},
				"other.yaml": {Body: []byte("other: config"), ContentType: "text/yaml"},
				existingKey:  {Body: []byte("collector: named entry"), ContentType: "text/yaml"},
			},
		}}
		s.handleAgentOpAMPMessage(&mockConn{}, &protobufs.AgentToServer{EffectiveConfig: report})
		return report
	}
	assertEntries := func(want []string) map[string]map[string]any {
		t.Helper()
		entries := forwarded.GetConfigMap().GetConfigMap()
		var keys []string
		fragments := make(map[string]map[string]any)
		for key, entry := range entries {
			if key == existingKey || !strings.HasPrefix(key, configFragmentKeyPrefix) {
				continue
			}
			require.Equal(t, "text/yaml", entry.ContentType)
			require.NotContains(t, string(entry.Body), "fixture-local")
			require.NotContains(t, string(entry.Body), "fixture-instance")
			var fragment map[string]any
			require.NoError(t, yaml.Unmarshal(entry.Body, &fragment))
			fragments[key] = fragment
			keys = append(keys, key)
		}
		sort.Strings(keys)
		require.Equal(t, want, keys)
		return fragments
	}

	keys := []string{
		existingKey + "~1",
		"fragments/0002/local:collector.yaml",
		"fragments/0003/generated:opamp_extension",
		"fragments/0004/remote:a%2Fgroup.yaml",
		"fragments/0005/remote:z.yaml",
		"fragments/0006/remote:",
		"fragments/0007/generated:required_resource_attributes",
	}
	report := reportWrittenConfig()
	fragments := assertEntries(keys)
	assert.Equal(t, map[string]any{"splunk_hec": map[string]any{"index": "local", "token": configFragmentRedaction}}, fragments[keys[1]]["exporters"])
	assert.Equal(t, map[string]any{"splunk_hec": map[string]any{"index": "a"}}, fragments[keys[3]]["exporters"])
	assert.Len(t, report.GetConfigMap().GetConfigMap(), 4)
	for key, entry := range report.GetConfigMap().GetConfigMap() {
		assert.Equal(t, entry.GetBody(), forwarded.GetConfigMap().GetConfigMap()[key].GetBody())
	}

	// Changing an overridden fragment does not restart the Collector.
	remote.Config.ConfigMap["a/group.yaml"].Body = []byte("exporters: {splunk_hec: {index: updated-a}}")
	changed, err = s.composeMergedConfig(remote)
	require.NoError(t, err)
	require.False(t, changed)
	forwarded = s.createEffectiveConfigMsg()
	fragments = assertEntries(keys)
	assert.Equal(t, map[string]any{"splunk_hec": map[string]any{"index": "updated-a"}}, fragments[keys[3]]["exporters"])

	// A fallback uses its own provenance. The old Collector report cannot
	// carry the newly written fallback's fragments.
	changed, err = s.composeFallbackConfig()
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, s.writeAgentConfig())
	forwarded = s.createEffectiveConfigMsg()
	assertEntries(nil)
	reportWrittenConfig()
	assertEntries([]string{
		"fragments/0001/fallback:collector.yaml",
		"fragments/0002/generated:opamp_extension",
		"fragments/0003/generated:extra_telemetry",
	})
}

func TestRedactConfigFragment(t *testing.T) {
	fragment := map[string]any{
		"index":     "old",
		"token":     "fixture-overridden",
		"removed":   "fixture-removed",
		"reference": "${env:CONFIG_TOKEN}",
		"receivers": []any{"fixture-replaced", "retained"},
	}
	raw := map[string]any{
		"index":     "current",
		"token":     "${env:CONFIG_TOKEN}",
		"reference": "${env:CONFIG_TOKEN}",
		"receivers": []any{"current", "retained"},
	}
	effective := map[string]any{
		"index":     "current",
		"token":     configFragmentRedaction,
		"reference": configFragmentRedaction,
		"receivers": []any{"current", "retained"},
	}
	assert.Equal(t, map[string]any{
		"index":     "old",
		"token":     configFragmentRedaction,
		"removed":   configFragmentRedaction,
		"reference": "${env:CONFIG_TOKEN}",
		"receivers": []any{configFragmentRedaction, "retained"},
	}, redactFragmentMap(fragment, raw, effective))
}
