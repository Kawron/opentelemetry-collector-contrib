// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"os"
	"path/filepath"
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
			"z.yaml": {Body: []byte("exporters: {splunk_hec: {index: z}}")},
			"a.yaml": {Body: []byte("exporters: {splunk_hec: {index: a}}")},
			"":       {Body: []byte("exporters: {splunk_hec: {index: final, token: fixture-instance}}")},
		},
	}}
	changed, err := s.composeMergedConfig(remote)
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, s.writeAgentConfig())
	require.NotContains(t, s.createEffectiveConfigMsg().GetConfigMap().GetConfigMap(), configFragmentsKey)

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
			},
		}}
		s.handleAgentOpAMPMessage(&mockConn{}, &protobufs.AgentToServer{EffectiveConfig: report})
		return report
	}
	assertSources := func(want []string) configFragments {
		t.Helper()
		entry := forwarded.GetConfigMap().GetConfigMap()[configFragmentsKey]
		require.NotNil(t, entry)
		require.Equal(t, "text/yaml", entry.ContentType)
		require.NotContains(t, string(entry.Body), "fixture-local")
		require.NotContains(t, string(entry.Body), "fixture-instance")
		var fragments configFragments
		require.NoError(t, yaml.Unmarshal(entry.Body, &fragments))
		var sources []string
		for _, fragment := range fragments {
			sources = append(sources, fragment.Source)
		}
		require.Equal(t, want, sources)
		return fragments
	}

	sources := []string{"generated:extra_telemetry", "local:collector.yaml", "generated:opamp_extension", "remote:a.yaml", "remote:z.yaml", "remote:", "generated:required_resource_attributes"}
	report := reportWrittenConfig()
	fragments := assertSources(sources)
	assert.Equal(t, map[string]any{"splunk_hec": map[string]any{"index": "local", "token": configFragmentRedaction}}, fragments[1].Config["exporters"])
	assert.Equal(t, map[string]any{"splunk_hec": map[string]any{"index": "a"}}, fragments[3].Config["exporters"])
	assert.NotContains(t, report.GetConfigMap().GetConfigMap(), configFragmentsKey)
	for key, entry := range report.GetConfigMap().GetConfigMap() {
		assert.Equal(t, entry.GetBody(), forwarded.GetConfigMap().GetConfigMap()[key].GetBody())
	}

	// Changing an overridden fragment does not restart the Collector.
	remote.Config.ConfigMap["a.yaml"].Body = []byte("exporters: {splunk_hec: {index: updated-a}}")
	changed, err = s.composeMergedConfig(remote)
	require.NoError(t, err)
	require.False(t, changed)
	forwarded = s.createEffectiveConfigMsg()
	fragments = assertSources(sources)
	assert.Equal(t, map[string]any{"splunk_hec": map[string]any{"index": "updated-a"}}, fragments[3].Config["exporters"])

	// A fallback uses its own provenance. The old Collector report cannot
	// carry the newly written fallback's fragments.
	changed, err = s.composeFallbackConfig()
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, s.writeAgentConfig())
	assert.NotContains(t, s.createEffectiveConfigMsg().GetConfigMap().GetConfigMap(), configFragmentsKey)
	reportWrittenConfig()
	assertSources([]string{"fallback:collector.yaml", "generated:opamp_extension", "generated:extra_telemetry"})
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
