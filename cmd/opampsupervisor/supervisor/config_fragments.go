// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"fmt"
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/open-telemetry/opamp-go/protobufs"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/confmap"
	"go.uber.org/zap"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/proto"

	"github.com/open-telemetry/opentelemetry-collector-contrib/cmd/opampsupervisor/supervisor/config"
)

const configFragmentKeyPrefix = "fragments/"

var configFragmentRedaction = configopaque.String("").String()

type configFragment struct {
	Source string
	Config map[string]any
}

type configFragments []configFragment

func (s *Supervisor) newConfigFragments() *configFragments {
	if !s.config.Agent.ReportConfigFragments {
		return nil
	}
	return new(configFragments)
}

func configFragmentFileName(uri string) string {
	return filepath.Base(strings.TrimPrefix(uri, "file:"))
}

func (fragments configFragments) equal(other configFragments) bool {
	return reflect.DeepEqual(fragments, other)
}

func (fragments *configFragments) mergeYAML(base *confmap.Conf, source string, body []byte) error {
	incoming, err := config.NewConfFromYAML(body)
	if err != nil {
		return err
	}
	if len(body) == 0 {
		source = ""
	}
	return fragments.merge(base, source, incoming)
}

func (fragments *configFragments) merge(base *confmap.Conf, source string, incoming *confmap.Conf) error {
	var snapshot map[string]any
	if fragments != nil && source != "" {
		snapshot = incoming.ToStringMap()
	}
	if err := config.MergeConf(base, incoming); err != nil {
		return err
	}
	if snapshot != nil {
		*fragments = append(*fragments, configFragment{Source: source, Config: snapshot})
	}
	return nil
}

func (s *Supervisor) withConfigFragments(report *protobufs.EffectiveConfig) *protobufs.EffectiveConfig {
	written := s.writtenConfigState.Load()
	if written == nil {
		return report
	}
	state := written
	if current, ok := s.cfgState.Load().(*configState); ok && written.equal(current) {
		// Fragment-only changes do not need a new file write or Collector reload.
		state = current
	}
	if len(state.fragments) == 0 {
		return report
	}

	entries := report.GetConfigMap().GetConfigMap()
	raw, effective := entries["raw"], entries[""]
	if raw == nil || effective == nil || len(raw.Body) == 0 || len(effective.Body) == 0 {
		return report
	}
	rawConf, err := config.NewConfFromYAML(raw.Body)
	if err != nil {
		return report
	}
	writtenConf, err := config.NewConfFromYAML([]byte(written.mergedConfig))
	rawMap := rawConf.ToStringMap()
	if err != nil || !matchesReportedRaw(writtenConf.ToStringMap(), rawMap) {
		return report
	}
	effectiveConf, err := config.NewConfFromYAML(effective.Body)
	if err != nil {
		return report
	}

	effectiveMap := effectiveConf.ToStringMap()
	result := proto.Clone(report).(*protobufs.EffectiveConfig)
	resultEntries := result.GetConfigMap().GetConfigMap()
	orderWidth := max(4, len(strconv.Itoa(len(state.fragments))))
	for i, fragment := range state.fragments {
		body, err := yaml.Marshal(redactFragmentMap(fragment.Config, rawMap, effectiveMap))
		if err != nil {
			s.telemetrySettings.Logger.Warn("Could not marshal config fragment", zap.Int("merge_position", i+1))
			continue
		}

		baseKey := fmt.Sprintf("%s%0*d/%s", configFragmentKeyPrefix, orderWidth, i+1, url.PathEscape(fragment.Source))
		key := baseKey
		for suffix := 1; ; suffix++ {
			if _, exists := resultEntries[key]; !exists {
				break
			}
			key = fmt.Sprintf("%s~%d", baseKey, suffix)
		}
		resultEntries[key] = &protobufs.AgentConfigObject{Body: body, ContentType: "text/yaml"}
	}
	return result
}

// Match the written config against the Collector's unexpanded view. A mask
// cannot confirm the value of a field, and is never used to reveal one.
func matchesReportedRaw(written, raw any) bool {
	switch rawValue := raw.(type) {
	case map[string]any:
		writtenMap, ok := written.(map[string]any)
		if !ok || len(writtenMap) != len(rawValue) {
			return false
		}
		for key, value := range rawValue {
			if writtenValue, exists := writtenMap[key]; !exists || !matchesReportedRaw(writtenValue, value) {
				return false
			}
		}
		return true
	case []any:
		writtenList, ok := written.([]any)
		if !ok || len(writtenList) != len(rawValue) {
			return false
		}
		for i, value := range rawValue {
			if !matchesReportedRaw(writtenList[i], value) {
				return false
			}
		}
		return true
	case string:
		return rawValue == configFragmentRedaction || written == rawValue
	default:
		return reflect.DeepEqual(written, raw)
	}
}

func redactFragmentMap(fragment, raw, effective map[string]any) map[string]any {
	result := make(map[string]any, len(fragment))
	for key, value := range fragment {
		result[key] = redactFragmentValue(value, raw[key], effective[key])
	}
	return result
}

func redactFragmentValue(fragment, raw, effective any) any {
	// Values already present in the Collector's raw report can be repeated.
	if reflect.DeepEqual(fragment, raw) {
		return raw
	}
	switch value := fragment.(type) {
	case map[string]any:
		rawMap, _ := raw.(map[string]any)
		effectiveMap, _ := effective.(map[string]any)
		return redactFragmentMap(value, rawMap, effectiveMap)
	case []any:
		// A list merge can change positions or replace entries. Preserve only
		// entries that match the reported raw value at the same position.
		rawList, _ := raw.([]any)
		result := make([]any, len(value))
		for i, item := range value {
			result[i] = configFragmentRedaction
			if i < len(rawList) && reflect.DeepEqual(item, rawList[i]) {
				result[i] = rawList[i]
			}
		}
		return result
	}
	// An overridden scalar can be shown when both Collector views establish it
	// as a visible scalar field, and the source uses the same type as raw.
	if visibleConfigScalar(raw) && visibleConfigScalar(effective) && reflect.TypeOf(fragment) == reflect.TypeOf(raw) {
		return fragment
	}
	return configFragmentRedaction
}

func visibleConfigScalar(value any) bool {
	switch value := value.(type) {
	case string:
		return value != configFragmentRedaction
	case bool, int, int64, uint64, float64:
		return true
	default:
		return false
	}
}
