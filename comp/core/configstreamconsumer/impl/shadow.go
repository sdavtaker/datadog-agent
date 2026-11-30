// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2025-present Datadog, Inc.

package configstreamconsumerimpl

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	pkgconfigmodel "github.com/DataDog/datadog-agent/pkg/config/model"
	"github.com/DataDog/datadog-agent/pkg/configstreambootstrap"
	pb "github.com/DataDog/datadog-agent/pkg/proto/pbgo/core"
)

// bootstrapKeys are read from this process's own env and datadog.yaml even when streaming, so a
// local value for them is never replaced by the stream.
var bootstrapKeys = map[string]struct{}{
	"auth_token_file_path":          {},
	"ipc_cert_file_path":            {},
	"cmd_host":                      {},
	"cmd_port":                      {},
	"vsock_addr":                    {},
	"remote_agent.registry.enabled": {},
	"remote_agent.configstream.consumer.enabled":        {},
	"remote_agent.configstream.consumer.shadow.enabled": {},
}

// streamedSetting is one of the core Agent's settings as streamed: its merged value and the source it
// won from.
type streamedSetting struct {
	value  any
	source pkgconfigmodel.Source
}

// applyShadowSnapshot replaces the shadow copy of the core Agent's settings; the local config is
// never written to.
func (c *consumer) applyShadowSnapshot(snapshot *pb.ConfigSnapshot) {
	streamed := make(map[string]streamedSetting, len(snapshot.Settings))
	for _, setting := range snapshot.Settings {
		streamed[setting.Key] = streamedSetting{value: pbValueToGo(setting.Value), source: pkgconfigmodel.Source(setting.Source)}
	}
	c.shadowStreamed = streamed
}

// applyShadowUpdate applies one update to the shadow copy. An unset carries the value fallen back to,
// and no source when nothing is left.
func (c *consumer) applyShadowUpdate(update *pb.ConfigUpdate) {
	if c.shadowStreamed == nil {
		c.shadowStreamed = make(map[string]streamedSetting)
	}
	key := update.Setting.Key
	if update.Setting.UnsetSource != "" && update.Setting.Source == "" {
		delete(c.shadowStreamed, key)
		return
	}
	c.shadowStreamed[key] = streamedSetting{value: pbValueToGo(update.Setting.Value), source: pkgconfigmodel.Source(update.Setting.Source)}
}

// keysAffectedBy lists the settings whose expected value an update to key can change: key itself, and
// the base key of a namespaced override it feeds.
func (c *consumer) keysAffectedBy(key string) []string {
	keys := []string{key}
	for _, o := range overridesByClient[c.params.ClientName] {
		if o.namespacedKey == key {
			keys = append(keys, o.baseKey)
		}
	}
	return keys
}

// expectedStreamedValue is the value this process would run on for key under streaming, resolving the
// namespaced log level overrides the way applyOverrides does.
func (c *consumer) expectedStreamedValue(key string) any {
	base := c.shadowStreamed[key]
	for _, o := range overridesByClient[c.params.ClientName] {
		// The system-probe override is written to another config object than the one compared here.
		if o.baseKey != key || o.target != streamedTarget {
			continue
		}
		// The override is written at SourceAgentRuntime, so a base value from a higher source still wins.
		if base.source.IsGreaterThan(pkgconfigmodel.SourceAgentRuntime) {
			break
		}
		if namespaced, _ := c.shadowStreamed[o.namespacedKey].value.(string); namespaced != "" {
			return namespaced
		}
	}
	return base.value
}

// compareShadow reports the settings this process takes from its own DD_* env vars with a value the
// core Agent doesn't have. Streaming drops this process's env vars, so these are the settings it would
// lose. It rechecks the given keys, or every env-supplied setting when keys is nil. Names only, never
// values: several of these settings are credentials.
func (c *consumer) compareShadow(keys []string) {
	local := configstreambootstrap.Config()
	envVars := localEnvVars(local)
	// Differing setting -> the env var it comes from.
	diffs := make(map[string]string, len(c.shadowDiffs))
	if keys == nil {
		keys = slices.Collect(maps.Keys(envVars))
	} else {
		maps.Copy(diffs, c.shadowDiffs)
	}
	for _, key := range keys {
		delete(diffs, key)
		envVar, fromEnv := envVars[key]
		if !fromEnv {
			continue
		}
		if _, bootstrap := bootstrapKeys[key]; bootstrap {
			continue
		}
		// A local source above the env layer would hide the env var anyway, except the secrets backend:
		// it resolves the env var's secret handle, and streaming would replace the resolved value too.
		if source := local.GetSource(key); source != pkgconfigmodel.SourceEnvVar && source != pkgconfigmodel.SourceSecret {
			continue
		}
		if equalSettingValues(local.Get(key), c.expectedStreamedValue(key)) {
			continue
		}
		diffs[key] = envVar
	}

	var newlyDiffering []string
	for key, envVar := range diffs {
		if reported, ok := c.shadowDiffs[key]; ok && reported == envVar {
			continue
		}
		c.shadowDiffMetric.Set(1, key, envVar)
		newlyDiffering = append(newlyDiffering, key)
	}
	for key, envVar := range c.shadowDiffs {
		if still, ok := diffs[key]; !ok || still != envVar {
			c.shadowDiffMetric.Delete(key, envVar)
		}
	}
	c.shadowDiffs = diffs

	if len(newlyDiffering) == 0 {
		return
	}
	c.log.Warnf("configstreamconsumer[%s]: these DD_* env vars on this process set a different value than the core Agent's, and would be replaced by the core Agent's value once config streaming is enabled; set them on the core Agent too: %s",
		c.params.ClientName, strings.Join(configstreambootstrap.DescribeByEnvVar(newlyDiffering, diffs), ", "))
}

// localEnvVars returns, by setting, the DD_* env var on this process that supplied its value.
func localEnvVars(cfg pkgconfigmodel.Reader) map[string]string {
	control, ok := cfg.(pkgconfigmodel.EnvVarControl)
	if !ok {
		return nil
	}
	return configstreambootstrap.SuppliedEnvVars(control.EnvVarSettings())
}

// equalSettingValues compares a local value with a streamed one, normalizing the local value the way
// the core Agent does before sending it: a JSON round trip, which turns numbers into float64.
func equalSettingValues(local, streamed any) bool {
	normalized, err := normalizeSettingValue(local)
	if err != nil {
		return false
	}
	if isEmptySettingValue(normalized) && isEmptySettingValue(streamed) {
		return true
	}
	return reflect.DeepEqual(normalized, streamed)
}

func normalizeSettingValue(value any) (any, error) {
	data, err := json.Marshal(stringKeyedMaps(value))
	if err != nil {
		return nil, fmt.Errorf("normalize setting value: %w", err)
	}
	var normalized any
	if err := json.Unmarshal(data, &normalized); err != nil {
		return nil, fmt.Errorf("normalize setting value: %w", err)
	}
	return normalized, nil
}

// stringKeyedMaps converts the map[interface{}]interface{} produced by YAML decoding, which
// encoding/json rejects.
func stringKeyedMaps(value any) any {
	switch v := value.(type) {
	case map[interface{}]interface{}:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[fmt.Sprint(k)] = stringKeyedMaps(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[k] = stringKeyedMaps(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = stringKeyedMaps(item)
		}
		return out
	default:
		return value
	}
}

// isEmptySettingValue treats nil, "" and empty collections alike: the core Agent doesn't send nil
// settings, so an unset key and an empty value can't be told apart on the wire.
func isEmptySettingValue(value any) bool {
	switch v := value.(type) {
	case nil:
		return true
	case string:
		return v == ""
	case []any:
		return len(v) == 0
	case map[string]any:
		return len(v) == 0
	}
	return false
}
