// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2025-present Datadog, Inc.

//go:build test

package configstreamconsumerimpl

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	pkgconfigmodel "github.com/DataDog/datadog-agent/pkg/config/model"
	"github.com/DataDog/datadog-agent/pkg/configstreambootstrap"
	pb "github.com/DataDog/datadog-agent/pkg/proto/pbgo/core"
)

func TestEqualSettingValues(t *testing.T) {
	// Numbers cross the wire as float64.
	require.True(t, equalSettingValues(5, float64(5)))
	require.True(t, equalSettingValues(true, true))
	require.False(t, equalSettingValues("datadoghq.eu", "datadoghq.com"))
	require.True(t, equalSettingValues([]string{"a", "b"}, []any{"a", "b"}))
	// YAML decodes maps with interface keys, which a JSON round trip can't handle as is.
	require.True(t, equalSettingValues(map[interface{}]interface{}{"k": 1}, map[string]any{"k": float64(1)}))
	// The core Agent never sends nil settings, so an absent value and an empty one look alike.
	require.True(t, equalSettingValues("", nil))
	require.True(t, equalSettingValues([]string{}, nil))
	require.False(t, equalSettingValues("value", nil))
}

func TestCompareShadowReportsEnvVarsTheCoreAgentDisagreesWith(t *testing.T) {
	t.Setenv("DD_APM_RECEIVER_PORT", "8127")
	t.Setenv("DD_APM_PROBABILISTIC_SAMPLER_ENABLED", "true")
	t.Setenv("DD_LOG_LEVEL", "debug")
	configstreambootstrap.ResetGlobalConfig(t)

	c, tel := newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(&pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
		{Key: "apm_config.receiver_port", Value: structpb.NewNumberValue(8126), Source: string(pkgconfigmodel.SourceDefault)},
		// Same value as the local env var: nothing would change under streaming.
		{Key: "apm_config.probabilistic_sampler.enabled", Value: structpb.NewBoolValue(true), Source: string(pkgconfigmodel.SourceEnvVar)},
		// The namespaced level is what trace-agent would run on, so the local DD_LOG_LEVEL still holds.
		{Key: "log_level", Value: structpb.NewStringValue("info"), Source: string(pkgconfigmodel.SourceFile)},
		{Key: "apm_config.log_level", Value: structpb.NewStringValue("debug"), Source: string(pkgconfigmodel.SourceFile)},
	}})
	c.compareShadow(nil)

	require.Equal(t, map[string]string{"apm_config.receiver_port": "DD_APM_RECEIVER_PORT"}, c.shadowDiffs)
	require.Equal(t, []string{"apm_config.receiver_port"}, gaugeSettings(t, tel, "shadow_env_var_diffs"))

	// The core Agent catching up clears the report.
	c.applyShadowUpdate(&pb.ConfigUpdate{Setting: &pb.ConfigSetting{
		Key: "apm_config.receiver_port", Value: structpb.NewNumberValue(8127), Source: string(pkgconfigmodel.SourceFile),
	}})
	c.compareShadow(c.keysAffectedBy("apm_config.receiver_port"))
	require.Empty(t, c.shadowDiffs)
	require.Empty(t, gaugeSettings(t, tel, "shadow_env_var_diffs"))
}

func TestCompareShadowReportsEnvVarsTheCoreAgentDoesNotHave(t *testing.T) {
	t.Setenv("DD_APM_PROBABILISTIC_SAMPLER_ENABLED", "true")
	configstreambootstrap.ResetGlobalConfig(t)

	c, tel := newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(&pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
		{Key: "apm_config.probabilistic_sampler.enabled", Value: structpb.NewBoolValue(true), Source: string(pkgconfigmodel.SourceEnvVar)},
	}})
	// The core Agent drops the setting, so it falls back to the default.
	c.applyShadowUpdate(&pb.ConfigUpdate{Setting: &pb.ConfigSetting{
		Key: "apm_config.probabilistic_sampler.enabled", Value: structpb.NewBoolValue(false),
		Source: string(pkgconfigmodel.SourceDefault), UnsetSource: string(pkgconfigmodel.SourceEnvVar),
	}})
	c.compareShadow(c.keysAffectedBy("apm_config.probabilistic_sampler.enabled"))

	require.Equal(t, []string{"apm_config.probabilistic_sampler.enabled"}, gaugeSettings(t, tel, "shadow_env_var_diffs"))
}

func TestCompareShadowGroupsSettingsFedBySameEnvVar(t *testing.T) {
	// DD_SITE sets both site and security_agent.internal_profiling.site.
	t.Setenv("DD_SITE", "datadoghq.eu")
	configstreambootstrap.ResetGlobalConfig(t)

	c, tel := newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(&pb.ConfigSnapshot{})
	c.compareShadow(nil)

	require.Equal(t, map[string]string{
		"site":                                   "DD_SITE",
		"security_agent.internal_profiling.site": "DD_SITE",
	}, c.shadowDiffs)
	metrics, err := tel.GetGaugeMetric("configstream_consumer", "shadow_env_var_diffs")
	require.NoError(t, err)
	for _, m := range metrics {
		require.Equal(t, "DD_SITE", m.Tags()["env_var"])
	}
}

func TestCompareShadowResolvesLogLevelOverridesLikeStreaming(t *testing.T) {
	t.Setenv("DD_LOG_LEVEL", "debug")
	configstreambootstrap.ResetGlobalConfig(t)
	snapshot := func(baseSource pkgconfigmodel.Source) *pb.ConfigSnapshot {
		return &pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
			{Key: "log_level", Value: structpb.NewStringValue("debug"), Source: string(baseSource)},
			{Key: "apm_config.log_level", Value: structpb.NewStringValue("info"), Source: string(pkgconfigmodel.SourceFile)},
		}}
	}

	// The namespaced level replaces a file-sourced base, so trace-agent would run on info.
	c, _ := newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(snapshot(pkgconfigmodel.SourceFile))
	c.compareShadow(nil)
	require.Contains(t, c.shadowDiffs, "log_level")

	// A base set with `agent config set` outranks the override, so trace-agent would keep debug.
	c, _ = newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(snapshot(pkgconfigmodel.SourceCLI))
	c.compareShadow(nil)
	require.NotContains(t, c.shadowDiffs, "log_level")

	// system-probe's override targets its own config object, so the streamed base is what it compares.
	c, _ = newMetricsTestConsumer(t, "system-probe")
	c.applyShadowSnapshot(&pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
		{Key: "log_level", Value: structpb.NewStringValue("debug"), Source: string(pkgconfigmodel.SourceFile)},
		{Key: "system_probe.log_level", Value: structpb.NewStringValue("info"), Source: string(pkgconfigmodel.SourceFile)},
	}})
	c.compareShadow(nil)
	require.NotContains(t, c.shadowDiffs, "log_level")
}

func TestCompareShadowRechecksOnlyWhatAnUpdateAffects(t *testing.T) {
	t.Setenv("DD_APM_RECEIVER_PORT", "8127")
	t.Setenv("DD_LOG_LEVEL", "debug")
	configstreambootstrap.ResetGlobalConfig(t)

	c, _ := newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(&pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
		{Key: "apm_config.receiver_port", Value: structpb.NewNumberValue(8126), Source: string(pkgconfigmodel.SourceDefault)},
		{Key: "log_level", Value: structpb.NewStringValue("debug"), Source: string(pkgconfigmodel.SourceFile)},
	}})
	c.compareShadow(nil)
	require.Equal(t, map[string]string{"apm_config.receiver_port": "DD_APM_RECEIVER_PORT"}, c.shadowDiffs)

	// An unrelated update leaves the existing report alone.
	c.applyShadowUpdate(&pb.ConfigUpdate{Setting: &pb.ConfigSetting{
		Key: "site", Value: structpb.NewStringValue("datadoghq.eu"), Source: string(pkgconfigmodel.SourceFile),
	}})
	c.compareShadow(c.keysAffectedBy("site"))
	require.Equal(t, map[string]string{"apm_config.receiver_port": "DD_APM_RECEIVER_PORT"}, c.shadowDiffs)

	// Setting the namespaced level changes what trace-agent would run log_level on.
	c.applyShadowUpdate(&pb.ConfigUpdate{Setting: &pb.ConfigSetting{
		Key: "apm_config.log_level", Value: structpb.NewStringValue("info"), Source: string(pkgconfigmodel.SourceFile),
	}})
	c.compareShadow(c.keysAffectedBy("apm_config.log_level"))
	require.Equal(t, map[string]string{
		"apm_config.receiver_port": "DD_APM_RECEIVER_PORT",
		"log_level":                "DD_LOG_LEVEL",
	}, c.shadowDiffs)
}

func TestCompareShadowReportsSecretsResolvedFromEnvVars(t *testing.T) {
	t.Setenv("DD_API_KEY", "ENC[api_key]")
	configstreambootstrap.ResetGlobalConfig(t)
	cfg := configstreambootstrap.Config()
	// What the secrets backend writes once it resolves the handle.
	cfg.Set("api_key", "resolved-local-key", pkgconfigmodel.SourceSecret)
	t.Cleanup(func() { cfg.UnsetForSource("api_key", pkgconfigmodel.SourceSecret) })

	c, _ := newMetricsTestConsumer(t, "trace-agent")
	c.applyShadowSnapshot(&pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
		{Key: "api_key", Value: structpb.NewStringValue("resolved-core-key"), Source: string(pkgconfigmodel.SourceSecret)},
	}})
	c.compareShadow(nil)
	require.Equal(t, "DD_API_KEY", c.shadowDiffs["api_key"])

	// The same resolved credential on both sides is no mismatch.
	c.applyShadowSnapshot(&pb.ConfigSnapshot{Settings: []*pb.ConfigSetting{
		{Key: "api_key", Value: structpb.NewStringValue("resolved-local-key"), Source: string(pkgconfigmodel.SourceSecret)},
	}})
	c.compareShadow(nil)
	require.NotContains(t, c.shadowDiffs, "api_key")
}
