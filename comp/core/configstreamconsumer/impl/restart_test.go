// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2025-present Datadog, Inc.

//go:build test

package configstreamconsumerimpl

import (
	"testing"

	"github.com/stretchr/testify/require"

	configstreamconsumer "github.com/DataDog/datadog-agent/comp/core/configstreamconsumer/def"
	telemetry "github.com/DataDog/datadog-agent/comp/core/telemetry/def"
	telemetrymock "github.com/DataDog/datadog-agent/comp/core/telemetry/mock"
	pkgconfigmodel "github.com/DataDog/datadog-agent/pkg/config/model"
	"github.com/DataDog/datadog-agent/pkg/configstreambootstrap"
	pkglog "github.com/DataDog/datadog-agent/pkg/util/log"
)

func newMetricsTestConsumer(t *testing.T, clientName string) (*consumer, telemetry.Mock) {
	t.Helper()
	tel := telemetrymock.New(t)
	c := &consumer{
		log:       pkglog.NewWrapper(2),
		telemetry: tel,
		params:    configstreamconsumer.NewParams(clientName, ""),
	}
	c.initMetrics()
	return c, tel
}

// gaugeSettings returns the setting tag of every series of a configstream_consumer gauge.
func gaugeSettings(t *testing.T, tel telemetry.Mock, name string) []string {
	t.Helper()
	metrics, err := tel.GetGaugeMetric("configstream_consumer", name)
	if err != nil {
		// The mock reports a gauge without series as missing.
		require.ErrorContains(t, err, "not found")
		return nil
	}
	settings := make([]string, 0, len(metrics))
	for _, m := range metrics {
		settings = append(settings, m.Tags()["setting"])
	}
	return settings
}

func TestTrackRestartRequiredReportsSettingsReadAtStartup(t *testing.T) {
	configstreambootstrap.ResetGlobalConfig(t)
	cfg := configstreambootstrap.Config()
	c, tel := newMetricsTestConsumer(t, "trace-agent")

	const sampler = "apm_config.probabilistic_sampler.enabled"
	keys := []string{sampler, "log_level", "site"}

	before := captureValues(cfg, keys)
	cfg.Set(sampler, true, pkgconfigmodel.SourceFile)
	cfg.Set("log_level", "debug", pkgconfigmodel.SourceFile)
	c.trackRestartRequired(before)

	// log_level is applied as it changes; the sampler is read once at startup.
	require.Equal(t, []string{sampler}, gaugeSettings(t, tel, "restart_required_settings"))
	require.Contains(t, c.restartPending, sampler)

	// Changing it again keeps the value the process started on.
	before = captureValues(cfg, keys)
	cfg.Set(sampler, false, pkgconfigmodel.SourceAgentRuntime)
	cfg.UnsetForSource(sampler, pkgconfigmodel.SourceFile)
	c.trackRestartRequired(before)
	require.Empty(t, c.restartPending, "the setting is back to the value the process started on")
	require.Empty(t, gaugeSettings(t, tel, "restart_required_settings"))
}

func TestIsHotReloadedOnlyNamesSettingsTheAgentReloads(t *testing.T) {
	trace, _ := newMetricsTestConsumer(t, "trace-agent")
	require.True(t, trace.isHotReloaded("apm_config.additional_endpoints", nil))
	require.True(t, trace.isHotReloaded("apm_config.log_level", nil))
	// Copied into the profiling proxy once at startup.
	require.False(t, trace.isHotReloaded("apm_config.profiling_additional_endpoints", nil))
	// The AI Guard route only exists if an application key was set at startup.
	require.True(t, trace.isHotReloaded("app_key", "startup-key"))
	require.False(t, trace.isHotReloaded("app_key", ""))

	security, _ := newMetricsTestConsumer(t, "security-agent")
	require.True(t, security.isHotReloaded("log_level", nil))
	require.False(t, security.isHotReloaded("api_key", "key"))
}

func TestTrackRestartRequiredForAnAppKeyAddedAfterStartup(t *testing.T) {
	configstreambootstrap.ResetGlobalConfig(t)
	cfg := configstreambootstrap.Config()
	keys := []string{"app_key"}

	// Started without an application key: setting one later needs a restart.
	c, tel := newMetricsTestConsumer(t, "trace-agent")
	before := captureValues(cfg, keys)
	cfg.Set("app_key", "added-key", pkgconfigmodel.SourceFile)
	c.trackRestartRequired(before)
	require.Equal(t, []string{"app_key"}, gaugeSettings(t, tel, "restart_required_settings"))

	// Started with one: rotating it, even through an empty value, is applied on the fly.
	c, tel = newMetricsTestConsumer(t, "trace-agent")
	for _, next := range []string{"", "rotated-key"} {
		before = captureValues(cfg, keys)
		cfg.Set("app_key", next, pkgconfigmodel.SourceFile)
		c.trackRestartRequired(before)
	}
	require.Empty(t, gaugeSettings(t, tel, "restart_required_settings"))
}
