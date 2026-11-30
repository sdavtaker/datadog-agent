// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2025-present Datadog, Inc.

package configstreamconsumerimpl

import (
	"reflect"
	"slices"
	"strings"

	pkgconfigmodel "github.com/DataDog/datadog-agent/pkg/config/model"
	"github.com/DataDog/datadog-agent/pkg/configstreambootstrap"
)

// hotReloadedKeys are acted on again when they change at runtime, in every remote Agent (its logger)
// or in the named one; every other setting is read once at startup.
var hotReloadedKeys = map[string]struct{}{
	"log_level": {},
}

var hotReloadedKeysByClient = map[string][]string{
	// comp/trace/config: the API and application keys, and the additional endpoints of traces.
	"trace-agent": {"api_key", "app_key", "apm_config.additional_endpoints"},
	// The domain resolvers of comp/process/forwarders.
	"process-agent": {"api_key", "additional_endpoints"},
}

// reloadedOnceSetByClient are hot-reloaded only when they had a value at startup: the trace-agent
// registers its AI Guard route at startup only if an application key is set.
var reloadedOnceSetByClient = map[string][]string{
	"trace-agent": {"app_key"},
}

// isHotReloaded reports whether a change to key takes effect without a restart, given the value this
// process started with.
func (c *consumer) isHotReloaded(key string, startup any) bool {
	if slices.Contains(reloadedOnceSetByClient[c.params.ClientName], key) && (startup == nil || startup == "") {
		return false
	}
	if _, ok := hotReloadedKeys[key]; ok {
		return true
	}
	if slices.Contains(hotReloadedKeysByClient[c.params.ClientName], key) {
		return true
	}
	for _, o := range overridesByClient[c.params.ClientName] {
		if o.namespacedKey == key {
			return true
		}
	}
	return false
}

// startupValue returns the value key had when this process started. The first post-startup change
// sees it as its previous value.
func (c *consumer) startupValue(key string, previous any) any {
	if startup, seen := c.startupValues[key]; seen {
		return startup
	}
	if c.startupValues == nil {
		c.startupValues = make(map[string]any)
	}
	c.startupValues[key] = previous
	return previous
}

// captureValues returns the current value of each key, to compare against once a change is applied.
func captureValues(cfg pkgconfigmodel.Reader, keys []string) map[string]any {
	values := make(map[string]any, len(keys))
	for _, key := range keys {
		values[key] = cfg.Get(key)
	}
	return values
}

// keysTouchedBy lists the keys a snapshot may change: the ones it carries, the layers it may
// retract, and the base keys of this client's overrides.
func (c *consumer) keysTouchedBy(settingKeys []string) []string {
	keys := slices.Clone(settingKeys)
	for key := range c.streamedLayers {
		keys = append(keys, key)
	}
	for _, o := range overridesByClient[c.params.ClientName] {
		keys = append(keys, o.baseKey)
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// trackRestartRequired reports settings a post-startup change moved away from the value this
// process started with. Those are read once at startup, so the process keeps running on the old
// value until it restarts, whatever its config dump shows.
func (c *consumer) trackRestartRequired(before map[string]any) {
	cfg := configstreambootstrap.Config()
	var newlyPending []string
	for key, previous := range before {
		if c.isHotReloaded(key, c.startupValue(key, previous)) {
			continue
		}
		current := cfg.Get(key)
		startup, pending := c.restartPending[key]
		if !pending {
			if reflect.DeepEqual(previous, current) {
				continue
			}
			if c.restartPending == nil {
				c.restartPending = make(map[string]any)
			}
			c.restartPending[key] = previous
			c.restartRequired.Set(1, key)
			newlyPending = append(newlyPending, key)
			continue
		}
		if reflect.DeepEqual(startup, current) {
			delete(c.restartPending, key)
			c.restartRequired.Delete(key)
			c.log.Infof("configstreamconsumer[%s]: %s is back to the value %s started with", c.params.ClientName, key, c.params.ClientName)
		}
	}
	if len(newlyPending) == 0 {
		return
	}
	slices.Sort(newlyPending)
	c.log.Warnf("configstreamconsumer[%s]: these settings changed on the core Agent after %s started, and only take effect once %s restarts: %s",
		c.params.ClientName, c.params.ClientName, c.params.ClientName, strings.Join(newlyPending, ", "))
}
