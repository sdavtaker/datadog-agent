// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

//go:build kubeapiserver

package schedulergoodput

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	configmock "github.com/DataDog/datadog-agent/comp/core/config"
	workloadmeta "github.com/DataDog/datadog-agent/comp/core/workloadmeta/def"
	"github.com/DataDog/datadog-agent/pkg/aggregator/mocksender"
	"github.com/DataDog/datadog-agent/pkg/collector/check"
	core "github.com/DataDog/datadog-agent/pkg/collector/corechecks"
)

// newTestCheck returns a check wired to a mock sender, a Kueue collector and
// the given leader answer, as Configure leaves it without a subscription.
func newTestCheck(t *testing.T, leader func() (bool, error)) (*Check, *mocksender.MockSender, *time.Time) {
	t.Helper()
	sender := mocksender.NewMockSender(t, CheckName)
	sender.SetupAcceptAll()

	now := start
	c := &Check{
		CheckBase: core.NewCheckBase(CheckName),
		kueue:     newKueueGoodput(newFakeWmeta()),
		workloads: map[string]*workloadmeta.KubernetesKueueWorkload{},
		podGroups: map[string]*workloadmeta.KubernetesKAIPodGroup{},
		tags:      []string{"kube_cluster_name:prod"},
		leader:    leader,
		now:       func() time.Time { return now },
	}
	require.NoError(t, c.CommonConfigure(sender.GetSenderManager(), nil, nil, "", ""))
	return c, sender, &now
}

func setWorkload(c *Check, w *workloadmeta.KubernetesKueueWorkload) {
	c.apply(workloadmeta.Event{Type: workloadmeta.EventTypeSet, Entity: w})
}

func TestRunSubmitsOneSeriesPerWorkloadWithoutHostWhenLeader(t *testing.T) {
	c, sender, now := newTestCheck(t, func() (bool, error) { return true, nil })
	setWorkload(c, kueueWorkload("run", "running", 8, 1))
	setWorkload(c, kueueWorkload("wait", "pending_quota", 4, 1))

	require.NoError(t, c.Run())
	sender.AssertNumberOfCalls(t, "Count", 0)

	*now = at(15)
	require.NoError(t, c.Run())
	runTags := []string{"job_scheduler:kueue", "kube_namespace:team-a", "kueue_local_queue:gpu", "kueue_cluster_queue:a100-cq",
		"job_scheduler_queue:a100-cq", "kueue_workload:run", "job_scheduler_workload:run", "kube_cluster_name:prod"}
	waitTags := []string{"job_scheduler:kueue", "kube_namespace:team-a", "kueue_local_queue:gpu", "kueue_workload:wait",
		"job_scheduler_workload:wait", "kube_cluster_name:prod"}
	sender.AssertMetric(t, "Count", fullyAdmittedMetric, 8*15/secondsPerHour, "", runTags)
	sender.AssertMetric(t, "Count", badputMetric, 0, "", runTags)
	sender.AssertMetric(t, "Count", badputMetric, 4*15/secondsPerHour, "", append(waitTags, "reason:quota_or_capacity", "scheduler_reason:WaitingForQuota"))
	sender.AssertMetric(t, "Count", fullyAdmittedMetric, 0, "", waitTags)
	sender.AssertNumberOfCalls(t, "Count", 4)
	sender.AssertCalled(t, "DisableDefaultHostname", true)
}

func TestRunSendsNothingAndForgetsTheBaselineWhenNotLeader(t *testing.T) {
	leader, leaderErr := true, error(nil)
	c, sender, now := newTestCheck(t, func() (bool, error) { return leader, leaderErr })
	setWorkload(c, kueueWorkload("w", "running", 1, 1))
	require.NoError(t, c.Run())

	leader = false
	*now = at(10)
	require.NoError(t, c.Run())
	sender.AssertNumberOfCalls(t, "Count", 0)

	// When it takes the lead, the time it did not observe is not attributed.
	leader = true
	*now = at(20)
	require.NoError(t, c.Run())
	sender.AssertNumberOfCalls(t, "Count", 0)
	*now = at(30)
	require.NoError(t, c.Run())
	sender.AssertMetric(t, "Count", fullyAdmittedMetric, 10/secondsPerHour, "", nil)

	leaderErr = errors.New("no leader election")
	assert.ErrorIs(t, c.Run(), leaderErr, "the run fails when the leader is unknown")
}

func TestLosingTheLeadStopsThePodSource(t *testing.T) {
	leader := true
	c, _, _ := newTestCheck(t, func() (bool, error) { return leader, nil })
	pods := &fakeKAI{}
	c.kai = newKAIGoodput(pods, pods)

	leader = false
	require.NoError(t, c.Run())
	assert.Equal(t, 1, pods.stops)
}

func TestRunForgetsUnsetWorkloads(t *testing.T) {
	c, sender, now := newTestCheck(t, func() (bool, error) { return true, nil })
	w := kueueWorkload("w", "running", 1, 1)
	setWorkload(c, w)
	require.NoError(t, c.Run())

	c.apply(workloadmeta.Event{Type: workloadmeta.EventTypeUnset, Entity: w})
	*now = at(10)
	require.NoError(t, c.Run())
	sender.AssertNumberOfCalls(t, "Count", 0)
}

func TestConfigureSkipsTheInstanceWhenBothSchedulersAreOff(t *testing.T) {
	sender := mocksender.NewMockSender(t, CheckName)
	cfg := configmock.NewMockWithOverrides(t, map[string]interface{}{
		"cluster_agent.kueue.goodput.enabled":         true,
		"cluster_agent.kai_scheduler.goodput.enabled": true,
	})
	option := Factory(nil, cfg)
	factory, ok := option.Get()
	require.True(t, ok)
	c := factory()

	err := c.Configure(sender.GetSenderManager(), 0, nil, nil, "test", "provider")

	assert.ErrorIs(t, err, check.ErrSkipCheckInstance, "goodput needs its scheduler to be enabled")
}
