// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

//go:build kubeapiserver

package schedulergoodput

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	workloadmeta "github.com/DataDog/datadog-agent/comp/core/workloadmeta/def"
)

func newFakeInformerPods(pods ...corev1.Pod) *informerPods {
	objects := make([]runtime.Object, 0, len(pods))
	for i := range pods {
		objects = append(objects, &pods[i])
	}
	p := newInformerPods("kai-scheduler")
	p.newClient = func() (kubernetes.Interface, error) { return fake.NewSimpleClientset(objects...), nil }
	return p
}

// listWhenSynced lists the pods once the informer synced.
func listWhenSynced(t *testing.T, p *informerPods) []*corev1.Pod {
	t.Helper()
	var pods []*corev1.Pod
	require.Eventually(t, func() bool {
		var err error
		pods, err = p.list()
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	return pods
}

func TestInformerPodsStartStopAndRestart(t *testing.T) {
	p := newFakeInformerPods(kaiPod("pg", 0, "1"))

	pods := listWhenSynced(t, p)
	require.Len(t, pods, 1)
	assert.Equal(t, "pg", pods[0].Annotations[kaiPodGroupAnnotation])

	p.stop()
	assert.Nil(t, p.stopCh, "the informer is stopped")
	assert.Len(t, listWhenSynced(t, p), 1, "the next list starts it again")

	p.close()
	_, err := p.list()
	assert.ErrorIs(t, err, errPodSourceClosed, "a closed source does not start again")
	assert.Nil(t, p.stopCh)
}

func TestRunDoesNotCountUntilThePodsAreListed(t *testing.T) {
	c, sender, now := newTestCheck(t, func() (bool, error) { return true, nil })
	pods := &fakeKAI{podsErr: errPodsNotSynced}
	c.kai = newKAIGoodput(pods, pods)
	c.apply(workloadmeta.Event{Type: workloadmeta.EventTypeSet, Entity: newKAIPodGroup("pg")})

	for _, seconds := range []float64{0, 10, 20} {
		*now = at(seconds)
		require.NoError(t, c.Run())
	}
	sender.AssertNumberOfCalls(t, "Count", 0)
	assert.False(t, c.kai.apiFailing, "waiting for the first list is not an API failure")
}

// TestCancelDuringRuns cancels the check while runs list the pods, as the
// collector may. Run it with -race.
func TestCancelDuringRuns(t *testing.T) {
	c, _, _ := newTestCheck(t, func() (bool, error) { return true, nil })
	c.ctx, c.cancel = context.WithCancel(context.Background())
	source := newFakeInformerPods(kaiPod("pg", 0, "1"))
	c.kai = newKAIGoodput(source, &fakeKAI{})
	c.apply(workloadmeta.Event{Type: workloadmeta.EventTypeSet, Entity: newKAIPodGroup("pg")})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = c.Run()
		}
	}()
	time.Sleep(5 * time.Millisecond)
	c.Cancel()
	wg.Wait()

	require.NoError(t, c.Run())
	source.mu.Lock()
	defer source.mu.Unlock()
	assert.True(t, source.closed)
	assert.Nil(t, source.stopCh, "no informer is left running after Cancel")
	assert.Nil(t, c.kai.tracker.previous, "the run after Cancel forgets the baseline")
}
