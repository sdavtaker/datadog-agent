// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

//go:build kubeapiserver

package schedulergoodput

import (
	"context"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/DataDog/datadog-agent/pkg/util/kubernetes/apiserver"
)

// informerPods watches the pods that KAI schedules, selected on the API server
// by spec.schedulerName, so that a run reads them from memory instead of
// listing the pods of the cluster. It starts on the first list, which only the
// leader makes, and stops when the replica loses the lead or the check stops.
type informerPods struct {
	schedulerName string

	stopCh chan struct{}
	lister corelisters.PodLister
	synced cache.InformerSynced
}

func newInformerPods(schedulerName string) *informerPods {
	return &informerPods{schedulerName: schedulerName}
}

func (p *informerPods) list() ([]*corev1.Pod, error) {
	if p.lister == nil {
		if err := p.start(); err != nil {
			return nil, err
		}
	}
	if !p.synced() {
		return nil, errPodsNotSynced
	}
	return p.lister.List(labels.Everything())
}

func (p *informerPods) start() error {
	client, err := apiserver.GetAPIClient()
	if err != nil {
		return fmt.Errorf("getting the API server client: %w", err)
	}
	selector := fields.OneTermEqualSelector("spec.schedulerName", p.schedulerName).String()
	factory := informers.NewSharedInformerFactoryWithOptions(client.InformerCl, 0,
		informers.WithTweakListOptions(func(options *metav1.ListOptions) { options.FieldSelector = selector }))
	pods := factory.Core().V1().Pods()
	if err := pods.Informer().SetTransform(slimPod); err != nil {
		return fmt.Errorf("setting the pod transform: %w", err)
	}
	p.lister = pods.Lister()
	p.synced = pods.Informer().HasSynced
	p.stopCh = make(chan struct{})
	factory.Start(p.stopCh)
	return nil
}

func (p *informerPods) stop() {
	if p.stopCh != nil {
		close(p.stopCh)
	}
	p.stopCh, p.lister, p.synced = nil, nil, nil
}

// slimPod keeps only what the scheduling goodput reads of a pod, to keep the
// memory of the informer small.
func slimPod(obj interface{}) (interface{}, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		// Such as a cache.DeletedFinalStateUnknown, which is kept as is.
		return obj, nil
	}
	slim := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              pod.Name,
			Namespace:         pod.Namespace,
			UID:               pod.UID,
			ResourceVersion:   pod.ResourceVersion,
			DeletionTimestamp: pod.DeletionTimestamp,
		},
		Spec: corev1.PodSpec{
			NodeSelector: pod.Spec.NodeSelector,
			Affinity:     pod.Spec.Affinity,
		},
		Status: corev1.PodStatus{Phase: pod.Status.Phase},
	}
	for _, annotation := range []string{kaiPodGroupAnnotation, kaiGPUFractionAnnotation} {
		if value, found := pod.Annotations[annotation]; found {
			if slim.Annotations == nil {
				slim.Annotations = map[string]string{}
			}
			slim.Annotations[annotation] = value
		}
	}
	for _, container := range pod.Spec.Containers {
		slim.Spec.Containers = append(slim.Spec.Containers, corev1.Container{Resources: container.Resources})
	}
	for _, container := range pod.Spec.InitContainers {
		slim.Spec.InitContainers = append(slim.Spec.InitContainers, corev1.Container{Resources: container.Resources, RestartPolicy: container.RestartPolicy})
	}
	slim.Status.InitContainerStatuses = terminatedStatuses(pod.Status.InitContainerStatuses)
	slim.Status.ContainerStatuses = terminatedStatuses(pod.Status.ContainerStatuses)
	return slim, nil
}

func terminatedStatuses(statuses []corev1.ContainerStatus) []corev1.ContainerStatus {
	var out []corev1.ContainerStatus
	for _, status := range statuses {
		if status.State.Terminated != nil {
			out = append(out, corev1.ContainerStatus{State: corev1.ContainerState{Terminated: status.State.Terminated}})
		}
	}
	return out
}

// apiServerJobs reads Jobs with the API server client of the Cluster Agent.
type apiServerJobs struct{}

func (apiServerJobs) getJob(ctx context.Context, namespace, name string) (*batchv1.Job, error) {
	client, err := apiserver.GetAPIClient()
	if err != nil {
		return nil, fmt.Errorf("getting the API server client: %w", err)
	}
	job, err := client.Cl.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("getting Job %s/%s: %w", namespace, name, err)
	}
	return job, nil
}
