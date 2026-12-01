// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

//go:build kubeapiserver

package schedulergoodput

import (
	"context"
	"fmt"
	"strconv"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubernetesresourceparsers "github.com/DataDog/datadog-agent/comp/core/workloadmeta/collectors/util/kubernetes_resource_parsers"
	workloadmeta "github.com/DataDog/datadog-agent/comp/core/workloadmeta/def"
	"github.com/DataDog/datadog-agent/pkg/util/kubernetes/apiserver"
	"github.com/DataDog/datadog-agent/pkg/util/log"
)

// States of a KAI PodGroup. KAI has no equivalent of the Kueue PodsReady
// condition: a PodGroup only records when the scheduler last allocated or
// evicted its pods, and it keeps its UnschedulableOnNodePool condition while
// only some of its pods run. Whether a PodGroup is fully runnable is therefore
// read from its pods.
const (
	// kaiWaiting is not fully runnable: some active pods are pending, or fewer
	// than minMember run, or the owning Job will create pods again.
	kaiWaiting = "waiting"
	// kaiPreempted is evicted after its last start and not fully running again.
	kaiPreempted = "preempted"
	// kaiRunnable has every active pod running, and at least minMember of them.
	kaiRunnable = "runnable"
	// kaiInactive has no active pod and its owning Job is suspended.
	kaiInactive = "inactive"
	// kaiNoPods has no pod and no owning batch Job known to create them, such as
	// a PodGroup left behind by another controller: nothing says it waits.
	kaiNoPods = "no_pods"
	// kaiFinished has no active pod left, and its owning Job completed or
	// failed, or, without a known owner, a pod completed.
	kaiFinished = "finished"

	kaiScheduler = "kai"

	kaiUnschedulableCondition = "UnschedulableOnNodePool"
	// kaiPodGroupAnnotation names the PodGroup of a pod.
	kaiPodGroupAnnotation = "pod-group-name"
	// kaiGPUFractionAnnotation holds the fraction of a GPU that a pod using KAI
	// GPU sharing requests, instead of a resource request.
	kaiGPUFractionAnnotation = "gpu-fraction"

	// ownerStatusTTL is how long the status of an active or suspended owning
	// Job is reused before it is read again.
	ownerStatusTTL = 60 * time.Second
	kaiAPITimeout  = 30 * time.Second
)

var kaiStateCategory = map[string]category{
	kaiWaiting:   categoryBadput,
	kaiPreempted: categoryBadput,
	kaiRunnable:  categoryFullyAdmitted,
}

// kaiReasonCategories maps KAI reasons to the general categories. A reason
// that is not listed is other_or_unknown: that includes PodSchedulingErrors,
// which covers both missing capacity and unsatisfied placement.
var kaiReasonCategories = map[string]string{
	"NonPreemptibleOverQuota":   quotaOrCapacity,
	"OverLimit":                 quotaOrCapacity,
	"PreemptionDelayNotElapsed": preemptionOrReclaim,
	"QueueDoesNotExist":         configurationOrRequest,
	"PodSchedulingErrors":       otherOrUnknown,
}

// Reasons the check derives when KAI reports none. They are submitted as
// scheduler_reason, so that the waits they stand for can be told apart.
const (
	// kaiPodsPending is a PodGroup that KAI scheduled, but none of whose
	// active pods runs yet (image pull, node or kubelet startup).
	kaiPodsPending = "PodsPending"
	// kaiPartiallyRunning is partial scheduling: some active pods run, others
	// do not, so the PodGroup cannot make progress yet.
	kaiPartiallyRunning = "PartiallyRunning"
	// kaiNoPodsReason is a PodGroup whose Job has not created its pods yet, or
	// created them again after an eviction.
	kaiNoPodsReason = "NoPods"
	// kaiEvicted is a PodGroup that KAI evicted and has not started again.
	kaiEvicted = "Evicted"
)

var kaiDerivedReasonCategories = map[string]string{
	kaiPodsPending:      startupOrSystem,
	kaiPartiallyRunning: startupOrSystem,
	kaiNoPodsReason:     startupOrSystem,
	kaiEvicted:          preemptionOrReclaim,
}

// kaiAPI reads the pods and Jobs that the scheduling goodput of KAI PodGroups
// needs, which the Cluster Agent workloadmeta does not hold.
type kaiAPI interface {
	// listPods returns the pods of every namespace that the scheduler schedules.
	listPods(ctx context.Context, schedulerName string) ([]corev1.Pod, error)
	// getJob returns a batch Job, or nil when it does not exist.
	getJob(ctx context.Context, namespace, name string) (*batchv1.Job, error)
}

// ownerStatus is the status of the owning batch Job of a PodGroup.
type ownerStatus struct {
	// finishedAt is when the Job completed or failed, zero while it is active
	// and will create pods again.
	finishedAt time.Time
	// suspended is true when the Job is suspended, so it creates no pods
	// until it is resumed.
	suspended bool
}

type cachedOwner struct {
	status ownerStatus
	readAt time.Time
}

type kaiPodGroup struct {
	*workloadmeta.KubernetesKAIPodGroup
	data *kubernetesresourceparsers.KAIPodGroupEvents
}

// kaiGoodput computes the scheduling goodput of KAI PodGroups.
type kaiGoodput struct {
	api           kaiAPI
	schedulerName string
	tracker       *tracker
	owners        map[string]cachedOwner
	now           func() time.Time

	apiFailing        bool
	jobLookupsFailing bool
	skipping          bool
}

func newKAIGoodput(api kaiAPI, schedulerName string) *kaiGoodput {
	return &kaiGoodput{
		api:           api,
		schedulerName: schedulerName,
		tracker:       newTracker(kaiCutoff),
		owners:        map[string]cachedOwner{},
		now:           time.Now,
	}
}

// kaiCutoff returns when the last interval of a PodGroup ends. Running ends
// with the last pod, whether the Job then retries or completes: the time the
// Job controller takes to mark the Job complete is not GPU time. A wait, such
// as for a retry, lasts until the Job gives up, which can be after its last pod.
func kaiCutoff(previous, current observation, previousRun time.Time) (time.Time, bool) {
	podCutoff := current.finishedAt
	if !podCutoff.IsZero() && podCutoff.Before(previousRun) {
		// A pod that terminated before the previous run belongs to an earlier
		// attempt, such as a failed pod kept after its retry was deleted, so it
		// cannot end this interval.
		podCutoff = time.Time{}
	}
	switch {
	case previous.state == kaiRunnable:
		if podCutoff.IsZero() {
			podCutoff = current.ownerFinishedAt
		}
		return podCutoff, !podCutoff.IsZero()
	case current.state == kaiFinished:
		cutoff := podCutoff
		if current.ownerFinishedAt.After(cutoff) {
			cutoff = current.ownerFinishedAt
		}
		return cutoff, !cutoff.IsZero()
	default:
		return time.Time{}, false
	}
}

// collect returns the contributions of the PodGroups since the previous run.
func (k *kaiGoodput) collect(ctx context.Context, entities []*workloadmeta.KubernetesKAIPodGroup, now time.Time) []contribution {
	listCtx, cancel := context.WithTimeout(ctx, kaiAPITimeout)
	pods, err := k.api.listPods(listCtx, k.schedulerName)
	cancel()
	if err != nil {
		// Without a complete run the next interval cannot be attributed, so it
		// starts a new baseline. Only the first failure of a streak warns, such
		// as while listing pods is not allowed.
		k.tracker.reset()
		if !k.apiFailing {
			log.Warnf("Cannot collect KAI scheduling goodput from the Kubernetes API: %v", err)
		}
		k.apiFailing = true
		return nil
	}
	k.apiFailing = false

	podGroups := make([]kaiPodGroup, 0, len(entities))
	for _, entity := range entities {
		data, ok := entity.SchedulerEvents.(*kubernetesresourceparsers.KAIPodGroupEvents)
		if entity.UID == "" || !ok || data == nil || data.Goodput == nil {
			continue
		}
		podGroups = append(podGroups, kaiPodGroup{entity, data})
	}

	podsByGroup := groupPods(pods)
	owners := k.ownerStatuses(ctx, podGroups, podsByGroup)
	current := make(map[string]observation, len(podGroups))
	skipped := 0
	for _, pg := range podGroups {
		var owner *ownerStatus
		if status, found := owners[pg.UID]; found {
			owner = &status
		}
		previous, tracked := k.tracker.tracked(pg.UID)
		o, gpusKnown, err := observeKAI(pg, podsByGroup[podGroupKey{pg.Namespace, pg.Name}], owner)
		if err != nil {
			// Not tracking it means it re-baselines once it can be read, instead
			// of contributing a guess.
			skipped++
			log.Debugf("Scheduling goodput: skipping KAI PodGroup %s/%s: %v", pg.Namespace, pg.Name, err)
			continue
		}
		if !gpusKnown {
			// Pods can be briefly missing, such as between an eviction and the
			// replacement pod: keep the request and the GPU model, so that the
			// series of a PodGroup do not change meanwhile.
			o.gpus, o.gpuType = 0, ""
			if tracked {
				o.gpus, o.gpuType = previous.gpus, previous.gpuType
			}
		}
		if o.gpus <= 0 && !tracked {
			continue
		}
		if o.finished && !tracked {
			// Already finished when first seen: there is no interval to attribute.
			continue
		}
		current[pg.UID] = o
	}
	if skipped > 0 && !k.skipping {
		log.Warnf("Scheduling goodput: %d KAI PodGroups could not be read and are not counted; enable debug logs for details", skipped)
	}
	k.skipping = skipped > 0

	return k.tracker.update(current, now)
}

// observeKAI classifies a PodGroup. gpusKnown is false when it has no active
// pod, so that the request of the previous run can be kept.
func observeKAI(pg kaiPodGroup, pods []*corev1.Pod, owner *ownerStatus) (observation, bool, error) {
	state, reason := classifyKAI(pg, pods, owner)
	o := observation{
		state:    state,
		category: kaiStateCategory[state],
		finished: state == kaiFinished,
		queue:    pg.QueueName,
		tags:     kaiTags(pg.Namespace, pg.Name, pg.QueueName),
	}
	if o.category == categoryBadput {
		o.reason = reason
		o.cause = kaiCause(state, reason)
	}
	if state == kaiFinished && owner != nil {
		o.ownerFinishedAt = owner.finishedAt
	}

	var models []string
	active := 0
	for _, pod := range pods {
		if !isActive(pod) {
			continue
		}
		active++
		gpus, err := kaiPodGPUs(pod)
		if err != nil {
			return observation{}, false, err
		}
		o.gpus += gpus
		if gpus > 0 {
			models = append(models, podGPUModel(&pod.Spec))
		}
	}
	if active == 0 {
		// Running stops when the last pod terminates, even if the Job retries.
		for _, pod := range pods {
			if finished := podFinishedAt(pod); finished.After(o.finishedAt) {
				o.finishedAt = finished
			}
		}
		return o, false, nil
	}
	o.gpuType = single(models)
	return o, true, nil
}

// classifyKAI classifies a PodGroup from its pods, and from its owning Job when
// it has no active pod. owner is nil when the owner is unknown: it is not a
// batch Job, or it was not or could not be read.
func classifyKAI(pg kaiPodGroup, pods []*corev1.Pod, owner *ownerStatus) (string, string) {
	var active []*corev1.Pod
	succeeded, terminated := 0, false
	for _, pod := range pods {
		switch {
		case isActive(pod):
			active = append(active, pod)
		case pod.Status.Phase == corev1.PodSucceeded:
			succeeded++
			terminated = true
		case pod.Status.Phase == corev1.PodFailed:
			terminated = true
		}
	}

	if len(active) == 0 {
		switch {
		case owner != nil && !owner.finishedAt.IsZero():
			return kaiFinished, ""
		case owner != nil && owner.suspended:
			return kaiInactive, ""
		case owner == nil && terminated:
			return kaiFinished, ""
		case owner == nil && len(pods) == 0:
			return kaiNoPods, ""
		}
		// Otherwise the Job is still active, so it will create pods again: after
		// an eviction or a failed pod, the PodGroup waits for its replacement.
	}

	running := 0
	for _, pod := range active {
		if isRunning(pod) {
			running++
		}
	}
	// Every active pod must run, not only minMember of them: a Job whose
	// PodGroup has the default minMember of 1 would otherwise be fully admitted
	// with one of its pods running and the others pending. Pods that already
	// completed count towards minMember, so a gang whose first ranks finished
	// keeps running fully admitted.
	if len(active) > 0 && running == len(active) && running+succeeded >= int(max(pg.data.Goodput.MinMember, 1)) {
		return kaiRunnable, ""
	}

	lastStart, lastEviction := pg.data.LastStartTime, pg.data.LastEvictionTime
	if !lastEviction.IsZero() && (lastStart.IsZero() || !lastEviction.Before(lastStart)) {
		return kaiPreempted, kaiEvicted
	}
	return kaiWaiting, kaiWaitingReason(pg.data, active, running)
}

// kaiWaitingReason returns the KAI reason a PodGroup waits, or, when KAI
// reports none, whether some of its active pods run, none does, or it has none.
func kaiWaitingReason(data *kubernetesresourceparsers.KAIPodGroupEvents, active []*corev1.Pod, running int) string {
	for _, condition := range data.SchedulingConditions {
		if condition.Type != kaiUnschedulableCondition || condition.Status != "True" {
			continue
		}
		for _, explanation := range condition.Explanations {
			if explanation.Reason != "" {
				return explanation.Reason
			}
		}
		if condition.Reason != "" {
			return condition.Reason
		}
		return kaiUnschedulableCondition
	}
	switch {
	case len(active) == 0:
		return kaiNoPodsReason
	case running > 0:
		return kaiPartiallyRunning
	default:
		return kaiPodsPending
	}
}

func kaiCause(state, reason string) string {
	if state == kaiPreempted {
		return preemptionOrReclaim
	}
	if cause, found := kaiReasonCategories[reason]; found {
		return cause
	}
	if cause, found := kaiDerivedReasonCategories[reason]; found {
		return cause
	}
	return otherOrUnknown
}

// kaiPodGPUs returns the GPU request of a pod, plus a KAI GPU fraction.
func kaiPodGPUs(pod *corev1.Pod) (float64, error) {
	gpus, err := podGPUs(&pod.Spec)
	if err != nil {
		return 0, err
	}
	if fraction := pod.Annotations[kaiGPUFractionAnnotation]; fraction != "" {
		value, err := strconv.ParseFloat(fraction, 64)
		if err != nil || value < 0 {
			return 0, fmt.Errorf("invalid %s annotation %q", kaiGPUFractionAnnotation, fraction)
		}
		gpus += value
	}
	return gpus, nil
}

// ownerStatuses returns the status of the owning batch Job of the tracked
// PodGroups without an active pod, by uid. Only those PodGroups need it, to
// tell a Job that will create pods again from one that is done, so a cluster
// normally makes no extra request. A finished Job is read once, and an active
// or suspended one at most every ownerStatusTTL.
func (k *kaiGoodput) ownerStatuses(ctx context.Context, podGroups []kaiPodGroup, podsByGroup map[podGroupKey][]*corev1.Pod) map[string]ownerStatus {
	now := k.now()
	owners := map[string]ownerStatus{}
	present := make(map[string]struct{}, len(podGroups))
	failures := 0
	for _, pg := range podGroups {
		present[pg.UID] = struct{}{}
		previous, tracked := k.tracker.tracked(pg.UID)
		if !tracked {
			continue
		}
		if hasActivePod(podsByGroup[podGroupKey{pg.Namespace, pg.Name}]) {
			// A status read before these pods ran says nothing about how the Job
			// ended once they stop.
			delete(k.owners, pg.UID)
			continue
		}
		if cached, found := k.owners[pg.UID]; found && (!cached.status.finishedAt.IsZero() || now.Sub(cached.readAt) < ownerStatusTTL) {
			owners[pg.UID] = cached.status
			continue
		}
		if pg.data.Goodput.OwnerJob == "" {
			continue
		}
		getCtx, cancel := context.WithTimeout(ctx, kaiAPITimeout)
		job, err := k.api.getJob(getCtx, pg.Namespace, pg.data.Goodput.OwnerJob)
		cancel()
		if err != nil {
			failures++
			log.Debugf("Scheduling goodput: cannot read Job %s/%s: %v", pg.Namespace, pg.data.Goodput.OwnerJob, err)
			continue
		}
		status := jobStatus(job, now)
		owners[pg.UID] = status
		if previous.state != kaiRunnable {
			// Right after its pods stop, the Job controller may not have marked
			// the Job finished yet, so that first read is not reused.
			k.owners[pg.UID] = cachedOwner{status: status, readAt: now}
		}
	}
	if failures > 0 && !k.jobLookupsFailing {
		// Those PodGroups are treated as having an unknown owner, so they stop
		// counting rather than guessing.
		log.Warnf("Scheduling goodput: cannot read the owning Job of %d KAI PodGroups without pods", failures)
	}
	k.jobLookupsFailing = failures > 0
	for uid := range k.owners {
		if _, found := present[uid]; !found {
			delete(k.owners, uid)
		}
	}
	return owners
}

// jobStatus returns whether a batch Job completed or failed, and when. A
// deleted Job will never create pods again.
func jobStatus(job *batchv1.Job, now time.Time) ownerStatus {
	if job == nil {
		return ownerStatus{finishedAt: now}
	}
	for _, condition := range job.Status.Conditions {
		if (condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed) && condition.Status == corev1.ConditionTrue {
			if condition.LastTransitionTime.IsZero() {
				return ownerStatus{finishedAt: now}
			}
			return ownerStatus{finishedAt: condition.LastTransitionTime.Time}
		}
	}
	return ownerStatus{suspended: job.Spec.Suspend != nil && *job.Spec.Suspend}
}

type podGroupKey struct{ namespace, name string }

func groupPods(pods []corev1.Pod) map[podGroupKey][]*corev1.Pod {
	groups := map[podGroupKey][]*corev1.Pod{}
	for i := range pods {
		pod := &pods[i]
		if name := pod.Annotations[kaiPodGroupAnnotation]; name != "" {
			key := podGroupKey{pod.Namespace, name}
			groups[key] = append(groups[key], pod)
		}
	}
	return groups
}

// isActive tells whether a pod holds its resources. Unknown means the node
// stopped reporting the pod, which still holds its GPUs.
func isActive(pod *corev1.Pod) bool {
	switch pod.Status.Phase {
	case corev1.PodPending, corev1.PodRunning, corev1.PodUnknown:
		return true
	}
	return false
}

func hasActivePod(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if isActive(pod) {
			return true
		}
	}
	return false
}

// isRunning tells whether a pod runs. A pod being deleted, such as an evicted
// one, is on its way out and does not count as running.
func isRunning(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil
}

// podFinishedAt returns when the last container of a pod terminated. Init
// containers count too: a pod whose init container failed has no other
// termination, and a native sidecar can terminate after the app containers.
func podFinishedAt(pod *corev1.Pod) time.Time {
	var finished time.Time
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for _, status := range statuses {
			if terminated := status.State.Terminated; terminated != nil && terminated.FinishedAt.After(finished) {
				finished = terminated.FinishedAt.Time
			}
		}
	}
	return finished
}

func kaiTags(namespace, name, queue string) []string {
	tags := []string{"job_scheduler:" + kaiScheduler}
	if namespace != "" {
		tags = append(tags, "kube_namespace:"+namespace)
	}
	if queue != "" {
		tags = append(tags, "kai_queue:"+queue, "job_scheduler_queue:"+queue)
	}
	return append(tags, "kai_pod_group:"+name, "job_scheduler_workload:"+name)
}

// apiServerKAI reads pods and Jobs with the API server client of the Cluster Agent.
type apiServerKAI struct{}

func (apiServerKAI) listPods(ctx context.Context, schedulerName string) ([]corev1.Pod, error) {
	client, err := apiserver.GetAPIClient()
	if err != nil {
		return nil, fmt.Errorf("getting the API server client: %w", err)
	}
	list, err := client.Cl.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: "spec.schedulerName=" + schedulerName,
	})
	if err != nil {
		return nil, fmt.Errorf("listing the pods of %s: %w", schedulerName, err)
	}
	return list.Items, nil
}

func (apiServerKAI) getJob(ctx context.Context, namespace, name string) (*batchv1.Job, error) {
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
