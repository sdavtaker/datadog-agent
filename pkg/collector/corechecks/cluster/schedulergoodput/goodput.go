// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

//go:build kubeapiserver

package schedulergoodput

import (
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"

	gpuutil "github.com/DataDog/datadog-agent/pkg/util/gpu"
)

const (
	badputMetric        = "gpu.scheduling.badput_time"
	fullyAdmittedMetric = "gpu.scheduling.fully_admitted_time"
	secondsPerHour      = 3600.0

	// gpuProductLabel is the node label that carries the GPU model, which a
	// pod can require in its node selector or node affinity, and a Kueue
	// ResourceFlavor can set in its node labels.
	gpuProductLabel = "nvidia.com/gpu.product"
)

// gpuResources are the extended resources counted as whole GPUs. MIG profiles
// and other partitions are not counted.
var gpuResources = []corev1.ResourceName{"nvidia.com/gpu", "amd.com/gpu"}

func isGPUResource(name string) bool {
	for _, resource := range gpuResources {
		if string(resource) == name {
			return true
		}
	}
	return false
}

// The badput reasons are general categories shared by every scheduler, from
// the design doc. The scheduler's own reason is submitted as scheduler_reason.
const (
	quotaOrCapacity        = "quota_or_capacity"
	placementOrTopology    = "placement_or_topology"
	configurationOrRequest = "configuration_or_request"
	preemptionOrReclaim    = "preemption_or_reclaim"
	startupOrSystem        = "startup_or_system"
	otherOrUnknown         = "other_or_unknown"
)

// category is the metric a workload contributes to while it is in a state.
type category int

const (
	categoryNone category = iota
	categoryBadput
	categoryFullyAdmitted
)

// observation is a workload as seen on one run.
type observation struct {
	state    string
	category category
	gpus     float64
	gpuType  string
	// tags identify the workload and its queue.
	tags []string
	// reason is the raw reason of a badput state (scheduler_reason), and cause
	// its general category (reason).
	reason string
	cause  string
	// finished is true once the workload completed: it contributes its last
	// interval and is not tracked any longer.
	finished bool
	// finishedAt is when the workload, or its last pod, completed. It cuts the
	// last interval.
	finishedAt time.Time
	// ownerFinishedAt is when the owning Job of a KAI PodGroup completed or
	// failed, which can be later than its last pod.
	ownerFinishedAt time.Time

	// queue and localQueue are kept to hold the queue of a workload when it
	// cannot be resolved for a moment.
	queue      string
	localQueue string
	// mixedGPUTypes is true when the workload uses several GPU models, so that
	// a model seen before is not kept.
	mixedGPUTypes bool
}

// contribution is the GPU time of one workload over the interval since the
// previous run, attributed to the state it was in at the start of the interval.
type contribution struct {
	category category
	gpus     float64
	seconds  float64
	tags     []string
	gpuType  string
	reason   string
	cause    string
}

// cutoffFunc returns when the interval since previousRun ends for a workload
// whose state changed from previous to current, if it ends before the run.
type cutoffFunc func(previous, current observation, previousRun time.Time) (time.Time, bool)

// tracker keeps the observations of the previous run and computes the
// contributions of the next one. It samples each workload at every run and
// holds its state until the next one: a workload only contributes fully
// admitted time for an interval that started with it fully runnable, so
// badput never stops before the workload is seen runnable.
type tracker struct {
	previous    map[string]observation
	previousRun time.Time
	cutoff      cutoffFunc
}

func newTracker(cutoff cutoffFunc) *tracker {
	return &tracker{cutoff: cutoff}
}

// reset forgets the baseline, so that the next run does not attribute an
// interval whose state was not observed.
func (t *tracker) reset() {
	t.previous = nil
	t.previousRun = time.Time{}
}

// tracked returns the observation of the previous run of a workload.
func (t *tracker) tracked(uid string) (observation, bool) {
	o, found := t.previous[uid]
	return o, found
}

// update records the observations of a run and returns the contributions of
// the interval since the previous one. now must carry a monotonic reading, so
// that a change of the wall clock cannot make an interval negative.
func (t *tracker) update(current map[string]observation, now time.Time) []contribution {
	var contributions []contribution
	if t.previous != nil {
		if elapsed := now.Sub(t.previousRun).Seconds(); elapsed > 0 {
			contributions = t.contributions(current, elapsed)
		}
	}

	next := make(map[string]observation, len(current))
	for uid, o := range current {
		// A finished workload contributed its last interval. A workload that
		// disappeared is dropped without one, as when it was deleted is unknown.
		if !o.finished {
			next[uid] = o
		}
	}
	t.previous = next
	t.previousRun = now
	return contributions
}

func (t *tracker) contributions(current map[string]observation, elapsed float64) []contribution {
	uids := make([]string, 0, len(current))
	for uid := range current {
		uids = append(uids, uid)
	}
	sort.Strings(uids)

	var contributions []contribution
	for _, uid := range uids {
		previous, found := t.previous[uid]
		if !found || previous.category == categoryNone || previous.gpus <= 0 {
			continue
		}
		seconds := elapsed
		if cutoff, ok := t.cutoff(previous, current[uid], t.previousRun); ok {
			// Clamped to the interval, in case the API server and Agent clocks disagree.
			seconds = min(max(cutoff.Sub(t.previousRun).Seconds(), 0), elapsed)
		}
		contributions = append(contributions, contribution{
			category: previous.category,
			gpus:     previous.gpus,
			seconds:  seconds,
			tags:     previous.tags,
			gpuType:  previous.gpuType,
			reason:   previous.reason,
			cause:    previous.cause,
		})
	}
	return contributions
}

// point is one metric value to submit.
type point struct {
	metric string
	value  float64
	tags   []string
}

// points returns the metric values of the contributions, in GPU-hours, one
// series per workload and metric. Both metrics are submitted for each workload,
// the other one as 0, so that the goodput of a group whose workloads all wait,
// or all run, is 0 or 1 rather than missing. Only badput carries the reason.
func points(contributions []contribution) []point {
	var out []point
	for _, c := range contributions {
		tags := append([]string{}, c.tags...)
		if c.gpuType != "" {
			tags = append(tags, "gpu_type:"+c.gpuType)
		}
		hours := c.gpus * c.seconds / secondsPerHour
		if c.category == categoryBadput {
			cause := c.cause
			if cause == "" {
				cause = otherOrUnknown
			}
			badputTags := append(append([]string{}, tags...), "reason:"+cause)
			if c.reason != "" {
				badputTags = append(badputTags, "scheduler_reason:"+c.reason)
			}
			out = append(out, point{badputMetric, hours, badputTags}, point{fullyAdmittedMetric, 0, tags})
			continue
		}
		out = append(out, point{fullyAdmittedMetric, hours, tags}, point{badputMetric, 0, tags})
	}
	return out
}

// podGPUs returns the GPU request of a pod as the kube-scheduler computes it:
// the largest of its containers with their sidecars, and of each init
// container with the sidecars started before it.
func podGPUs(spec *corev1.PodSpec) (float64, error) {
	var running float64
	for i := range spec.Containers {
		gpus, err := containerGPUs(&spec.Containers[i])
		if err != nil {
			return 0, err
		}
		running += gpus
	}
	var initPeak, sidecars float64
	for i := range spec.InitContainers {
		container := &spec.InitContainers[i]
		gpus, err := containerGPUs(container)
		if err != nil {
			return 0, err
		}
		if container.RestartPolicy != nil && *container.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars += gpus
		} else {
			initPeak = max(initPeak, sidecars+gpus)
		}
	}
	return max(running+sidecars, initPeak), nil
}

func containerGPUs(container *corev1.Container) (float64, error) {
	var total float64
	for _, name := range gpuResources {
		// Kubernetes defaults the request of an extended resource to its limit,
		// and requires them to match.
		quantity, found := container.Resources.Requests[name]
		if !found {
			quantity, found = container.Resources.Limits[name]
		}
		if !found {
			continue
		}
		if quantity.Sign() < 0 {
			return 0, fmt.Errorf("negative %s quantity %s", name, quantity.String())
		}
		total += quantity.AsApproximateFloat64()
	}
	return total, nil
}

// podGPUModel returns the GPU model that a pod explicitly requires, or "".
// It comes from a node selector, or from a required node affinity whose terms
// all require a single model with In. A pod that does not constrain the model,
// or that allows several, has none: it is not guessed.
func podGPUModel(spec *corev1.PodSpec) string {
	if label, found := spec.NodeSelector[gpuProductLabel]; found {
		return gpuModel(label)
	}
	if spec.Affinity == nil || spec.Affinity.NodeAffinity == nil || spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return ""
	}
	// Terms are alternatives, so each one must require the same single model.
	var termModels []string
	for _, term := range spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		model := ""
		for _, expression := range term.MatchExpressions {
			if expression.Key == gpuProductLabel && expression.Operator == corev1.NodeSelectorOpIn {
				models := make([]string, 0, len(expression.Values))
				for _, value := range expression.Values {
					models = append(models, gpuModel(value))
				}
				model = single(models)
				break
			}
		}
		termModels = append(termModels, model)
	}
	return single(termModels)
}

// gpuModel returns the GPU model of a nvidia.com/gpu.product label value, such
// as a100 for NVIDIA-A100-SXM4-80GB, as the Agent tags its GPU metrics.
func gpuModel(label string) string {
	return gpuutil.ExtractGPUType(gpuutil.GFDLabelToGPUDeviceName(label))
}

// single returns the only value of a list, or "" when it is empty, has an
// unknown ("") value, or has different values.
func single(values []string) string {
	if len(values) == 0 {
		return ""
	}
	for _, value := range values {
		if value == "" || value != values[0] {
			return ""
		}
	}
	return values[0]
}

// distinctKnown returns the number of distinct known ("" excluded) values.
func distinctKnown(values []string) int {
	seen := map[string]struct{}{}
	for _, value := range values {
		if value != "" {
			seen[value] = struct{}{}
		}
	}
	return len(seen)
}
