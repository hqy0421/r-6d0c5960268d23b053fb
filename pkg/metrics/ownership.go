package metrics

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Observation identifies the source of a single container image lookup. It is
// captured before the (potentially slow) registry query and carried through to
// metric publication, so that a result can be proven to still belong to the
// same pod instance and image configuration that produced it.
type Observation struct {
	Namespace     string
	Pod           string
	PodUID        types.UID
	Container     string
	ContainerType string
	// Image is the container image (spec) that was observed when the lookup
	// started. A result carrying an image the pod no longer references is
	// considered stale and must not be published.
	Image string
	// MetricImage is the image string used in the emitted metric labels. It
	// normally equals Image, but may differ when an annotation overrides the
	// registry URL for lookups. Admission always validates against Image (the
	// actual pod spec), never against this label-only value.
	MetricImage string
}

// containerKey identifies a single (init) container's metric series within a
// pod. Init containers and regular containers sharing a name are distinct.
type containerKey struct {
	namespace     string
	pod           string
	container     string
	containerType string
}

// containerOwner records which pod instance (UID) and image configuration last
// owned the metric series for a given container.
type containerOwner struct {
	podUID types.UID
	image  string
}

func containerKeyFrom(o Observation) containerKey {
	return containerKey{
		namespace:     o.Namespace,
		pod:           o.Pod,
		container:     o.Container,
		containerType: o.ContainerType,
	}
}

// metricImage returns the image to use in metric labels, falling back to the
// observed spec image when no label-specific override was supplied.
func (o Observation) metricImage() string {
	if o.MetricImage != "" {
		return o.MetricImage
	}
	return o.Image
}

// admitObservation verifies that the observation still describes a live pod
// instance and current image configuration before any metric is published.
//
// An observation is rejected when:
//   - the pod no longer exists (or is being deleted);
//   - a same-named pod has been recreated with a different UID, so the result
//     belongs to an old pod instance;
//   - the observed container has been removed from the pod;
//   - the container's image configuration has changed since the lookup started.
//
// A rejected observation is explicitly invalidated: any metric series it owned
// are removed so stale data cannot stay in, or enter, the scrape output.
// Series belonging to other still-valid containers are left untouched.
func (m *Metrics) admitObservation(ctx context.Context, o Observation) bool {
	pod := &corev1.Pod{}
	if err := m.cache.Get(ctx, types.NamespacedName{Name: o.Pod, Namespace: o.Namespace}, pod); err != nil {
		m.invalidateObservation(o, "pod no longer exists")
		return false
	}
	if pod.GetDeletionTimestamp() != nil {
		m.invalidateObservation(o, "pod is being deleted")
		return false
	}

	// A same-named pod that was recreated carries a different UID. Only an
	// observation produced by the current pod instance may publish to it.
	if len(o.PodUID) > 0 && pod.UID != o.PodUID {
		m.invalidateObservation(o, "pod UID no longer matches the observed pod instance")
		return false
	}

	container, ok := findContainer(pod, o.Container, o.ContainerType)
	if !ok {
		m.invalidateObservation(o, "container no longer exists on pod")
		return false
	}

	// The image configuration observed at lookup time must still match.
	if container.Image != o.Image {
		m.invalidateObservation(o, "container image configuration no longer matches the observation")
		return false
	}

	m.owners[containerKeyFrom(o)] = containerOwner{podUID: pod.UID, image: container.Image}
	return true
}

// invalidateObservation removes the metric series owned by the observation and
// drops its ownership entry. Deletion is ownership-scoped: if a newer
// observation for the same container name has already taken over the series
// (for example a recreated pod), the stale observation does nothing instead of
// wiping the current series.
func (m *Metrics) invalidateObservation(o Observation, reason string) {
	m.log.WithField("metric", "observation").Warnf(
		"discarding stale observation for %s/%s/%s (%s): %s",
		o.Namespace, o.Pod, o.Container, o.ContainerType, reason,
	)

	key := containerKeyFrom(o)
	owner, ok := m.owners[key]
	if !ok || !owner.matches(o) {
		// The series either no longer exist, or now belong to a newer
		// observation. Nothing belonging to this observation remains.
		return
	}

	m.deleteContainerMetrics(o.Namespace, o.Pod, o.Container, o.ContainerType)
	delete(m.owners, key)
}

// matches reports whether the ownership entry was produced by the given
// observation (same pod instance UID and spec image).
func (owner containerOwner) matches(o Observation) bool {
	return owner.podUID == o.PodUID && owner.image == o.Image
}

// PruneStaleContainers reconciles the ownership index against the pod's current
// state. It removes metric series for:
//   - containers that no longer exist on the pod, while keeping the series of
//     every other still-valid container;
//   - containers owned by a previous pod instance (a same-named pod recreated
//     with a different UID);
//   - containers whose image configuration no longer matches the current spec.
//
// Pruning runs at the start of every reconcile, so results that cannot be
// revalidated against the current object are invalidated promptly.
func (m *Metrics) PruneStaleContainers(pod *corev1.Pod) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for key, owner := range m.owners {
		if key.namespace != pod.Namespace || key.pod != pod.Name {
			continue
		}

		// The same-named pod has been recreated since the series was written.
		if len(owner.podUID) > 0 && owner.podUID != pod.UID {
			m.invalidateOwner(key, owner, "pod UID no longer matches the current pod instance")
			continue
		}

		container, ok := findContainer(pod, key.container, key.containerType)
		if !ok {
			// The container was removed; only its own series are deleted.
			m.invalidateOwner(key, owner, "container no longer exists on pod")
			continue
		}

		if container.Image != owner.image {
			m.invalidateOwner(key, owner, "container image configuration no longer matches the current spec")
			continue
		}
	}
}

func (m *Metrics) invalidateOwner(key containerKey, owner containerOwner, reason string) {
	m.log.WithField("metric", "observation").Warnf(
		"invalidating stale metrics for %s/%s/%s (%s, image %q): %s",
		key.namespace, key.pod, key.container, key.containerType, owner.image, reason,
	)
	m.deleteContainerMetrics(key.namespace, key.pod, key.container, key.containerType)
	delete(m.owners, key)
}

// deleteContainerMetrics removes every metric series for a single container.
// The caller must hold m.mu.
func (m *Metrics) deleteContainerMetrics(namespace, pod, container, containerType string) {
	labels := buildContainerPartialLabels(namespace, pod, container, containerType)
	m.containerImageVersion.DeletePartialMatch(labels)
	m.containerImageDuration.DeletePartialMatch(labels)
	m.containerImageChecked.DeletePartialMatch(labels)
	m.containerImageErrors.DeletePartialMatch(labels)
	m.containerImageTimestamp.DeletePartialMatch(labels)
	m.containerImageAvailable.DeletePartialMatch(labels)
}

// removeOwner deletes the ownership entry for a container, if present. The
// caller must hold m.mu.
func (m *Metrics) removeOwner(namespace, pod, container, containerType string) {
	delete(m.owners, containerKey{
		namespace:     namespace,
		pod:           pod,
		container:     container,
		containerType: containerType,
	})
}

// removePodOwners deletes every ownership entry belonging to the named pod. The
// caller must hold m.mu.
func (m *Metrics) removePodOwners(namespace, pod string) {
	for key := range m.owners {
		if key.namespace == namespace && key.pod == pod {
			delete(m.owners, key)
		}
	}
}

// findContainer returns the named container from the pod, distinguishing init
// containers from regular containers.
func findContainer(pod *corev1.Pod, name, containerType string) (corev1.Container, bool) {
	if containerType == "init" {
		for _, container := range pod.Spec.InitContainers {
			if container.Name == name {
				return container, true
			}
		}
		return corev1.Container{}, false
	}

	for _, container := range pod.Spec.Containers {
		if container.Name == name {
			return container, true
		}
	}
	return corev1.Container{}, false
}
