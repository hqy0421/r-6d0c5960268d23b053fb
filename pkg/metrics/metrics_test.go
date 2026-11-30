package metrics

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	types "k8s.io/apimachinery/pkg/types"
)

var fakek8s = fake.NewFakeClient()

// testObservation builds an observation matching a pod created by testPod.
func testObservation(namespace, pod, container, containerType, image string, uid types.UID) Observation {
	return Observation{
		Namespace:     namespace,
		Pod:           pod,
		PodUID:        uid,
		Container:     container,
		ContainerType: containerType,
		Image:         image,
	}
}

// testPod returns a pod with one regular and one init container. Both are
// named "container" (distinguished by container type in observations) and use
// the given image.
func testPod(namespace, name, image string, uid types.UID) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       uid,
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "container", Image: image},
			},
			Containers: []corev1.Container{
				{Name: "container", Image: image},
			},
		},
	}
}

func TestCache(t *testing.T) {
	client := fake.NewClientBuilder().WithObjects(
		testPod("namespace", "pod", "url", "uid-1"),
	).Build()
	m := New(logrus.NewEntry(logrus.New()), prometheus.NewRegistry(), client)

	// Lets add some Images/Metrics...
	for i, typ := range []string{"init", "container"} {
		version := fmt.Sprintf("0.1.%d", i)
		m.AddImage(testObservation("namespace", "pod", "container", typ, "url", "uid-1"), true, version, version)
	}

	// Check and ensure that the metrics are available...
	for i, typ := range []string{"init", "container"} {
		version := fmt.Sprintf("0.1.%d", i)
		mt, _ := m.containerImageVersion.GetMetricWith(
			buildFullLabels("namespace", "pod", "container", typ, "url", version, version),
		)
		count := testutil.ToFloat64(mt)
		assert.Equal(t, count, float64(1), "Expected to get a metric for containerImageVersion")
	}

	// as well as the lastUpdated...
	for _, typ := range []string{"init", "container"} {
		mt, err := m.containerImageChecked.GetMetricWith(buildLastUpdatedLabels("namespace", "pod", "container", typ, "url"))
		require.NoError(t, err)
		count := testutil.ToFloat64(mt)
		assert.GreaterOrEqual(t, count, float64(time.Now().Unix()))
	}

	// Remove said metrics...
	for _, typ := range []string{"init", "container"} {
		m.RemoveImage(testObservation("namespace", "pod", "container", typ, "url", "uid-1"))
	}
	// Ensure metrics and values return 0
	for i, typ := range []string{"init", "container"} {
		version := fmt.Sprintf("0.1.%d", i)
		mt, _ := m.containerImageVersion.GetMetricWith(
			buildFullLabels("namespace", "pod", "container", typ, "url", version, version),
		)
		count := testutil.ToFloat64(mt)
		assert.Equal(t, count, float64(0), "Expected NOT to get a metric for containerImageVersion")
	}
	// And the Last Updated is removed too
	for _, typ := range []string{"init", "container"} {
		mt, err := m.containerImageChecked.GetMetricWith(buildLastUpdatedLabels("namespace", "pod", "container", typ, "url"))
		require.NoError(t, err)
		count := testutil.ToFloat64(mt)
		assert.Equal(t, count, float64(0), "Expected to get a metric for containerImageChecked")
	}
}

func TestAddImageReplacesExistingVersionMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	client := fake.NewClientBuilder().WithObjects(
		testPod("namespace", "pod", "url", "uid-1"),
	).Build()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	obs := testObservation("namespace", "pod", "container", "container", "url", "uid-1")
	m.AddImage(obs, false, "1.0.0", "1.1.0")
	m.AddImage(obs, true, "1.1.0", "1.1.0")

	assert.Equal(t, 1,
		testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"),
	)
	assert.Equal(t, 1,
		testutil.CollectAndCount(m.containerImageChecked.MetricVec, MetricNamespace+"_last_checked"),
	)

	metricFamilies, err := reg.Gather()
	require.NoError(t, err)
	assert.False(t, hasMetricWithLabels(metricFamilies, MetricNamespace+"_is_latest_version", map[string]string{
		"namespace":       "namespace",
		"pod":             "pod",
		"container":       "container",
		"container_type":  "container",
		"image":           "url",
		"current_version": "1.0.0",
		"latest_version":  "1.1.0",
	}))

	currentMetric, err := m.containerImageVersion.GetMetricWith(
		buildFullLabels("namespace", "pod", "container", "container", "url", "1.1.0", "1.1.0"),
	)
	require.NoError(t, err)
	assert.Equal(t, float64(1), testutil.ToFloat64(currentMetric))
}

func hasMetricWithLabels(metricFamilies []*dto.MetricFamily, name string, labels map[string]string) bool {
	for _, metricFamily := range metricFamilies {
		if metricFamily.GetName() != name {
			continue
		}

		for _, metric := range metricFamily.GetMetric() {
			if metricHasLabels(metric, labels) {
				return true
			}
		}
	}

	return false
}

// hasMetricWithLabelSubset reports whether a series of the given family carries
// at least the supplied label pairs (extra labels on the series are ignored).
func hasMetricWithLabelSubset(metricFamilies []*dto.MetricFamily, name string, labels map[string]string) bool {
	for _, metricFamily := range metricFamilies {
		if metricFamily.GetName() != name {
			continue
		}

		for _, metric := range metricFamily.GetMetric() {
			if metricHasLabelSubset(metric, labels) {
				return true
			}
		}
	}

	return false
}

func metricHasLabelSubset(metric *dto.Metric, labels map[string]string) bool {
	values := map[string]string{}
	for _, label := range metric.GetLabel() {
		values[label.GetName()] = label.GetValue()
	}
	for name, value := range labels {
		if values[name] != value {
			return false
		}
	}
	return true
}

func metricHasLabels(metric *dto.Metric, labels map[string]string) bool {
	if len(metric.GetLabel()) != len(labels) {
		return false
	}

	for _, label := range metric.GetLabel() {
		if labels[label.GetName()] != label.GetValue() {
			return false
		}
	}

	return true
}

// TestErrorsReporting verifies that the error metric increments correctly and
// that observations are rejected once the pod no longer matches.
func TestErrorsReporting(t *testing.T) {
	testCases := []struct {
		namespace string
		pod       string
		container string
		image     string
		uid       types.UID
		expected  int
	}{
		{"namespace", "pod", "container", "url", "uid-1", 1},
		{"namespace", "pod", "container", "url", "uid-1", 2},
		{"namespace2", "pod2", "container2", "url2", "uid-2", 1},
	}

	// A single metrics instance accumulates the counter across cases, matching
	// the original test's expectation that repeated reports increment it.
	client := fake.NewClientBuilder().Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)
	m.containerImageErrors.Reset()

	for i, tc := range testCases {
		t.Run(fmt.Sprintf("Case %d", i+1), func(t *testing.T) {
			// Clear any pod left by a previous case (case 2 reuses the same
			// namespace/name as case 1).
			_ = client.DeleteAllOf(context.Background(), &corev1.Pod{})

			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: tc.pod, Namespace: tc.namespace, UID: tc.uid},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: tc.container, Image: tc.image}}},
			}
			require.NoError(t, client.Create(context.Background(), pod))

			obs := testObservation(tc.namespace, tc.pod, tc.container, "container", tc.image, tc.uid)

			// Report an error
			m.ReportError(obs)

			// Retrieve metric
			metric, err := m.containerImageErrors.GetMetricWith(prometheus.Labels{
				"namespace": tc.namespace,
				"pod":       tc.pod,
				"container": tc.container,
				"image":     tc.image,
			})
			require.NoError(t, err, "Failed to get metric with labels")

			// Validate metric count
			fetchErrorCount := testutil.ToFloat64(metric)
			assert.Equal(t, float64(tc.expected), fetchErrorCount, "Expected error count to increment correctly")
		})
	}
}

func Test_Metrics_SkipOnDeletedPod(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	// Step 1: Create fake client with Pod
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mypod",
			Namespace: "default",
			UID:       types.UID("test-uid"),
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "mycontainer", Image: "nginx:latest"}},
		},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()

	// Step 2: Create Metrics with fake registry
	reg := prometheus.NewRegistry()
	log := logrus.NewEntry(logrus.New())
	metrics := New(log, reg, client)

	obs := testObservation("default", "mypod", "mycontainer", "container", "nginx:latest", "test-uid")

	// verify Pod exists!
	require.True(t,
		metrics.PodExists(context.Background(), "default", "mypod"),
		"Pod should exist at this point!",
	)

	// Register some metrics....
	metrics.RegisterImageDuration(obs, time.Now())

	// Step 3: Simulate a Delete occuring, Whilst still Reconciling...
	_ = client.Delete(context.Background(), pod)
	metrics.RemovePod("default", "mypod")

	// Step 4: Validate that all metrics have been removed...
	metricFamilies, err := reg.Gather()
	assert.NoError(t, err)
	for _, mf := range metricFamilies {
		assert.NotContains(t, *mf.Name, "is_latest_version", "Should not have been found: %+v", mf)
		assert.NotContains(t, *mf.Name, "image_lookup_duration", "Should not have been found: %+v", mf)
		assert.NotContains(t, *mf.Name, "image_failures_total", "Should not have been found: %+v", mf)
	}

	// Register Error _after_ sync has completed!
	metrics.ReportError(obs)

	// Step 5: Attempt to register metrics (should not register anything)
	require.False(t,
		metrics.PodExists(context.Background(), "default", "mypod"),
		"Pod should NOT exist at this point!",
	)

	metrics.RegisterImageDuration(obs, time.Now())
	metrics.ReportError(obs)

	// Step 6: Gather metrics and assert none were registered
	metricFamilies, err = reg.Gather()
	assert.NoError(t, err)
	for _, mf := range metricFamilies {
		assert.NotContains(t, *mf.Name, "is_latest_version", "Should not have been found: %+v", mf)
		assert.NotContains(t, *mf.Name, "image_lookup_duration", "Should not have been found: %+v", mf)
		assert.NotContains(t, *mf.Name, "image_failures_total", "Should not have been found: %+v", mf)
	}
}

func TestPodAnnotationsChangeAfterRegistration(t *testing.T) {
	// Step 2: Create Metrics with fake registry
	reg := prometheus.NewRegistry()
	log := logrus.NewEntry(logrus.New())
	client := fake.NewClientBuilder().WithObjects(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "mypod", Namespace: "default", UID: "uid-1"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "my-init-container", Image: "alpine:latest"},
			},
			Containers: []corev1.Container{
				{Name: "mycontainer", Image: "nginx:1.0"},
				{Name: "sidecar", Image: "alpine:1.0"},
			},
		},
	}).Build()
	metrics := New(log, reg, client)

	// Register Metrics...
	metrics.AddImage(testObservation("default", "mypod", "my-init-container", "init", "alpine:latest", "uid-1"), false, "1.0", "1.1")
	metrics.AddImage(testObservation("default", "mypod", "mycontainer", "container", "nginx:1.0", "uid-1"), true, "1.0", "1.0")
	metrics.AddImage(testObservation("default", "mypod", "sidecar", "container", "alpine:1.0", "uid-1"), false, "1.0", "1.1")

	_, err := reg.Gather()
	require.NoError(t, err, "Failed to gather metrics")

	assert.Equal(t, 3,
		testutil.CollectAndCount(metrics.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"),
	)

	// Pod Annotations are changed, only the `mycontainer` should be checked...

	// Remove Init and sidecar
	metrics.RemoveImage(testObservation("default", "mypod", "my-init-container", "init", "alpine:latest", "uid-1"))
	metrics.RemoveImage(testObservation("default", "mypod", "sidecar", "container", "alpine:1.0", "uid-1"))

	assert.Equal(t, 1,
		testutil.CollectAndCount(metrics.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"),
	)
}

// TestStaleObservationFromRecreatedPod ensures an observation produced by an old
// pod instance is never published to a same-named recreated pod, and that any
// series it owned are invalidated while the new pod's series remain.
func TestStaleObservationFromRecreatedPod(t *testing.T) {
	const (
		ns      = "default"
		podName = "api"
		image   = "registry.example/api:v1"
	)

	client := fake.NewClientBuilder().Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	// Old pod instance publishes its result.
	oldPod := testPod(ns, podName, image, "old-uid")
	require.NoError(t, client.Create(context.Background(), oldPod))
	oldObs := testObservation(ns, podName, "container", "container", image, "old-uid")
	m.AddImage(oldObs, true, "1.0.0", "1.0.0")
	require.Equal(t, 1, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))

	// The pod is recreated with a new image and a new UID. The old registry
	// query has not returned yet.
	require.NoError(t, client.Delete(context.Background(), oldPod))
	newPod := testPod(ns, podName, "registry.example/api:v2", "new-uid")
	require.NoError(t, client.Create(context.Background(), newPod))
	newObs := testObservation(ns, podName, "container", "container", "registry.example/api:v2", "new-uid")
	m.AddImage(newObs, true, "2.0.0", "2.0.0")

	// The old query finally returns. It must not be published to the new object.
	m.AddImage(oldObs, false, "1.0.0", "2.0.0")
	m.ImageTimestamp(oldObs, time.Now())
	m.ImageAvailable(oldObs, true)
	m.RegisterImageDuration(oldObs, time.Now())
	m.ReportError(oldObs)

	mfs, err := reg.Gather()
	require.NoError(t, err)

	// Only the new pod's series remain.
	assert.False(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": podName, "image": image, "current_version": "1.0.0",
	}), "stale observation from the old pod UID must not be published")
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": podName, "image": "registry.example/api:v2", "current_version": "2.0.0",
	}), "the new pod instance's series must survive")
	assert.Nil(t, findMetricFamily(mfs, MetricNamespace+"_image_failures_total"),
		"the rejected observation must not create an error series")
	assert.Nil(t, findMetricFamily(mfs, MetricNamespace+"_image_lookup_duration"),
		"the rejected observation must not create a duration series")
}

// TestObservationRejectedOnImageChange verifies that once the image
// configuration changes, a late result for the previous image is invalidated
// rather than overwriting the current series.
func TestObservationRejectedOnImageChange(t *testing.T) {
	const (
		ns       = "default"
		podName  = "api"
		uid      = types.UID("uid-1")
		oldImage = "registry.example/api:v1"
		newImage = "registry.example/api:v2"
	)

	pod := testPod(ns, podName, oldImage, uid)
	client := fake.NewClientBuilder().WithObjects(pod).Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	oldObs := testObservation(ns, podName, "container", "container", oldImage, uid)
	m.AddImage(oldObs, true, "1.0.0", "1.0.0")

	// Image configuration flips while a lookup is in flight.
	pod.Spec.Containers[0].Image = newImage
	require.NoError(t, client.Update(context.Background(), pod))
	newObs := testObservation(ns, podName, "container", "container", newImage, uid)
	m.AddImage(newObs, true, "2.0.0", "2.0.0")

	// Late result carrying the old image configuration must be discarded.
	m.AddImage(oldObs, false, "1.0.0", "2.0.0")

	mfs, err := reg.Gather()
	require.NoError(t, err)
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": podName, "image": newImage, "current_version": "2.0.0",
	}))
	assert.False(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": podName, "image": oldImage,
	}))
}

// TestPruneStaleContainersKeepsSiblingContainers ensures that removing one
// container only invalidates that container's series and leaves the other
// still-valid containers' metrics untouched.
func TestPruneStaleContainersKeepsSiblingContainers(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "default", UID: "uid-1"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "init", Image: "init:1"},
			},
			Containers: []corev1.Container{
				{Name: "app", Image: "app:1"},
				{Name: "sidecar", Image: "sidecar:1"},
			},
		},
	}
	client := fake.NewClientBuilder().WithObjects(pod).Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	m.AddImage(testObservation("default", "api", "init", "init", "init:1", "uid-1"), true, "1", "1")
	m.AddImage(testObservation("default", "api", "app", "container", "app:1", "uid-1"), true, "1", "1")
	m.AddImage(testObservation("default", "api", "sidecar", "container", "sidecar:1", "uid-1"), true, "1", "1")
	require.Equal(t, 3, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))

	// The sidecar is removed from the pod spec.
	pod.Spec.Containers = pod.Spec.Containers[:1]
	require.NoError(t, client.Update(context.Background(), pod))
	m.PruneStaleContainers(pod)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	assert.False(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "sidecar",
	}), "removed container's series must be pruned")
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "app",
	}), "sibling container series must remain")
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "init", "container_type": "init",
	}), "init container series must remain")
	assert.Equal(t, 2, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))
}

// TestPruneStaleContainersOnRecreation ensures pruning at reconcile start
// invalidates series owned by a previous same-named pod instance.
func TestPruneStaleContainersOnRecreation(t *testing.T) {
	client := fake.NewClientBuilder().Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	oldPod := testPod("default", "api", "app:1", "old-uid")
	require.NoError(t, client.Create(context.Background(), oldPod))
	m.AddImage(testObservation("default", "api", "container", "container", "app:1", "old-uid"), true, "1", "1")

	// Recreated pod, same name, new UID and image.
	require.NoError(t, client.Delete(context.Background(), oldPod))
	newPod := testPod("default", "api", "app:2", "new-uid")
	require.NoError(t, client.Create(context.Background(), newPod))

	// Reconcile-start pruning must drop the old instance's series before any
	// new observation is even processed.
	m.PruneStaleContainers(newPod)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	assert.False(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "image": "app:1",
	}))
	assert.Equal(t, 0, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))
}

// TestPruneStaleContainersOnImageChange ensures series whose image no longer
// matches the current spec are invalidated during pruning.
func TestPruneStaleContainersOnImageChange(t *testing.T) {
	pod := testPod("default", "api", "app:1", "uid-1")
	client := fake.NewClientBuilder().WithObjects(pod).Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	m.AddImage(testObservation("default", "api", "container", "container", "app:1", "uid-1"), true, "1", "1")

	pod.Spec.Containers[0].Image = "app:2"
	require.NoError(t, client.Update(context.Background(), pod))
	m.PruneStaleContainers(pod)

	assert.Equal(t, 0, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))

	// A confirmed current result for the new image can still be published.
	m.AddImage(testObservation("default", "api", "container", "container", "app:2", "uid-1"), true, "2", "2")
	assert.Equal(t, 1, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))
}

// TestImageFlapInvalidatesOnlyFlappingContainer combines the image-flap and
// sibling-retention requirements: when one container's image configuration
// changes, its unmatchable old result is invalidated while the other
// still-valid container keeps being updated, and the flapping container can
// republish a confirmed current result.
func TestImageFlapInvalidatesOnlyFlappingContainer(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "default", UID: "uid-1"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "app", Image: "app:1"},
			{Name: "sidecar", Image: "sidecar:1"},
		}},
	}
	client := fake.NewClientBuilder().WithObjects(pod).Build()
	reg := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), reg, client)

	appObs := func(image string) Observation {
		return testObservation("default", "api", "app", "container", image, "uid-1")
	}
	sidecarObs := testObservation("default", "api", "sidecar", "container", "sidecar:1", "uid-1")

	m.AddImage(appObs("app:1"), true, "1", "1")
	m.AddImage(sidecarObs, true, "9", "9")
	require.Equal(t, 2, testutil.CollectAndCount(m.containerImageVersion.MetricVec, MetricNamespace+"_is_latest_version"))

	// The app image flaps; a late result for the old image is rejected and must
	// not clobber anything.
	pod.Spec.Containers[0].Image = "app:2"
	require.NoError(t, client.Update(context.Background(), pod))
	m.AddImage(appObs("app:1"), false, "1", "2")

	// A reconcile prune invalidates only the flapping container's old series.
	m.PruneStaleContainers(pod)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	assert.False(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "app", "image": "app:1",
	}), "flapping container's old image series must be invalidated")
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "sidecar",
	}), "the unaffected sibling container must keep its series")

	// The sibling keeps updating normally and the flapping container republishes
	// a confirmed result for its current image.
	m.AddImage(sidecarObs, false, "9", "10")
	m.AddImage(appObs("app:2"), true, "2", "2")

	mfs, err = reg.Gather()
	require.NoError(t, err)
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "sidecar", "latest_version": "10",
	}))
	assert.True(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "app", "image": "app:2", "current_version": "2",
	}))
	assert.False(t, hasMetricWithLabelSubset(mfs, MetricNamespace+"_is_latest_version", map[string]string{
		"pod": "api", "container": "app", "image": "app:1",
	}))
}

func findMetricFamily(families []*dto.MetricFamily, name string) *dto.MetricFamily {
	for _, mf := range families {
		if mf.GetName() == name {
			return mf
		}
	}
	return nil
}
