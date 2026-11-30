package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/jetstack/version-checker/pkg/api"
	"github.com/jetstack/version-checker/pkg/client"
	"github.com/jetstack/version-checker/pkg/controller/checker"
	fakesearch "github.com/jetstack/version-checker/pkg/controller/internal/fake/search"
	"github.com/jetstack/version-checker/pkg/controller/options"
	"github.com/jetstack/version-checker/pkg/controller/search"
	"github.com/jetstack/version-checker/pkg/metrics"
	"github.com/jetstack/version-checker/pkg/version"
	versionerrors "github.com/jetstack/version-checker/pkg/version/errors"
)

// Test for the sync method.
func TestController_Sync(t *testing.T) {
	t.Parallel()

	log := logrus.NewEntry(logrus.New())
	metrics := metrics.New(
		logrus.NewEntry(logrus.StandardLogger()),
		prometheus.NewRegistry(),
		fake.NewFakeClient(),
	)
	imageClient := &client.Client{}
	searcher := search.New(log, 5*time.Minute, version.New(log, imageClient, 5*time.Minute))
	checker := checker.New(searcher)

	controller := &PodReconciler{
		Log:            log,
		VersionChecker: checker,
		Metrics:        metrics,
		defaultTestAll: true,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "init-container"},
			},
			Containers: []corev1.Container{
				{Name: "main-container"},
			},
		},
	}

	err := controller.sync(context.Background(), pod)
	assert.NoError(t, err)
}

// Test for the syncContainer method.
func TestController_SyncContainer(t *testing.T) {
	t.Parallel()
	log := logrus.NewEntry(logrus.New())
	metrics := metrics.New(log, prometheus.NewRegistry(), fake.NewFakeClient())
	imageClient := &client.Client{}
	searcher := search.New(log, 5*time.Minute, version.New(log, imageClient, 5*time.Minute))
	checker := checker.New(searcher)

	controller := &PodReconciler{
		Log:            log,
		VersionChecker: checker,
		Metrics:        metrics,
		defaultTestAll: true,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
	}
	container := &corev1.Container{Name: "main-container"}

	builder := options.New(map[string]string{
		"version-checker.jetstack.io/enabled": "true",
	})

	err := controller.syncContainer(context.Background(), log, builder, pod, container, "container")
	assert.NoError(t, err)
}

// Test for the checkContainer method.
func TestController_CheckContainer(t *testing.T) {
	t.Parallel()
	log := logrus.NewEntry(logrus.New())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
			UID:       "uid-1",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "main-container", Image: "nginx:1.0"},
			},
		},
	}
	kubeClient := fake.NewClientBuilder().WithObjects(pod).Build()
	m := metrics.New(log, prometheus.NewRegistry(), kubeClient)
	imageClient := &client.Client{}
	searcher := search.New(log, 5*time.Minute, version.New(log, imageClient, 5*time.Minute))
	checker := checker.New(searcher)

	controller := &PodReconciler{
		Log:            log,
		VersionChecker: checker,
		Metrics:        m,
		defaultTestAll: true,
	}

	container := &pod.Spec.Containers[0]
	obs := metrics.Observation{
		Namespace:     pod.Namespace,
		Pod:           pod.Name,
		PodUID:        pod.UID,
		Container:     container.Name,
		ContainerType: "container",
		Image:         container.Image,
	}
	opts := &api.Options{}

	err := controller.checkContainer(context.Background(), log, obs, pod, container, opts)
	assert.NoError(t, err)
}

// Example of testing syncContainer when version is not found.
func TestController_SyncContainer_NoVersionFound(t *testing.T) {
	t.Parallel()

	log := logrus.NewEntry(logrus.New())
	metrics := metrics.New(log, prometheus.NewRegistry(), fake.NewFakeClient())
	imageClient := &client.Client{}
	searcher := search.New(log, 5*time.Minute, version.New(log, imageClient, 5*time.Minute))
	checker := checker.New(searcher)

	controller := &PodReconciler{
		Log:            log,
		VersionChecker: checker,
		Metrics:        metrics,

		defaultTestAll: true,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
	}
	container := &corev1.Container{Name: "main-container"}
	builder := options.New(map[string]string{
		"version-checker.jetstack.io/enabled": "true",
	})

	err := controller.syncContainer(context.Background(), log, builder, pod, container, "container")
	assert.NoError(t, err) // We expect no error because IsNoVersionFound is handled gracefully
}

func TestController_SyncContainer_NoVersionFoundReportsFailureMetric(t *testing.T) {
	t.Parallel()

	log := logrus.NewEntry(logrus.New())
	reg := prometheus.NewRegistry()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
			UID:       "uid-1",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "main-container", Image: "docker.io/example/missing:v1.2.3"},
			},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "main-container", ImageID: "docker.io/example/missing@sha256:deadbeef"},
			},
		},
	}
	kubeClient := fake.NewClientBuilder().WithObjects(pod).Build()
	metrics := metrics.New(log, reg, kubeClient)
	checker := checker.New(
		fakesearch.New().With(nil, versionerrors.NewVersionErrorNotFound("%s", fmt.Sprintf("no tags found for given image URL: %q", "docker.io/example/missing"))),
	)

	controller := &PodReconciler{
		Log:            log,
		VersionChecker: checker,
		Metrics:        metrics,
		defaultTestAll: true,
	}

	builder := options.New(map[string]string{
		"version-checker.jetstack.io/enabled": "true",
	})

	err := controller.syncContainer(
		context.Background(),
		log,
		builder,
		pod,
		&pod.Spec.Containers[0],
		"container",
	)
	require.NoError(t, err)

	metricFamilies, err := reg.Gather()
	require.NoError(t, err)

	metric := findMetricWithLabels(t, metricFamilies, "version_checker_image_failures_total", map[string]string{
		"namespace": "default",
		"pod":       "test-pod",
		"container": "main-container",
		"image":     "docker.io/example/missing:v1.2.3",
	})
	require.NotNil(t, metric.Counter)
	assert.Equal(t, float64(1), metric.Counter.GetValue())
}

// TestController_StaleObservationRecreatedPod drives syncContainer through the
// full reconcile path: an observation started against an old pod instance must
// not be published once a same-named pod is recreated with a new UID, while the
// new instance's own observations publish normally.
func TestController_StaleObservationRecreatedPod(t *testing.T) {
	t.Parallel()

	log := logrus.NewEntry(logrus.New())
	reg := prometheus.NewRegistry()
	kubeClient := fake.NewClientBuilder().Build()
	m := metrics.New(log, reg, kubeClient)

	oldImage := &api.ImageTag{Tag: "v1", SHA: "sha-old"}
	newImage := &api.ImageTag{Tag: "v2", SHA: "sha-new"}
	searcher := fakesearch.New().With(oldImage, nil)
	checker := checker.New(searcher)

	controller := &PodReconciler{
		Log:            log,
		VersionChecker: checker,
		Metrics:        m,
		defaultTestAll: true,
	}

	oldPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "default", UID: "old-uid"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "app", Image: "registry/app:v1"},
		}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
			{Name: "app", ImageID: "registry/app@sha256:sha-old"},
		}},
	}
	require.NoError(t, kubeClient.Create(context.Background(), oldPod))

	builder := options.New(map[string]string{
		"version-checker.jetstack.io/enabled": "true",
	})
	oldContainer := &oldPod.Spec.Containers[0]
	require.NoError(t, controller.syncContainer(context.Background(), log, builder, oldPod, oldContainer, "container"))

	// Pod recreated with a new UID and image before the previous query returns.
	require.NoError(t, kubeClient.Delete(context.Background(), oldPod))
	newPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "default", UID: "new-uid"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "app", Image: "registry/app:v2"},
		}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
			{Name: "app", ImageID: "registry/app@sha256:sha-new"},
		}},
	}
	require.NoError(t, kubeClient.Create(context.Background(), newPod))
	m.PruneStaleContainers(newPod)

	// The new pod's reconcile produces current metrics.
	searcher.With(newImage, nil)
	newContainer := &newPod.Spec.Containers[0]
	require.NoError(t, controller.syncContainer(context.Background(), log, builder, newPod, newContainer, "container"))

	// Now the old pod's slow query completes and syncContainer runs again with
	// the stale object. Nothing from it may land on the new pod's metrics.
	require.NoError(t, controller.syncContainer(context.Background(), log, builder, oldPod, oldContainer, "container"))

	mfs, err := reg.Gather()
	require.NoError(t, err)

	metric := findMetricWithLabels(t, mfs, "version_checker_is_latest_version", map[string]string{
		"namespace": "default",
		"pod":       "api",
		"container": "app",
	})
	labels := labelValues(metric)
	assert.NotContains(t, labels, "v1@sha256:sha-old",
		"stale version from the old pod instance must not be published")
	assert.NotContains(t, labels, "sha-old",
		"stale SHA from the old pod instance must not be published")
	assert.Contains(t, labels, "v2@sha256:sha-new",
		"the current pod instance's version/SHA must be present")
	assert.Contains(t, labels, "registry/app",
		"the current pod instance's image URL must be present")
}

// labelValues returns the label values of a metric for easy assertions.
func labelValues(metric *dto.Metric) []string {
	values := make([]string, 0, len(metric.GetLabel()))
	for _, label := range metric.GetLabel() {
		values = append(values, label.GetValue())
	}
	return values
}

func findMetricWithLabels(t *testing.T, metricFamilies []*dto.MetricFamily, name string, expectedLabels map[string]string) *dto.Metric {
	t.Helper()

	for _, mf := range metricFamilies {
		if mf.GetName() != name {
			continue
		}

		for _, metric := range mf.GetMetric() {
			labels := make(map[string]string, len(metric.GetLabel()))
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if matchesExpectedLabels(labels, expectedLabels) {
				return metric
			}
		}
	}

	require.FailNow(t, fmt.Sprintf("metric %q with labels %+v not found", name, expectedLabels))
	return nil
}

func matchesExpectedLabels(labels, expectedLabels map[string]string) bool {
	for key, value := range expectedLabels {
		if labels[key] != value {
			return false
		}
	}

	return true
}
