package runs

import (
	"context"
	"strings"
	"testing"

	volsyncv1alpha1 "github.com/backube/volsync/api/v1alpha1"
	backupv1alpha1 "github.com/walzen-group/backup-controller/internal/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := backupv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := volsyncv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

// TestCheckMoverPodSecurity checks that restricted namespaces with privileged
// movers or without runAsNonRoot fail fast, while baseline namespaces and
// properly configured restricted namespaces pass.
func TestCheckMoverPodSecurity(t *testing.T) {
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data"},
	}

	cases := []struct {
		name       string
		ns         *corev1.Namespace
		vr         *backupv1alpha1.VolumeRestore
		wantSubstr string
	}{
		{
			name: "baseline namespace passes",
			ns: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "app",
					Labels:      map[string]string{podSecurityEnforceLabel: "baseline"},
					Annotations: map[string]string{volsyncPrivilegedMoversAnnot: "true"},
				},
			},
		},
		{
			name: "restricted namespace with privileged-movers true fails",
			ns: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "app",
					Labels:      map[string]string{podSecurityEnforceLabel: "restricted"},
					Annotations: map[string]string{volsyncPrivilegedMoversAnnot: "true"},
				},
			},
			wantSubstr: "volsync.backube/privileged-movers is true",
		},
		{
			name: "restricted namespace without moverSecurityContext fails",
			ns: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "app",
					Labels:      map[string]string{podSecurityEnforceLabel: "restricted"},
					Annotations: map[string]string{volsyncPrivilegedMoversAnnot: "false"},
				},
			},
			vr: &backupv1alpha1.VolumeRestore{
				ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data"},
				Spec:       backupv1alpha1.VolumeRestoreSpec{Repository: "repo"},
			},
			wantSubstr: "moverSecurityContext.runAsNonRoot=true",
		},
		{
			name: "restricted namespace with non-root moverSecurityContext passes",
			ns: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "app",
					Labels:      map[string]string{podSecurityEnforceLabel: "restricted"},
					Annotations: map[string]string{volsyncPrivilegedMoversAnnot: "false"},
				},
			},
			vr: &backupv1alpha1.VolumeRestore{
				ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data"},
				Spec: backupv1alpha1.VolumeRestoreSpec{
					Repository:           "repo",
					MoverSecurityContext: &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true)},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(tc.ns, claim)
			if tc.vr != nil {
				b = b.WithObjects(tc.vr)
			}
			msg, err := checkMoverPodSecurity(context.Background(), b.Build(), claim)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantSubstr == "" && msg != "" {
				t.Fatalf("got message %q; want empty", msg)
			}
			if tc.wantSubstr != "" && !strings.Contains(msg, tc.wantSubstr) {
				t.Fatalf("got message %q; want substring %q", msg, tc.wantSubstr)
			}
		})
	}
}

// TestEnsureSourceRequestsMemoryOnly checks that backup movers request 128Mi
// of memory and no CPU, so CPU-saturated workers still schedule backups.
func TestEnsureSourceRequestsMemoryOnly(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "app"}}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-data"},
		Spec: corev1.PersistentVolumeSpec{
			NodeAffinity: &corev1.VolumeNodeAffinity{
				Required: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{{
						MatchExpressions: []corev1.NodeSelectorRequirement{{
							Key:      "openebs.io/nodeid",
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"worker-1"},
						}},
					}},
				},
			},
		},
	}
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "app",
			Name:        "data",
			UID:         "claim-uid",
			Annotations: map[string]string{"backup.wlz.li/retain-within": "35d"},
		},
		Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: "pv-data"},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	vr := &backupv1alpha1.VolumeRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data"},
		Spec: backupv1alpha1.VolumeRestoreSpec{
			Repository:            "data-restic",
			CacheStorageClassName: ptr.To("zfs-ephemeral"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(ns, pv, claim, vr).Build()

	src, err := ensureSource(context.Background(), c, c, claim, "backuprun-test")
	if err != nil {
		t.Fatalf("ensureSource: %v", err)
	}
	reqs := src.Spec.Restic.MoverResources.Requests
	if _, hasCPU := reqs[corev1.ResourceCPU]; hasCPU {
		t.Errorf("mover requests CPU %v; want none", reqs[corev1.ResourceCPU])
	}
	wantMem := resource.MustParse("128Mi")
	if got := reqs[corev1.ResourceMemory]; !got.Equal(wantMem) {
		t.Errorf("mover memory request = %v; want %v", got, wantMem)
	}
}

// TestCleanupStuckSource checks that a managed busy ReplicationSource is
// deleted when no mover pod is Running, and left alone when a mover pod is
// Running, when the source is unmanaged, or when the sync already completed.
func TestCleanupStuckSource(t *testing.T) {
	managed := map[string]string{backupv1alpha1.LabelManagedBy: backupv1alpha1.ManagedByValue}
	busySrc := func(labels map[string]string, lastSync string) *volsyncv1alpha1.ReplicationSource {
		return &volsyncv1alpha1.ReplicationSource{
			ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data", Labels: labels},
			Spec: volsyncv1alpha1.ReplicationSourceSpec{
				Trigger: &volsyncv1alpha1.ReplicationSourceTriggerSpec{Manual: "backuprun-old"},
			},
			Status: &volsyncv1alpha1.ReplicationSourceStatus{LastManualSync: lastSync},
		}
	}

	t.Run("deletes managed busy source with no running mover pod", func(t *testing.T) {
		src := busySrc(managed, "")
		pendingPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "volsync-src-data-1", Labels: map[string]string{"job-name": "volsync-src-data"}},
			Status:     corev1.PodStatus{Phase: corev1.PodPending},
		}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(src, pendingPod).Build()
		deleted, err := cleanupStuckSource(context.Background(), c, c, src)
		if err != nil || !deleted {
			t.Fatalf("cleanupStuckSource = (%v, %v); want (true, nil)", deleted, err)
		}
		got := &volsyncv1alpha1.ReplicationSource{}
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: "app", Name: "data"}, got); !apierrors.IsNotFound(err) {
			t.Fatalf("expected ReplicationSource to be deleted, got err=%v", err)
		}
	})

	t.Run("keeps source while a mover pod is Running", func(t *testing.T) {
		src := busySrc(managed, "")
		runningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "volsync-src-data-1", Labels: map[string]string{"job-name": "volsync-src-data"}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(src, runningPod).Build()
		deleted, err := cleanupStuckSource(context.Background(), c, c, src)
		if err != nil || deleted {
			t.Fatalf("cleanupStuckSource = (%v, %v); want (false, nil)", deleted, err)
		}
	})

	t.Run("keeps unmanaged source", func(t *testing.T) {
		src := busySrc(nil, "")
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(src).Build()
		deleted, err := cleanupStuckSource(context.Background(), c, c, src)
		if err != nil || deleted {
			t.Fatalf("cleanupStuckSource = (%v, %v); want (false, nil)", deleted, err)
		}
	})

	t.Run("keeps completed source", func(t *testing.T) {
		src := busySrc(managed, "backuprun-old")
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(src).Build()
		deleted, err := cleanupStuckSource(context.Background(), c, c, src)
		if err != nil || deleted {
			t.Fatalf("cleanupStuckSource = (%v, %v); want (false, nil)", deleted, err)
		}
	})
}
