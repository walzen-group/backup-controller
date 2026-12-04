//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	backupv1alpha1 "github.com/walzen-group/backup-controller/internal/api/v1alpha1"
)

// restrictedManifests returns a Deployment, PVC, and VolumeRestore modeled on
// an app running in a PodSecurity restricted namespace with non-root UID/GID
// 1000 and matching moverSecurityContext.
func restrictedManifests() string {
	return fmt.Sprintf(`apiVersion: backup.wlz.li/v1alpha1
kind: VolumeRestore
metadata:
  name: data
spec:
  repository: restic
  cacheStorageClassName: %[1]s
  cacheCapacity: 100Mi
  moverSecurityContext:
    runAsUser: 1000
    runAsGroup: 1000
    runAsNonRoot: true
    fsGroup: 1000
    seccompProfile:
      type: RuntimeDefault
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
  annotations:
    backup.wlz.li/enabled: "true"
    backup.wlz.li/retain-last: "10"
spec:
  storageClassName: %[1]s
  accessModes: [ReadWriteOnce]
  resources:
    requests: {storage: 100Mi}
  dataSourceRef:
    apiGroup: backup.wlz.li
    kind: VolumeRestore
    name: data
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: app
  annotations:
    %[2]s: "true"
spec:
  replicas: 1
  selector:
    matchLabels: {app: app}
  template:
    metadata:
      labels: {app: app}
    spec:
      terminationGracePeriodSeconds: 1
      securityContext:
        runAsUser: 1000
        runAsGroup: 1000
        runAsNonRoot: true
        fsGroup: 1000
        fsGroupChangePolicy: OnRootMismatch
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: app
          image: %[3]s
          command: [sleep, "86400"]
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: [ALL]
          volumeMounts: [{name: data, mountPath: /data}]
      volumes:
        - name: data
          persistentVolumeClaim: {claimName: data}
`, storageClass, pauseAnnotation, appImage)
}

// TestARestrictedNamespaceBacksUpAndRestores verifies the PodSecurity
// restricted procedure end to end:
//   - a restricted namespace carrying volsync.backube/privileged-movers=true
//     fails fast without pausing the app or timing out;
//   - once volsync.backube/privileged-movers is set to false and the
//     VolumeRestore sets moverSecurityContext matching the app's UID/GID, both
//     BackupRun and in-place RestoreRun succeed under enforce=restricted.
func TestARestrictedNamespaceBacksUpAndRestores(t *testing.T) {
	t.Parallel()
	a := newApp(t, "restricted")
	kubectl(t, "", "label", "namespace", a.ns,
		"pod-security.kubernetes.io/enforce=restricted",
		"pod-security.kubernetes.io/warn=restricted",
		"pod-security.kubernetes.io/audit=restricted",
		"--overwrite")
	kubectl(t, "", "annotate", "namespace", a.ns,
		"volsync.backube/privileged-movers=true",
		"--overwrite")

	a.publish(restrictedManifests())
	a.write("before")

	// With privileged-movers=true on a restricted namespace, the BackupRun
	// must fail fast rather than pausing the app or waiting for its timeout.
	rejected := a.backupWithin("rejected", "all: true\ntimeout: 5m", 2*time.Minute)
	if rejected.Status.Phase != backupv1alpha1.RunPhaseFailed {
		t.Fatalf("BackupRun rejected ended %s, want Failed\n%s", rejected.Status.Phase, a.describe())
	}
	if reason := readyReason(rejected.Status.Conditions); reason == backupv1alpha1.ReasonTimedOut {
		t.Fatalf("BackupRun rejected timed out instead of failing fast\n%s", a.describe())
	}
	if !strings.Contains(ready(rejected.Status.Conditions), "privileged-movers") {
		t.Fatalf("BackupRun rejected ready = %q; want mention of privileged-movers", ready(rejected.Status.Conditions))
	}
	if rejected.Status.PausedAt != nil {
		t.Fatalf("BackupRun rejected paused the app (pausedAt=%v), want no pause", rejected.Status.PausedAt)
	}

	// Switching privileged-movers to false lets VolSync use the VolumeRestore's
	// non-root moverSecurityContext so both backup and restore pass restricted.
	kubectl(t, "", "annotate", "namespace", a.ns,
		"volsync.backube/privileged-movers=false",
		"--overwrite")

	good := a.backup("good", "all: true")
	mustSucceed(t, "BackupRun", "good", good.Status.Phase, good.Status.Conditions, a.describe)

	a.write("after")
	restored := a.restore("in-place", "claim: data\npauseDuringRestore:\n  - kind: Deployment\n    name: app\n")
	mustSucceed(t, "RestoreRun", "in-place", restored.Status.Phase, restored.Status.Conditions, a.describe)
	a.waitNote("the app to read the restored file", "before")
}
