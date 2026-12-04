package runs

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"

	volsyncv1alpha1 "github.com/backube/volsync/api/v1alpha1"
	backupv1alpha1 "github.com/walzen-group/backup-controller/internal/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// errSourceBusy is the error ensureSource returns when the claim's
// ReplicationSource carries another run's manual tag and VolSync hasn't
// finished that backup yet. The run waits and tries again later. If it wrote
// its own tag at that point, the tag would replace the first run's, and the
// first run would wait for a backup that is never taken.
var errSourceBusy = errors.New("the ReplicationSource is still completing another run's backup")

// moverMemory is the memory request on each backup mover. Requesting memory
// without CPU keeps the mover in the Burstable QoS class while letting it
// schedule on a worker whose CPU is fully requested.
var moverMemory = resource.MustParse("128Mi")

const (
	podSecurityEnforceLabel      = "pod-security.kubernetes.io/enforce"
	volsyncPrivilegedMoversAnnot = "volsync.backube/privileged-movers"
)

// checkMoverPodSecurity reports why VolSync's backup mover pod would be
// rejected by PodSecurity Admission in claim.Namespace, or an empty string
// when the namespace allows it.
//
// Parameters:
//   - ctx bounds the Kubernetes API reads.
//   - reader reads the Namespace and the claim's VolumeRestore.
//   - claim is the PersistentVolumeClaim to be backed up.
//
// When the namespace enforces PodSecurity restricted, VolSync's default
// privileged mover (UID 0 with CHOWN, DAC_OVERRIDE, FOWNER) is rejected by
// admission and retries until the BackupRun times out. Checking here lets the
// run fail immediately before pausing workloads or creating a stuck Job.
func checkMoverPodSecurity(ctx context.Context, reader client.Reader, claim *corev1.PersistentVolumeClaim) (string, error) {
	ns := &corev1.Namespace{}
	if err := reader.Get(ctx, types.NamespacedName{Name: claim.Namespace}, ns); err != nil {
		return "", fmt.Errorf("get namespace %s: %w", claim.Namespace, err)
	}
	if ns.Labels[podSecurityEnforceLabel] != "restricted" {
		return "", nil
	}
	if ns.Annotations[volsyncPrivilegedMoversAnnot] == "true" {
		return "namespace enforces PodSecurity restricted while volsync.backube/privileged-movers is true; set pod-security.kubernetes.io/enforce=baseline or set volsync.backube/privileged-movers=false with moverSecurityContext", nil
	}
	vr, err := volumeRestoreFor(ctx, reader, claim)
	if err != nil {
		var missing *missingVolumeRestoreError
		if errors.As(err, &missing) {
			return "", nil
		}
		return "", err
	}
	if vr.Spec.MoverSecurityContext == nil || !ptr.Deref(vr.Spec.MoverSecurityContext.RunAsNonRoot, false) {
		return fmt.Sprintf("namespace enforces PodSecurity restricted, which requires VolumeRestore %s to set moverSecurityContext.runAsNonRoot=true", vr.Name), nil
	}
	return "", nil
}

// moverPodRunning reports whether VolSync's backup mover Job for sourceName
// currently has a pod in Running phase in namespace.
func moverPodRunning(ctx context.Context, reader client.Reader, namespace, sourceName string) (bool, error) {
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods,
		client.InNamespace(namespace),
		client.MatchingLabels{"job-name": "volsync-src-" + sourceName},
	); err != nil {
		return false, fmt.Errorf("list mover pods for %s/%s: %w", namespace, sourceName, err)
	}
	for i := range pods.Items {
		if pods.Items[i].Status.Phase == corev1.PodRunning {
			return true, nil
		}
	}
	return false, nil
}

// cleanupStuckSource deletes a backup-controller-managed ReplicationSource
// that is still busy with an uncompleted manual trigger, provided no mover
// pod is currently Running. It returns true when the source was deleted (or
// is already terminating), and false when it was left alone.
func cleanupStuckSource(ctx context.Context, c client.Client, reader client.Reader, source *volsyncv1alpha1.ReplicationSource) (bool, error) {
	if source == nil || source.Labels[backupv1alpha1.LabelManagedBy] != backupv1alpha1.ManagedByValue || !busy(source) {
		return false, nil
	}
	if !source.DeletionTimestamp.IsZero() {
		return true, nil
	}
	running, err := moverPodRunning(ctx, reader, source.Namespace, source.Name)
	if err != nil {
		return false, err
	}
	if running {
		return false, nil
	}
	if err := c.Delete(ctx, source); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete stuck ReplicationSource %s/%s: %w", source.Namespace, source.Name, err)
	}
	return true, nil
}

// enabledClaims lists the claims in a namespace that carry the annotation
// backup.wlz.li/enabled: "true", sorted by name. A claim that is being deleted
// is left out.
func enabledClaims(ctx context.Context, c client.Reader, namespace string) ([]corev1.PersistentVolumeClaim, error) {
	claims := &corev1.PersistentVolumeClaimList{}
	if err := c.List(ctx, claims, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list the claims in %s: %w", namespace, err)
	}
	var enabled []corev1.PersistentVolumeClaim
	for _, claim := range claims.Items {
		if backupv1alpha1.Enabled(claim.Annotations) && claim.DeletionTimestamp.IsZero() {
			enabled = append(enabled, claim)
		}
	}
	sort.Slice(enabled, func(i, j int) bool { return enabled[i].Name < enabled[j].Name })
	return enabled, nil
}

// volumeRestoreFor returns the VolumeRestore that describes a claim's restic
// repository. For a claim whose spec.dataSourceRef names a VolumeRestore, it
// is that one. A fixed-name claim names none, and for it the VolumeRestore
// with the claim's own name is used.
//
// It returns an error naming the claim when that VolumeRestore doesn't exist.
func volumeRestoreFor(ctx context.Context, c client.Reader, claim *corev1.PersistentVolumeClaim) (*backupv1alpha1.VolumeRestore, error) {
	name := claim.Name
	if ref := claim.Spec.DataSourceRef; ref != nil && ref.Kind == "VolumeRestore" {
		name = ref.Name
	}
	vr := &backupv1alpha1.VolumeRestore{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: claim.Namespace, Name: name}, vr); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &missingVolumeRestoreError{claim: claim.Name, name: name}
		}
		return nil, fmt.Errorf("get VolumeRestore %s/%s: %w", claim.Namespace, name, err)
	}
	return vr, nil
}

// missingVolumeRestoreError is the error of volumeRestoreFor for a claim
// whose VolumeRestore does not exist.
type missingVolumeRestoreError struct {
	// claim is the claim's name, and name the VolumeRestore it needs.
	claim, name string
}

// Error names the claim and the VolumeRestore it needs.
func (e *missingVolumeRestoreError) Error() string {
	return fmt.Sprintf("claim %s has no VolumeRestore %s to name its repository", e.claim, e.name)
}

// volumeAffinity returns a node affinity that places a pod on the node that
// holds the claim's volume. It copies the required node affinity from the
// claim's PersistentVolume. zfs-localpv writes that affinity on every volume
// it provisions, and it holds whether or not a pod mounts the claim.
//
// It returns an error when the claim isn't bound yet, or when the
// PersistentVolume declares no required node affinity.
func volumeAffinity(ctx context.Context, c client.Reader, claim *corev1.PersistentVolumeClaim) (*corev1.Affinity, error) {
	if claim.Spec.VolumeName == "" || claim.Status.Phase != corev1.ClaimBound {
		return nil, fmt.Errorf("claim %s is not bound to a volume yet", claim.Name)
	}
	pv := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: claim.Spec.VolumeName}, pv); err != nil {
		return nil, fmt.Errorf("get PersistentVolume %s: %w", claim.Spec.VolumeName, err)
	}
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return nil, fmt.Errorf("the PersistentVolume %s declares no node affinity to place the mover by", pv.Name)
	}
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: pv.Spec.NodeAffinity.Required.DeepCopy(),
		},
	}, nil
}

// resticSpan matches a span in the form restic's --keep-within takes: one or
// more counts of years, months, days or hours, such as 30d or 1y6m.
var resticSpan = regexp.MustCompile(`^([0-9]+[ymdh])+$`)

// retention builds the restic retention policy for a claim's
// ReplicationSource from the claim's annotations: backup.wlz.li/retain-last,
// retain-hourly, retain-daily, retain-weekly, retain-monthly, retain-yearly
// and retain-within.
//
// It returns an error naming the claim and the annotation when a count isn't
// a positive integer, or when retain-within isn't a span such as 30d. It also
// returns an error when the claim sets none of them, because a policy with
// no rule would make restic keep every snapshot.
func retention(claim *corev1.PersistentVolumeClaim) (*volsyncv1alpha1.ResticRetainPolicy, error) {
	policy := &volsyncv1alpha1.ResticRetainPolicy{}
	counts := []struct {
		annotation string
		field      **int32
	}{
		{backupv1alpha1.AnnotationRetainHourly, &policy.Hourly},
		{backupv1alpha1.AnnotationRetainDaily, &policy.Daily},
		{backupv1alpha1.AnnotationRetainWeekly, &policy.Weekly},
		{backupv1alpha1.AnnotationRetainMonthly, &policy.Monthly},
		{backupv1alpha1.AnnotationRetainYearly, &policy.Yearly},
	}
	set := false

	// VolSync's CRD types the last count as a string and the other counts as
	// integers, so retain-last is parsed only to check it and is stored as
	// the annotation wrote it.
	if value, ok := claim.Annotations[backupv1alpha1.AnnotationRetainLast]; ok {
		if _, err := positiveCount(value); err != nil {
			return nil, fmt.Errorf("claim %s has %s %q, which is not a positive count", claim.Name, backupv1alpha1.AnnotationRetainLast, value)
		}
		policy.Last = &value
		set = true
	}
	for _, c := range counts {
		value, ok := claim.Annotations[c.annotation]
		if !ok {
			continue
		}
		n, err := positiveCount(value)
		if err != nil {
			return nil, fmt.Errorf("claim %s has %s %q, which is not a positive count", claim.Name, c.annotation, value)
		}
		*c.field = &n
		set = true
	}
	if value, ok := claim.Annotations[backupv1alpha1.AnnotationRetainWithin]; ok {
		if !resticSpan.MatchString(value) {
			return nil, fmt.Errorf("claim %s has %s %q, which is not a span such as 30d or 1y6m", claim.Name, backupv1alpha1.AnnotationRetainWithin, value)
		}
		policy.Within = &value
		set = true
	}

	if !set {
		return nil, fmt.Errorf("claim %s names no retention; set at least one of %s, %s, %s, %s, %s, %s or %s",
			claim.Name, backupv1alpha1.AnnotationRetainLast, backupv1alpha1.AnnotationRetainHourly,
			backupv1alpha1.AnnotationRetainDaily, backupv1alpha1.AnnotationRetainWeekly,
			backupv1alpha1.AnnotationRetainMonthly, backupv1alpha1.AnnotationRetainYearly,
			backupv1alpha1.AnnotationRetainWithin)
	}
	return policy, nil
}

// positiveCount parses a retention count from an annotation value. It returns
// an error unless the value is an integer of at least 1.
func positiveCount(value string) (int32, error) {
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("not a positive count")
	}
	return int32(n), nil
}

// ensureSource creates or updates the ReplicationSource that backs up a claim,
// with the run's tag as its manual trigger. Setting the tag is what starts
// VolSync's backup.
//
// Parameters:
//   - c writes the ReplicationSource.
//   - reader reads the claim's VolumeRestore and PersistentVolume, the
//     Namespace, and any ReplicationSource that already exists.
//   - claim is the claim to back up. The ReplicationSource takes its name.
//   - tag is the run's manual trigger, from TriggerFor. VolSync starts a
//     backup when spec.trigger.manual holds a value it hasn't completed yet.
//
// It returns the ReplicationSource as written. While an existing source is
// still busy with another run's tag, it returns that source and
// errSourceBusy, and changes nothing. It returns an error, and writes
// nothing, when a ReplicationSource of the same name exists without the label
// app.kubernetes.io/managed-by: backup-controller, or when one of the
// settings below can't be read.
//
// The controller writes every field of the spec. The repository, the cache
// class and the mover's security context come from the claim's VolumeRestore.
// The retention comes from the claim's annotations, the prune interval from
// the namespace's annotation, and the mover's node affinity from the claim's
// volume. The source carries a controller reference to the claim, so a claim
// deleted for a restore takes its source with it, and the next run writes a
// new one.
//
// A source of the same name that this controller didn't write is left alone.
// Something else declares it, and writing over it would start a fight that the
// other writer wins on its next reconcile.
func ensureSource(ctx context.Context, c client.Client, reader client.Reader, claim *corev1.PersistentVolumeClaim, tag string) (*volsyncv1alpha1.ReplicationSource, error) {
	vr, err := volumeRestoreFor(ctx, reader, claim)
	if err != nil {
		return nil, err
	}
	affinity, err := volumeAffinity(ctx, reader, claim)
	if err != nil {
		return nil, err
	}
	retain, err := retention(claim)
	if err != nil {
		return nil, err
	}
	pruneInterval, err := pruneIntervalFor(ctx, reader, claim.Namespace)
	if err != nil {
		return nil, err
	}

	source := &volsyncv1alpha1.ReplicationSource{
		ObjectMeta: metav1.ObjectMeta{Name: claim.Name, Namespace: claim.Namespace},
	}
	existing := &volsyncv1alpha1.ReplicationSource{}
	err = reader.Get(ctx, client.ObjectKeyFromObject(source), existing)
	switch {
	case err == nil && existing.Labels[backupv1alpha1.LabelManagedBy] != backupv1alpha1.ManagedByValue:
		return nil, fmt.Errorf("the ReplicationSource %s exists and was not written by backup-controller; remove it so the controller can write its own", claim.Name)
	case err == nil && busy(existing) && manualTag(existing) != tag:
		return existing, errSourceBusy
	case err != nil && !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("get ReplicationSource %s/%s: %w", claim.Namespace, claim.Name, err)
	}

	_, err = controllerutil.CreateOrUpdate(ctx, c, source, func() error {
		if source.Labels == nil {
			source.Labels = map[string]string{}
		}
		source.Labels[backupv1alpha1.LabelManagedBy] = backupv1alpha1.ManagedByValue
		if err := controllerutil.SetControllerReference(claim, source, c.Scheme()); err != nil {
			return err
		}
		source.Spec = volsyncv1alpha1.ReplicationSourceSpec{
			SourcePVC: claim.Name,
			Trigger:   &volsyncv1alpha1.ReplicationSourceTriggerSpec{Manual: tag},
			Restic: &volsyncv1alpha1.ReplicationSourceResticSpec{
				ReplicationSourceVolumeOptions: volsyncv1alpha1.ReplicationSourceVolumeOptions{
					CopyMethod: volsyncv1alpha1.CopyMethodClone,
					// VolSync builds the clone and the cache afresh on every
					// run, so both come from the class the VolumeRestore names
					// for its cache, whose reclaim policy is Delete.
					StorageClassName: vr.Spec.CacheStorageClassName,
				},
				Repository: vr.Spec.Repository,
				// A new value makes VolSync run restic unlock before the
				// backup (volsync v0.17.0
				// internal/controller/mover/restic/mover.go:632). restic
				// then removes only locks it considers stale, such as the
				// lock of a mover that was killed, so a stale lock never
				// blocks the backups of a repository for good.
				Unlock:                tag,
				PruneIntervalDays:     &pruneInterval,
				Retain:                retain,
				CacheCapacity:         vr.Spec.CacheCapacity,
				CacheStorageClassName: vr.Spec.CacheStorageClassName,
				MoverConfig: volsyncv1alpha1.MoverConfig{
					MoverSecurityContext: vr.Spec.MoverSecurityContext,
					MoverAffinity:        affinity,
					MoverResources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceMemory: moverMemory},
					},
				},
			},
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("write ReplicationSource %s/%s: %w", claim.Namespace, claim.Name, err)
	}
	return source, nil
}
