/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func newSecurityScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	s := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := storagev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := voltrashv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func newSecurityClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(newSecurityScheme(t)).
		WithStatusSubresource(&voltrashv1alpha1.TrashedVolume{}).
		WithIndex(&corev1.PersistentVolume{}, IndexPVByClaimNamespace, IndexPVByClaimNamespaceFunc).
		WithIndex(&corev1.PersistentVolume{}, IndexPVByStorageClass, IndexPVByStorageClassFunc).
		WithIndex(&corev1.PersistentVolume{}, IndexPVByTrashedNamespace, IndexPVByTrashedNamespaceFunc).
		WithObjects(objs...).
		Build()
}

func newTrashedPV(pvName, ns, nsUID, claimName string, claimUID types.UID, tvName, tvUID string) *corev1.PersistentVolume {
	vm := corev1.PersistentVolumeFilesystem
	ann := map[string]string{
		trash.AnnotationOriginalReclaimPolicy: "Delete",
		trash.AnnotationNamespaceUID:          nsUID,
		trash.AnnotationClaimUID:              string(claimUID),
		trash.AnnotationTrashedAt:             time.Unix(1700000000, 0).UTC().Format(time.RFC3339),
		trash.AnnotationExpireAt:              time.Unix(1700604800, 0).UTC().Format(time.RFC3339),
		trash.AnnotationTrashedVolume:         tvName,
	}
	if tvUID != "" {
		ann[trash.AnnotationTrashedVolumeUID] = tvUID
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: pvName,
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: ann,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              "standard",
			VolumeMode:                    &vm,
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  ns,
				Name:       claimName,
				UID:        claimUID,
			},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
}

func TestSecurityBlocksCrossNamespaceRestoreHijack(t *testing.T) {
	ctx := context.Background()
	victimNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-victim"}}
	attackerNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-attacker", UID: "uid-attacker"}}
	tvName := trash.TrashedVolumeName("secret", "claim-victim-uid")
	pv := newTrashedPV("pv-victim", "ns-victim", "uid-victim", "secret", "claim-victim-uid", tvName, "tv-victim-uid")

	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-attacker", UID: "forged-tv-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "secret",
			VolumeName:       "pv-victim",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
		},
	}

	c := newSecurityClient(t, victimNS, attackerNS, pv, forgedTV)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:           c,
		DefaultRetention: 24 * time.Hour,
		Recorder:         rec,
		Now:              func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}

	// Cross-namespace forged TV must be dropped immediately by byTrashedVolume
	// so attackers cannot trigger victim reconciles or bypass conflict backoff.
	if reqs := r.byTrashedVolume(ctx, forgedTV); len(reqs) != 0 {
		t.Fatalf("byTrashedVolume must drop cross-namespace forged TV, got %v", reqs)
	}
	// Reconciling pv-victim directly must not find or restore into ns-attacker.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-victim"}}); err != nil {
		t.Fatal(err)
	}
	// Also test validateTrashedVolume directly with the cross-namespace TV.
	if gotTV, _, _, err := r.validateTrashedVolume(ctx, pv, forgedTV, nil, false); err != nil || gotTV != nil {
		t.Fatalf("validateTrashedVolume accepted cross-namespace TV: tv=%v err=%v", gotTV, err)
	}

	gotPVC := &corev1.PersistentVolumeClaim{}
	err := c.Get(ctx, types.NamespacedName{Namespace: "ns-attacker", Name: "secret"}, gotPVC)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("attacker PVC should not exist, got err=%v", err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-victim"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.ClaimRef.Namespace != "ns-victim" || gotPV.Spec.ClaimRef.UID != "claim-victim-uid" {
		t.Fatalf("pv-victim ClaimRef was modified: %+v", gotPV.Spec.ClaimRef)
	}
}

func TestSecurityBlocksRecreatedNamespaceForgedTrashedVolume(t *testing.T) {
	ctx := context.Background()
	// Namespace deleted and recreated with the SAME name "ns-victim" but NEW UID.
	recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-new-tenant"}}
	tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
	// View creation was skipped when original namespace died, so TrashedVolumeUID is AbandonedUID.
	pv := newTrashedPV("pv-old", "ns-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, string(trash.AbandonedUID))

	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-victim", UID: "attacker-tv-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "secret",
			VolumeName:       "pv-old",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
		},
	}

	c := newSecurityClient(t, recreatedNS, pv, forgedTV)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:   c,
		Recorder: rec,
		Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-old"}}); err != nil {
		t.Fatal(err)
	}

	gotPVC := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-victim", Name: "secret"}, gotPVC); !apierrors.IsNotFound(err) {
		t.Fatalf("restored PVC must not be created in recreated namespace, err=%v", err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-old"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.ClaimRef.UID != "claim-old-uid" {
		t.Fatalf("pv-old ClaimRef UID must remain locked, got %q", gotPV.Spec.ClaimRef.UID)
	}
}

func TestSecurityBlocksReplacedTrashedVolumeSameNamespace(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-1")
	pv := newTrashedPV("pv-1", "ns-demo", "uid-demo", "data", "claim-1", tvName, "original-tv-uid")

	// Attacker deleted the original TV and forged a replacement with the same name but different UID.
	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "forged-new-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-1",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
		},
	}

	c := newSecurityClient(t, ns, pv, forgedTV)
	r := &TrashReconciler{
		Client:   c,
		Recorder: events.NewFakeRecorder(10),
		Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-1"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: "data"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("replaced TV with mismatched UID must not restore, err=%v", err)
	}
}

func TestSecurityBlocksPreCreatedConflictingTrashedVolumeAndStorageSpoofing(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	vm := corev1.PersistentVolumeFilesystem
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pv-spoof",
			Labels:      map[string]string{trash.LabelManaged: trash.ValueTrue},
			Annotations: map[string]string{trash.AnnotationOriginalReclaimPolicy: "Delete", trash.AnnotationNamespaceUID: "uid-demo"},
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              "standard",
			VolumeMode:                    &vm,
			ClaimRef:                      &corev1.ObjectReference{Namespace: "ns-demo", Name: "data", UID: "claim-spoof"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}

	tvName := trash.TrashedVolumeName("data", "claim-spoof")
	// Pre-created forged TV trying to spoof capacity (999Ti), StorageClass (gold), and restore=true.
	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "precreated-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-spoof",
			Capacity:         resource.MustParse("999Ti"),
			StorageClassName: "gold",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
		},
	}

	c := newSecurityClient(t, ns, pv, forgedTV)
	r := &TrashReconciler{
		Client:           c,
		DefaultRetention: 24 * time.Hour,
		Recorder:         events.NewFakeRecorder(10),
		Now:              func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-spoof"}}); err != nil {
		t.Fatal(err)
	}

	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-spoof"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Annotations[trash.AnnotationTrashedVolumeUID] != string(trash.AbandonedUID) {
		t.Fatalf("expected AbandonedUID on PV, got %q", gotPV.Annotations[trash.AnnotationTrashedVolumeUID])
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: "data"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("pre-created forged TV must not restore PVC, err=%v", err)
	}

	// Verify buildRestoredPVC uses authoritative PV spec fields even if TV differs.
	restoredPVC := buildRestoredPVC(pv, forgedTV, "data")
	if *restoredPVC.Spec.StorageClassName != "standard" {
		t.Fatalf("restored StorageClassName = %q, want standard", *restoredPVC.Spec.StorageClassName)
	}
	if !restoredPVC.Spec.Resources.Requests[corev1.ResourceStorage].Equal(resource.MustParse("1Gi")) {
		t.Fatalf("restored capacity = %v, want 1Gi", restoredPVC.Spec.Resources.Requests[corev1.ResourceStorage])
	}
}

func TestSecurityProtectBlocksCrossClaimVolumeSpoofing(t *testing.T) {
	ctx := context.Background()
	victimNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-victim"}}
	attackerNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-attacker", UID: "uid-attacker"}}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pv-victim",
			Labels:      map[string]string{trash.LabelManaged: trash.ValueTrue},
			Annotations: map[string]string{trash.AnnotationOriginalReclaimPolicy: "Delete", trash.AnnotationNamespaceUID: "uid-victim"},
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			ClaimRef:                      &corev1.ObjectReference{Namespace: "ns-victim", Name: "victim-pvc", UID: "victim-uid"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	// Attacker PVC falsely pointing VolumeName to pv-victim with trash=skip.
	spoofPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof",
			Namespace: "ns-attacker",
			UID:       "attacker-pvc-uid",
			Labels:    map[string]string{trash.LabelTrash: trash.ValueSkip},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName: "pv-victim",
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}

	c := newSecurityClient(t, victimNS, attackerNS, pv, spoofPVC)
	r := &ProtectReconciler{Client: c}
	// Spoof PVC in ns-attacker must not match pv-victim even with matching VolumeName.
	if pvName, matched := r.matchingBoundPVForSkipPVC(ctx, spoofPVC); matched {
		t.Fatalf("spoof PVC matched PV unexpectedly: %q", pvName)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-victim"}}); err != nil {
		t.Fatal(err)
	}

	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-victim"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if !trash.IsManaged(gotPV.Labels) || gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("pv-victim protection was tampered with: policy=%s labels=%v", gotPV.Spec.PersistentVolumeReclaimPolicy, gotPV.Labels)
	}
}

func TestCacheTransformsStripHeavyFieldsPreservingRequiredFields(t *testing.T) {
	// Bound managed PV drops CSI/NodeAffinity/MountOptions/Capacity/AccessModes/StorageClass/unrelated metadata.
	boundPV := makeRealisticPV(1)
	if _, err := transformPV(boundPV); err != nil {
		t.Fatal(err)
	}
	if boundPV.ManagedFields != nil || boundPV.Finalizers != nil || boundPV.Annotations["pv.kubernetes.io/provisioned-by"] != "" || boundPV.Annotations[corev1.LastAppliedConfigAnnotation] != "" {
		t.Fatal("Bound PV unused metadata was not stripped")
	}
	if boundPV.Spec.CSI != nil || boundPV.Spec.NodeAffinity != nil || boundPV.Spec.MountOptions != nil || boundPV.Spec.Capacity != nil || boundPV.Spec.AccessModes != nil || boundPV.Status.Message != "" {
		t.Fatal("Bound PV heavy unused fields were not stripped")
	}
	if boundPV.Spec.ClaimRef == nil || boundPV.Spec.ClaimRef.Name != "pvc-00001" || boundPV.Spec.StorageClassName != "fast-csi" || boundPV.Status.Phase != corev1.VolumeBound || !trash.IsManaged(boundPV.Labels) {
		t.Fatal("Bound PV required fields were lost during transform")
	}

	// Static Retain unmanaged PV is stripped to a minimal skeleton.
	staticPV := makeRealisticPV(2)
	staticPV.Labels = map[string]string{"app": "legacy"}
	staticPV.Annotations = map[string]string{"custom": "value"}
	staticPV.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	if _, err := transformPV(staticPV); err != nil {
		t.Fatal(err)
	}
	if staticPV.Labels != nil || staticPV.Annotations != nil || staticPV.Spec.ClaimRef != nil || staticPV.Spec.Capacity != nil {
		t.Fatal("Static Retain PV was not stripped to minimal skeleton")
	}

	// Released managed PV retains sizing/class/modes/ClaimRef needed for TrashedVolume & restore.
	releasedPV := makeRealisticPV(3)
	releasedPV.Status.Phase = corev1.VolumeReleased
	if _, err := transformPV(releasedPV); err != nil {
		t.Fatal(err)
	}
	if releasedPV.Spec.CSI != nil || releasedPV.Spec.NodeAffinity != nil || releasedPV.Annotations["pv.kubernetes.io/provisioned-by"] != "" {
		t.Fatal("Released PV unused fields were not stripped")
	}
	releasedCap := releasedPV.Spec.Capacity[corev1.ResourceStorage]
	if releasedPV.Spec.ClaimRef == nil || releasedPV.Spec.StorageClassName != "fast-csi" || len(releasedPV.Spec.AccessModes) != 1 || releasedCap.IsZero() {
		t.Fatal("Released PV required fields were lost during transform")
	}

	// Skip PVC keeps only Name/Namespace/UID/RV/DeletionTimestamp, trash=skip, and Spec.VolumeName.
	pvcSkip := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-skip",
			Namespace: "ns-1",
			UID:       "pvc-uid-skip",
			Labels:    map[string]string{trash.LabelTrash: trash.ValueSkip, "unrelated": "drop"},
			Annotations: map[string]string{
				corev1.LastAppliedConfigAnnotation: `{"kind":"PersistentVolumeClaim"}`,
				"foo":                              "bar",
			},
			Finalizers: []string{"kubernetes.io/pvc-protection"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName:  "pv-1",
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
	}
	if _, err := transformSkipPVC(pvcSkip); err != nil {
		t.Fatal(err)
	}
	if pvcSkip.Finalizers != nil || pvcSkip.Annotations != nil || pvcSkip.Labels["unrelated"] != "" || len(pvcSkip.Spec.AccessModes) != 0 {
		t.Fatal("Skip PVC unused metadata/spec was not stripped")
	}
	if pvcSkip.UID != "pvc-uid-skip" || !trash.IsSkipped(pvcSkip.Labels) || pvcSkip.Spec.VolumeName != "pv-1" {
		t.Fatal("Skip PVC required fields were lost during transform")
	}

	// Namespace metadata keeps only trash=skip label and voltrash annotations when no selector is set.
	nsMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ns-1",
			UID:    "uid-1",
			Labels: map[string]string{trash.LabelTrash: trash.ValueSkip, "team": "drop"},
			Annotations: map[string]string{
				trash.AnnotationRetention:          "72h",
				trash.AnnotationAllowPurge:         "false",
				trash.AnnotationMaxTrashedVolumes:  "10",
				trash.AnnotationMaxTrashedBytes:    "50Gi",
				corev1.LastAppliedConfigAnnotation: `{"kind":"Namespace"}`,
				"foo":                              "bar",
			},
		},
	}
	if _, err := newNamespaceTransform(nil)(nsMeta); err != nil {
		t.Fatal(err)
	}
	if nsMeta.Annotations["foo"] != "" || nsMeta.Annotations[corev1.LastAppliedConfigAnnotation] != "" || nsMeta.Labels["team"] != "" {
		t.Fatal("Namespace unused fields were not stripped")
	}
	if nsMeta.UID != "uid-1" ||
		nsMeta.Labels[trash.LabelTrash] != trash.ValueSkip ||
		nsMeta.Annotations[trash.AnnotationRetention] != "72h" ||
		nsMeta.Annotations[trash.AnnotationAllowPurge] != "false" ||
		nsMeta.Annotations[trash.AnnotationMaxTrashedVolumes] != "10" ||
		nsMeta.Annotations[trash.AnnotationMaxTrashedBytes] != "50Gi" {
		t.Fatal("Namespace required fields were lost during transform")
	}

	// Namespace transform with selector preserves selector keys while dropping unrelated labels.
	sel, err := labels.Parse("voltrash.scclabs.dev/enabled=true,tier in (prod,staging)")
	if err != nil {
		t.Fatal(err)
	}
	nsSelMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ns-sel",
			UID:  "uid-sel",
			Labels: map[string]string{
				"voltrash.scclabs.dev/enabled": "true",
				"tier":                         "prod",
				"unrelated":                    "drop",
			},
			Annotations: map[string]string{
				trash.AnnotationAllowPurge: "", // empty must be kept to fail closed
			},
		},
	}
	if _, err := newNamespaceTransform(sel)(nsSelMeta); err != nil {
		t.Fatal(err)
	}
	if nsSelMeta.Labels["unrelated"] != "" {
		t.Fatal("Namespace selector transform failed to strip unrelated label")
	}
	if !sel.Matches(labels.Set(nsSelMeta.Labels)) {
		t.Fatalf("Namespace selector transform lost selector labels: %v", nsSelMeta.Labels)
	}
	if _, exists := nsSelMeta.Annotations[trash.AnnotationAllowPurge]; !exists {
		t.Fatal("Namespace transform dropped empty allow-purge annotation needed for fail-closed check")
	}

	// StorageClass metadata keeps only trash=skip label and retention annotation.
	scMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "sc-fast",
			UID:    "uid-sc-1",
			Labels: map[string]string{trash.LabelTrash: trash.ValueSkip, "env": "drop"},
			Annotations: map[string]string{
				trash.AnnotationRetention:          "48h",
				corev1.LastAppliedConfigAnnotation: `{"kind":"StorageClass"}`,
				"other":                            "drop",
			},
		},
	}
	if _, err := transformStorageClass(scMeta); err != nil {
		t.Fatal(err)
	}
	if scMeta.Labels["env"] != "" || scMeta.Annotations["other"] != "" || scMeta.Annotations[corev1.LastAppliedConfigAnnotation] != "" {
		t.Fatal("StorageClass unused metadata was not stripped")
	}
	if !trash.IsSkipped(scMeta.Labels) || scMeta.Annotations[trash.AnnotationRetention] != "48h" {
		t.Fatal("StorageClass required fields were lost during transform")
	}

	// TrashedVolume transform strips user annotations/labels/finalizers AND up to 55KB
	// spec.restoreLabels/restoreAnnotations & display-only spec fields to block OOM DoS.
	tv := makeTrashedVolume(1, false)
	tv.Labels = map[string]string{"junk": "label"}
	tv.Annotations = map[string]string{"huge": strings.Repeat("x", 1024)}
	tv.Spec.RestoreLabels = map[string]string{"team": "core"}
	tv.Spec.RestoreAnnotations = map[string]string{"blob": strings.Repeat("y", 1024)}
	if _, err := transformTrashedVolume(tv); err != nil {
		t.Fatal(err)
	}
	if tv.Labels != nil || tv.Annotations != nil || tv.Spec.RestoreLabels != nil || tv.Spec.RestoreAnnotations != nil || tv.Spec.StorageClassName != "" || tv.Spec.VolumeName != "pv-00001" {
		t.Fatal("TrashedVolume transform failed to strip metadata/restoreMaps or lost core spec")
	}

	// Scope-aware PV transform strips out-of-scope unmanaged PVs to bare skeletons.
	outOfScopePV := makeRealisticPV(9)
	outOfScopePV.Labels = nil
	outOfScopePV.Annotations = nil
	outOfScopePV.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
	outOfScopePV.Spec.StorageClassName = "scratch"
	if _, err := newPVTransform(cacheConfig{excludeStorageClasses: map[string]struct{}{"scratch": {}}})(outOfScopePV); err != nil {
		t.Fatal(err)
	}
	if outOfScopePV.Spec.ClaimRef != nil || outOfScopePV.Spec.StorageClassName != "" {
		t.Fatal("Out-of-scope unmanaged PV was not stripped to bare skeleton")
	}
}

func TestSecurityForgedTrashedVolumeStillReleasesAbandonedAvailablePV(t *testing.T) {
	ctx := context.Background()
	for _, restoreFlag := range []bool{true, false} {
		name := "restore=false"
		if restoreFlag {
			name = "restore=true"
		}
		t.Run(name, func(t *testing.T) {
			recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-new-tenant"}}
			tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
			pv := newTrashedPV("pv-avail", "ns-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, "tv-old-uid")
			pv.Status.Phase = corev1.VolumeAvailable
			// Simulate PV reserved for restore before original namespace was deleted.
			pv.Spec.ClaimRef.UID = ""

			unownedTV := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-victim", UID: "attacker-tv-uid"},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "secret",
					VolumeName:       "pv-avail",
					Capacity:         resource.MustParse("10Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
					ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
					Restore:          restoreFlag,
				},
			}

			c := newSecurityClient(t, recreatedNS, pv, unownedTV)
			rec := events.NewFakeRecorder(10)
			r := &TrashReconciler{
				Client:   c,
				Recorder: rec,
				Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
			}

			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-avail"}}); err != nil {
				t.Fatal(err)
			}

			// Abandoned restore must be released back to claim-old-uid despite forged TV.
			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-avail"}, gotPV); err != nil {
				t.Fatal(err)
			}
			if gotPV.Spec.ClaimRef.UID != "claim-old-uid" {
				t.Fatalf("pv-avail ClaimRef.UID = %q, want claim-old-uid", gotPV.Spec.ClaimRef.UID)
			}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-victim", Name: "secret"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
				t.Fatalf("restored PVC must not exist, err=%v", err)
			}
			// Unowned TrashedVolume must not be deleted.
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-victim", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); err != nil {
				t.Fatalf("unowned TrashedVolume must remain untouched, err=%v", err)
			}
			if restoreFlag {
				select {
				case ev := <-rec.Events:
					if !strings.Contains(ev, eventReasonRestoreInvalid) {
						t.Fatalf("expected RestoreInvalid event, got %q", ev)
					}
				default:
					t.Fatal("expected RestoreInvalid event when restore=true")
				}
			}
		})
	}
}

func TestSecurityUnownedTrashedVolumeDoesNotBlockExpiryOrGetDeleted(t *testing.T) {
	ctx := context.Background()
	for _, restoreFlag := range []bool{true, false} {
		name := "restore=false"
		if restoreFlag {
			name = "restore=true"
		}
		t.Run(name, func(t *testing.T) {
			recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-new-tenant"}}
			tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
			pv := newTrashedPV("pv-exp", "ns-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, string(trash.AbandonedUID))

			unownedTV := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-victim", UID: "new-tenant-tv-uid"},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "secret",
					VolumeName:       "pv-exp",
					Capacity:         resource.MustParse("10Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
					ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
					Restore:          restoreFlag,
				},
			}

			now := time.Unix(1700000100, 0).UTC()
			c := newSecurityClient(t, recreatedNS, pv, unownedTV)
			rec := events.NewFakeRecorder(10)
			r := &TrashReconciler{
				Client:   c,
				Recorder: rec,
				Now:      func() time.Time { return now },
			}

			// Before expiry: schedules exact RequeueAfter and does not restore or delete unowned TV.
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-exp"}})
			if err != nil {
				t.Fatal(err)
			}
			wantWait := time.Unix(1700604800, 0).UTC().Sub(now)
			if res.RequeueAfter != wantWait {
				t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, wantWait)
			}
			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-exp"}, gotPV); err != nil {
				t.Fatal(err)
			}
			if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				t.Fatalf("PV should remain Retain before expiry, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
			}

			// Advance past ExpireAt: PV must expire to Delete and unowned TV must remain intact.
			now = time.Unix(1700604801, 0).UTC()
			res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-exp"}})
			if err != nil {
				t.Fatal(err)
			}
			if res.RequeueAfter != 0 {
				t.Fatalf("expected zero RequeueAfter after expiry, got %v", res.RequeueAfter)
			}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-exp"}, gotPV); err != nil {
				t.Fatal(err)
			}
			if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
				t.Fatalf("expired PV reclaimPolicy = %s, want Delete", gotPV.Spec.PersistentVolumeReclaimPolicy)
			}
			if trash.IsManaged(gotPV.Labels) || trash.IsTrashed(gotPV.Labels) {
				t.Fatalf("expired PV should clear managed/trash labels, got %v", gotPV.Labels)
			}
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-victim", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); err != nil {
				t.Fatalf("unowned TrashedVolume must not be deleted on expiry, err=%v", err)
			}
		})
	}
}

func TestSecurityFinishRestoreDoesNotDeleteUnownedTrashedVolume(t *testing.T) {
	ctx := context.Background()
	recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-new-tenant"}}
	tvName := trash.TrashedVolumeName("data", "claim-old-uid")
	pv := newTrashedPV("pv-bound", "ns-victim", "uid-old-tenant", "data", "claim-old-uid", tvName, "tv-old-uid")
	pv.Status.Phase = corev1.VolumeBound

	unownedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-victim", UID: "new-tenant-tv-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-bound",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
		},
	}

	c := newSecurityClient(t, recreatedNS, pv, unownedTV)
	r := &TrashReconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-bound"}}); err != nil {
		t.Fatal(err)
	}

	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-bound"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if trash.IsTrashed(gotPV.Labels) || gotPV.Annotations[trash.AnnotationTrashedVolume] != "" {
		t.Fatalf("finishRestore did not clear trash markers: labels=%v annotations=%v", gotPV.Labels, gotPV.Annotations)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-victim", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); err != nil {
		t.Fatalf("finishRestore must not delete unowned TrashedVolume, err=%v", err)
	}
}

func TestSecurityFailClosedWhenTrashedVolumeUIDAnnotationMissing(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-1")
	// PV has trashed-volume name but missing trashed-volume-uid annotation.
	pv := newTrashedPV("pv-missing-uid", "ns-demo", "uid-demo", "data", "claim-1", tvName, "")

	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "forged-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-missing-uid",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
		},
	}

	c := newSecurityClient(t, ns, pv, forgedTV)
	r := &TrashReconciler{
		Client:   c,
		Recorder: events.NewFakeRecorder(10),
		Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-missing-uid"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: "data"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("missing trashed-volume-uid must fail closed and refuse restore, err=%v", err)
	}
}

func TestSecurityBlocksPreCreatedViewWithRestoreClaimNameOrMismatchedModes(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	vm := corev1.PersistentVolumeFilesystem
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pv-pre",
			Labels:      map[string]string{trash.LabelManaged: trash.ValueTrue},
			Annotations: map[string]string{trash.AnnotationOriginalReclaimPolicy: "Delete", trash.AnnotationNamespaceUID: "uid-demo"},
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              "standard",
			VolumeMode:                    &vm,
			ClaimRef:                      &corev1.ObjectReference{Namespace: "ns-demo", Name: "data", UID: "claim-pre"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}

	tvName := trash.TrashedVolumeName("data", "claim-pre")
	// Pre-created TV with restore=false but sneaky restoreClaimName hijack.
	sneakyTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "sneaky-uid"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-pre",
			Capacity:         resource.MustParse("1Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:       vm,
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          false,
			RestoreClaimName: "hijack-target",
		},
	}

	c := newSecurityClient(t, ns, pv, sneakyTV)
	r := &TrashReconciler{
		Client:   c,
		Recorder: events.NewFakeRecorder(10),
		Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-pre"}}); err != nil {
		t.Fatal(err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-pre"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Annotations[trash.AnnotationTrashedVolumeUID] != string(trash.AbandonedUID) {
		t.Fatalf("expected AbandonedUID for sneaky pre-created TV, got %q", gotPV.Annotations[trash.AnnotationTrashedVolumeUID])
	}
}

func TestSecurityRelocksAbandonedRestoreWhileStillInReleasedPhase(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-new-tenant"}}
	tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
	// PV is still in Released phase, ClaimRef.UID was cleared during restore, then namespace was deleted/recreated.
	pv := newTrashedPV("pv-rel-empty", "ns-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, "tv-old-uid")
	pv.Status.Phase = corev1.VolumeReleased
	pv.Spec.ClaimRef.UID = ""

	c := newSecurityClient(t, ns, pv)
	r := &TrashReconciler{
		Client: c,
		Now:    func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-rel-empty"}}); err != nil {
		t.Fatal(err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-rel-empty"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.ClaimRef.UID != "claim-old-uid" {
		t.Fatalf("Released PV with cleared ClaimRef.UID must be re-locked to claim-old-uid, got %q", gotPV.Spec.ClaimRef.UID)
	}
}

func TestSecurityDoesNotTreatTerminatingRestoredPVCAsActive(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-1")
	pv := newTrashedPV("pv-term", "ns-demo", "uid-demo", "data", "claim-1", tvName, "tv-uid-1")
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "tv-uid-1"},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-term",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
		},
	}
	nowTime := metav1.NewTime(time.Unix(1700000100, 0).UTC())
	termPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "data",
			Namespace:         "ns-demo",
			UID:               "term-pvc-uid",
			DeletionTimestamp: &nowTime,
			Finalizers:        []string{"kubernetes.io/pvc-protection"},
			Annotations:       map[string]string{trash.AnnotationRestoredFrom: tvName},
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-term"},
	}

	c := newSecurityClient(t, ns, pv, tv, termPVC)
	r := &TrashReconciler{
		Client: c,
		Now:    func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-term"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter == 0 {
		t.Fatal("expected RequeueAfter while restored PVC is terminating")
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-term"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.ClaimRef.UID != "claim-1" {
		t.Fatalf("pv-term ClaimRef.UID should remain untouched while PVC is terminating, got %q", gotPV.Spec.ClaimRef.UID)
	}
}

func TestSecurityBlocksForgedPurge(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name      string
		ns        *corev1.Namespace
		pvNSUID   string
		pvTVUID   string
		forgedNS  string
		forgedUID types.UID
	}{
		{
			name:      "recreated namespace forged purge",
			ns:        &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-new-tenant"}},
			pvNSUID:   "uid-old-tenant",
			pvTVUID:   string(trash.AbandonedUID),
			forgedNS:  "ns-victim",
			forgedUID: "forged-tv-uid",
		},
		{
			name:      "replaced TrashedVolume UID forged purge",
			ns:        &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-victim", UID: "uid-victim"}},
			pvNSUID:   "uid-victim",
			pvTVUID:   "original-tv-uid",
			forgedNS:  "ns-victim",
			forgedUID: "replaced-tv-uid",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tvName := trash.TrashedVolumeName("secret", "claim-victim")
			pv := newTrashedPV("pv-victim", "ns-victim", tc.pvNSUID, "secret", "claim-victim", tvName, tc.pvTVUID)
			forgedTV := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: tc.forgedNS, UID: tc.forgedUID, Generation: 1},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "secret",
					VolumeName:       "pv-victim",
					Capacity:         resource.MustParse("10Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
					ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
					Purge:            true,
				},
			}

			c := newSecurityClient(t, tc.ns, pv, forgedTV)
			rec := events.NewFakeRecorder(10)
			r := &TrashReconciler{
				Client:     c,
				AllowPurge: true,
				Recorder:   rec,
				Now:        func() time.Time { return time.Unix(1700000100, 0).UTC() },
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-victim"}}); err != nil {
				t.Fatal(err)
			}

			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-victim"}, gotPV); err != nil {
				t.Fatal(err)
			}
			if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || !trash.IsTrashed(gotPV.Labels) {
				t.Fatalf("forged purge tampered with PV: policy=%s labels=%v", gotPV.Spec.PersistentVolumeReclaimPolicy, gotPV.Labels)
			}
			gotTV := &voltrashv1alpha1.TrashedVolume{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: tc.forgedNS, Name: tvName}, gotTV); err != nil {
				t.Fatalf("unowned TV must not be deleted, err=%v", err)
			}
			if gotTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid {
				t.Fatalf("forged TV status phase = %q, want %q", gotTV.Status.Phase, voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid)
			}
			select {
			case ev := <-rec.Events:
				if !strings.Contains(ev, eventReasonPurgeInvalid) {
					t.Fatalf("expected PurgeInvalid event, got %q", ev)
				}
			default:
				t.Fatal("expected PurgeInvalid event")
			}
		})
	}
}

func TestSecurityBlocksPreCreatedPurgeOrExtendTrashedVolume(t *testing.T) {
	ctx := context.Background()
	extendTime := metav1.NewTime(time.Unix(1709999999, 0).UTC())
	cases := []struct {
		name        string
		purge       bool
		extendUntil *metav1.Time
	}{
		{name: "pre-created with purge=true", purge: true},
		{name: "pre-created with extendUntil", extendUntil: &extendTime},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
			vm := corev1.PersistentVolumeFilesystem
			pv := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "pv-pre",
					Labels:      map[string]string{trash.LabelManaged: trash.ValueTrue},
					Annotations: map[string]string{trash.AnnotationOriginalReclaimPolicy: "Delete", trash.AnnotationNamespaceUID: "uid-demo"},
				},
				Spec: corev1.PersistentVolumeSpec{
					Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
					StorageClassName:              "standard",
					VolumeMode:                    &vm,
					ClaimRef:                      &corev1.ObjectReference{Namespace: "ns-demo", Name: "data", UID: "claim-pre"},
				},
				Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
			}
			tvName := trash.TrashedVolumeName("data", "claim-pre")
			preTV := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "pre-uid"},
				Spec: voltrashv1alpha1.TrashedVolumeSpec{
					ClaimName:        "data",
					VolumeName:       "pv-pre",
					Capacity:         resource.MustParse("1Gi"),
					StorageClassName: "standard",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					VolumeMode:       corev1.PersistentVolumeFilesystem,
					TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
					ExpireAt:         metav1.NewTime(time.Unix(1700086400, 0).UTC()),
					Purge:            tc.purge,
					ExtendUntil:      tc.extendUntil,
				},
			}

			c := newSecurityClient(t, ns, pv, preTV)
			r := &TrashReconciler{
				Client:           c,
				DefaultRetention: 24 * time.Hour,
				AllowPurge:       true,
				Recorder:         events.NewFakeRecorder(10),
				Now:              func() time.Time { return time.Unix(1700000000, 0).UTC() },
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-pre"}}); err != nil {
				t.Fatal(err)
			}

			gotPV := &corev1.PersistentVolume{}
			if err := c.Get(ctx, types.NamespacedName{Name: "pv-pre"}, gotPV); err != nil {
				t.Fatal(err)
			}
			if gotPV.Annotations[trash.AnnotationTrashedVolumeUID] != string(trash.AbandonedUID) {
				t.Fatalf("expected AbandonedUID, got %q", gotPV.Annotations[trash.AnnotationTrashedVolumeUID])
			}
			if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				t.Fatalf("PV must remain Retain, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
			}
			exp, ok := trash.ExpireAtFrom(gotPV.Annotations)
			if !ok || !exp.Equal(time.Unix(1700086400, 0).UTC()) {
				t.Fatalf("PV expire-at = %v (ok=%v), want 1700086400", exp, ok)
			}
		})
	}
}

func TestSecurityAllowPurgeDisabledBlocksTenantPurgeAndStillExpires(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-1")
	pv := newTrashedPV("pv-no-purge", "ns-demo", "uid-demo", "data", "claim-1", tvName, "tv-uid-1")
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "tv-uid-1", Generation: 2},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-no-purge",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Purge:            true,
		},
	}

	now := time.Unix(1700000100, 0).UTC()
	c := newSecurityClient(t, ns, pv, tv)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:     c,
		AllowPurge: false,
		Recorder:   rec,
		Now:        func() time.Time { return now },
	}

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-no-purge"}})
	if err != nil {
		t.Fatal(err)
	}
	wantWait := time.Unix(1700604800, 0).UTC().Sub(now)
	if res.RequeueAfter != wantWait {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, wantWait)
	}

	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-no-purge"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("PV must remain Retain while purge is disabled, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
	}

	gotTV := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	if gotTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled {
		t.Fatalf("Status.Phase = %q, want %q", gotTV.Status.Phase, voltrashv1alpha1.TrashedVolumePhasePurgeDisabled)
	}
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, eventReasonPurgeDisabled) {
			t.Fatalf("expected PurgeDisabled event, got %q", ev)
		}
	default:
		t.Fatal("expected PurgeDisabled event")
	}

	// Advancing past expireAt still reclaims the volume normally.
	now = time.Unix(1700604801, 0).UTC()
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-no-purge"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-no-purge"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("expired PV reclaimPolicy = %s, want Delete", gotPV.Spec.PersistentVolumeReclaimPolicy)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected TV deleted on expiry, got err=%v", err)
	}
}

func TestSecurityExtendCannotShortenOrExceedMaxRetention(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-ext")
	trashedAt := time.Unix(1700000000, 0).UTC()
	initialExpire := trashedAt.Add(24 * time.Hour)
	pv := newTrashedPV("pv-ext", "ns-demo", "uid-demo", "data", "claim-ext", tvName, "tv-ext-uid")
	pv.Annotations[trash.AnnotationTrashedAt] = trashedAt.Format(time.RFC3339)
	pv.Annotations[trash.AnnotationExpireAt] = initialExpire.Format(time.RFC3339)

	tooFar := metav1.NewTime(trashedAt.Add(365 * 24 * time.Hour))
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "tv-ext-uid", Generation: 2},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-ext",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(trashedAt),
			ExpireAt:         metav1.NewTime(initialExpire),
			ExtendUntil:      &tooFar,
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:           c,
		DefaultRetention: 24 * time.Hour,
		MaxRetention:     72 * time.Hour,
		Recorder:         rec,
		Now:              func() time.Time { return trashedAt.Add(time.Hour) },
	}

	// Exceeding MaxRetention must be rejected without modifying PV expire-at.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-ext"}}); err != nil {
		t.Fatal(err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-ext"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(initialExpire) {
		t.Fatalf("PV expire-at changed on rejected extend: got %v, want %v", exp, initialExpire)
	}
	gotTV := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(gotTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != eventReasonExtendRejected {
		t.Fatalf("expected ExtendRejected condition, got %+v", cond)
	}

	// Valid extension within MaxRetention (48h) succeeds.
	validExt := metav1.NewTime(trashedAt.Add(48 * time.Hour))
	gotTV.Spec.ExtendUntil = &validExt
	gotTV.Generation = 3
	if err := c.Update(ctx, gotTV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-ext"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-ext"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(validExt.Time) {
		t.Fatalf("PV expire-at = %v, want %v", exp, validExt.Time)
	}

	// Lowering or clearing extendUntil must NEVER shorten PV expire-at.
	shorterExt := metav1.NewTime(trashedAt.Add(30 * time.Hour))
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	gotTV.Spec.ExtendUntil = &shorterExt
	gotTV.Generation = 4
	if err := c.Update(ctx, gotTV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-ext"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-ext"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(validExt.Time) {
		t.Fatalf("PV expire-at was shortened to %v, want %v", exp, validExt.Time)
	}

	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	gotTV.Spec.ExtendUntil = nil
	gotTV.Generation = 5
	if err := c.Update(ctx, gotTV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-ext"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-ext"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(validExt.Time) {
		t.Fatalf("PV expire-at was shortened after clearing extendUntil: got %v, want %v", exp, validExt.Time)
	}
}

func TestBugFixProtectPredicateDropsSelfUnmanageTransition(t *testing.T) {
	r := &ProtectReconciler{}
	oldPV := newBoundPV("pv-1", "ns-a", "c-1", "fast", true)
	oldPV.ResourceVersion = "10"
	newPV := newBoundPV("pv-1", "ns-a", "c-1", "fast", false)
	newPV.ResourceVersion = "11"

	if r.pvUpdatePredicate(oldPV, newPV) {
		t.Fatal("pvUpdatePredicate must drop self-triggered managed->unmanaged transition to avoid hard-delete race")
	}

	// Unrelated metadata update on already-unmanaged Bound Delete PV (e.g. inside trash=skip NS) is also dropped.
	sameNew := newPV.DeepCopy()
	sameNew.ResourceVersion = "12"
	if r.pvUpdatePredicate(newPV, sameNew) {
		t.Fatal("pvUpdatePredicate must drop unrelated updates where protect fields did not change")
	}

	// Legitimate transition from Pending/Available -> Bound still passes.
	pendingPV := newPV.DeepCopy()
	pendingPV.Status.Phase = corev1.VolumeAvailable
	pendingPV.ResourceVersion = "9"
	if !r.pvUpdatePredicate(pendingPV, newPV) {
		t.Fatal("pvUpdatePredicate must allow newly Bound Delete PV")
	}
}

func TestBugFixExecuteRestoreValidatesMetadataAndPreservesClaimRefUID(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-1")
	pv := newTrashedPV("pv-meta", "ns-demo", "uid-demo", "data", "claim-1", tvName, "tv-uid-1")
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "tv-uid-1", Generation: 2},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-meta",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(time.Unix(1700000000, 0).UTC()),
			ExpireAt:         metav1.NewTime(time.Unix(1700604800, 0).UTC()),
			Restore:          true,
			RestoreLabels:    map[string]string{"env": "invalid value with spaces"},
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	rec := events.NewFakeRecorder(10)
	r := &TrashReconciler{
		Client:    c,
		APIReader: c,
		Recorder:  rec,
		Now:       func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-meta"}}); err != nil {
		t.Fatal(err)
	}

	gotTV := &voltrashv1alpha1.TrashedVolume{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns-demo", Name: tvName}, gotTV); err != nil {
		t.Fatal(err)
	}
	if gotTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseRestoreInvalid {
		t.Fatalf("Phase = %q, want RestoreInvalid", gotTV.Status.Phase)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-meta"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.ClaimRef.UID != "claim-1" {
		t.Fatalf("ClaimRef.UID was unlocked on invalid restoreLabels: got %q", gotPV.Spec.ClaimRef.UID)
	}
}

func TestBugFixRecordConflictMapFullReturnsMaxBackoff(t *testing.T) {
	r := &TrashReconciler{
		conflicts: make(map[string]conflictState, maxTrackedConflicts),
	}
	for i := range maxTrackedConflicts {
		r.conflicts[strings.Repeat("p", 1)+string(rune(i))] = conflictState{target: "x", attempts: 1}
	}
	// Force exact len == maxTrackedConflicts cleanly.
	r.conflicts = make(map[string]conflictState, maxTrackedConflicts)
	for i := range maxTrackedConflicts {
		r.conflicts[string(types.UID("pv-"))+time.Duration(i).String()] = conflictState{target: "x", attempts: 1}
	}
	delay, first := r.recordConflict("pv-overflow", "target", true)
	wantMax := conflictBackoffSchedule[len(conflictBackoffSchedule)-1]
	if delay != wantMax || first {
		t.Fatalf("recordConflict when map full = (%v, %v), want (%v, false)", delay, first, wantMax)
	}
}

func TestBugFixExtendStillRunsUnderPurgeDisabledAndJitterSpreads(t *testing.T) {
	ctx := context.Background()
	trashedAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	initialExpire := trashedAt.Add(24 * time.Hour)
	extendedExpire := trashedAt.Add(48 * time.Hour)

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-pe")
	pv := newTrashedPV("pv-pe", "ns-demo", "uid-demo", "data", "claim-pe", tvName, "tv-pe-uid")
	pv.Annotations[trash.AnnotationTrashedAt] = trashedAt.Format(time.RFC3339)
	pv.Annotations[trash.AnnotationExpireAt] = initialExpire.Format(time.RFC3339)

	ext := metav1.NewTime(extendedExpire)
	tv := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ns-demo", UID: "tv-pe-uid", Generation: 3},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        "data",
			VolumeName:       "pv-pe",
			Capacity:         resource.MustParse("10Gi"),
			StorageClassName: "standard",
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			TrashedAt:        metav1.NewTime(trashedAt),
			ExpireAt:         metav1.NewTime(initialExpire),
			Purge:            true,
			ExtendUntil:      &ext,
		},
	}

	c := newSecurityClient(t, ns, pv, tv)
	r := &TrashReconciler{
		Client:           c,
		AllowPurge:       false,
		DefaultRetention: 24 * time.Hour,
		MaxRetention:     72 * time.Hour,
		ExpiryJitter:     2 * time.Minute,
		Recorder:         events.NewFakeRecorder(10),
		Now:              func() time.Time { return trashedAt.Add(time.Hour) },
	}
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-pe"}})
	if err != nil {
		t.Fatal(err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-pe"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if exp, _ := trash.ExpireAtFrom(gotPV.Annotations); !exp.Equal(extendedExpire) {
		t.Fatalf("extendUntil ignored under PurgeDisabled: expire-at = %v, want %v", exp, extendedExpire)
	}
	baseWait := extendedExpire.Sub(trashedAt.Add(time.Hour))
	if res.RequeueAfter < baseWait || res.RequeueAfter >= baseWait+2*time.Minute {
		t.Fatalf("jittered RequeueAfter = %v, want in [%v, %v)", res.RequeueAfter, baseWait, baseWait+2*time.Minute)
	}
}
