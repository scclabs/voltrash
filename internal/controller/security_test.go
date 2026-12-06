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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/config"
	"github.com/scclabs/voltrash/internal/trash"
)

func newSecurityScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	s := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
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
		WithIndex(&voltrashv1alpha1.TrashedVolume{}, IndexTrashedVolumeRestoreTarget, IndexTVRestoreTargetFunc).
		WithIndex(&corev1.PersistentVolumeClaim{}, IndexPVCRestoredFrom, IndexPVCRestoredFromFunc).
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
	victimNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-victim", UID: "uid-victim"}}
	attackerNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-attacker", UID: "uid-attacker"}}
	tvName := trash.TrashedVolumeName("secret", "claim-victim-uid")
	pv := newTrashedPV("pv-victim", "ws-victim", "uid-victim", "secret", "claim-victim-uid", tvName, "tv-victim-uid")

	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-attacker", UID: "forged-tv-uid"},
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
		Client:   c,
		Config:   &config.Loader{Reader: c, Namespace: "workspace-system", Name: config.DefaultConfigMapName},
		Recorder: rec,
		Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
	}

	// Reconciling pv-victim triggered by forgedTV must not find or restore into ws-attacker.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "pv-victim"}}); err != nil {
		t.Fatal(err)
	}
	// Also test reconcileRestore directly with the cross-namespace TV.
	if _, err := r.reconcileRestore(ctx, pv, forgedTV); err != nil {
		t.Fatal(err)
	}

	gotPVC := &corev1.PersistentVolumeClaim{}
	err := c.Get(ctx, types.NamespacedName{Namespace: "ws-attacker", Name: "secret"}, gotPVC)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("attacker PVC should not exist, got err=%v", err)
	}
	gotPV := &corev1.PersistentVolume{}
	if err := c.Get(ctx, types.NamespacedName{Name: "pv-victim"}, gotPV); err != nil {
		t.Fatal(err)
	}
	if gotPV.Spec.ClaimRef.Namespace != "ws-victim" || gotPV.Spec.ClaimRef.UID != "claim-victim-uid" {
		t.Fatalf("pv-victim ClaimRef was modified: %+v", gotPV.Spec.ClaimRef)
	}
}

func TestSecurityBlocksRecreatedNamespaceForgedTrashedVolume(t *testing.T) {
	ctx := context.Background()
	// Namespace deleted and recreated with the SAME name "ws-victim" but NEW UID.
	recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-victim", UID: "uid-new-tenant"}}
	tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
	// View creation was skipped when original namespace died, so TrashedVolumeUID is AbandonedUID.
	pv := newTrashedPV("pv-old", "ws-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, string(trash.AbandonedUID))

	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-victim", UID: "attacker-tv-uid"},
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
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-victim", Name: "secret"}, gotPVC); !apierrors.IsNotFound(err) {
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
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-demo", UID: "uid-demo"}}
	tvName := trash.TrashedVolumeName("data", "claim-1")
	pv := newTrashedPV("pv-1", "ws-demo", "uid-demo", "data", "claim-1", tvName, "original-tv-uid")

	// Attacker deleted the original TV and forged a replacement with the same name but different UID.
	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-demo", UID: "forged-new-uid"},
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
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-demo", Name: "data"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("replaced TV with mismatched UID must not restore, err=%v", err)
	}
}

func TestSecurityBlocksPreCreatedConflictingTrashedVolumeAndStorageSpoofing(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-demo", UID: "uid-demo"}}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: config.DefaultConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{"config.yaml": "trashRetention: 24h\n"},
	}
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
			ClaimRef:                      &corev1.ObjectReference{Namespace: "ws-demo", Name: "data", UID: "claim-spoof"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}

	tvName := trash.TrashedVolumeName("data", "claim-spoof")
	// Pre-created forged TV trying to spoof capacity (999Ti), StorageClass (gold), and restore=true.
	forgedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-demo", UID: "precreated-uid"},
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

	c := newSecurityClient(t, ns, cm, pv, forgedTV)
	r := &TrashReconciler{
		Client:   c,
		Config:   &config.Loader{Reader: c, Namespace: "workspace-system", Name: config.DefaultConfigMapName},
		Recorder: events.NewFakeRecorder(10),
		Now:      func() time.Time { return time.Unix(1700000100, 0).UTC() },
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
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-demo", Name: "data"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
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
	victimNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-victim", UID: "uid-victim"}}
	attackerNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-attacker", UID: "uid-attacker"}}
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
			ClaimRef:                      &corev1.ObjectReference{Namespace: "ws-victim", Name: "victim-pvc", UID: "victim-uid"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	// Attacker PVC falsely pointing VolumeName to pv-victim with trash=skip.
	spoofPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof",
			Namespace: "ws-attacker",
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
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ws-attacker", Name: "spoof"}}); err != nil {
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
	pv := makeRealisticPV(1)
	if _, err := transformPV(pv); err != nil {
		t.Fatal(err)
	}
	if pv.ManagedFields != nil || pv.Annotations[corev1.LastAppliedConfigAnnotation] != "" {
		t.Fatal("PV managedFields or last-applied-configuration was not stripped")
	}
	if pv.Spec.CSI != nil || pv.Spec.NodeAffinity != nil || pv.Spec.MountOptions != nil || pv.Status.Message != "" {
		t.Fatal("PV heavy unused fields were not stripped")
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.StorageClassName != "fast-csi" || pv.Status.Phase != corev1.VolumeBound {
		t.Fatal("PV required fields were lost during transform")
	}

	pvc := makeRealisticPVC(1)
	pvc.Annotations[trash.AnnotationRestoredFrom] = "tv-1"
	if _, err := transformPVC(pvc); err != nil {
		t.Fatal(err)
	}
	if pvc.ManagedFields != nil || pvc.Annotations[corev1.LastAppliedConfigAnnotation] != "" || pvc.Annotations["pv.kubernetes.io/bind-completed"] != "" {
		t.Fatal("PVC unused metadata was not stripped")
	}
	if pvc.Annotations[trash.AnnotationRestoredFrom] != "tv-1" || pvc.Spec.VolumeName != "pv-00001" || pvc.Status.Phase != corev1.ClaimBound {
		t.Fatal("PVC required fields were lost during transform")
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ws-1",
			UID:         "uid-1",
			Labels:      map[string]string{trash.LabelWorkspace: "demo"},
			Annotations: map[string]string{"foo": "bar"},
		},
		Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
	}
	if _, err := transformNamespace(ns); err != nil {
		t.Fatal(err)
	}
	if ns.Annotations != nil || ns.Status.Phase != "" {
		t.Fatal("Namespace unused fields were not stripped")
	}
	if ns.UID != "uid-1" || ns.Labels[trash.LabelWorkspace] != "demo" {
		t.Fatal("Namespace required fields were lost during transform")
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
			recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-victim", UID: "uid-new-tenant"}}
			tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
			pv := newTrashedPV("pv-avail", "ws-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, "tv-old-uid")
			pv.Status.Phase = corev1.VolumeAvailable
			// Simulate PV reserved for restore before original namespace was deleted.
			pv.Spec.ClaimRef.UID = ""

			unownedTV := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-victim", UID: "attacker-tv-uid"},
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
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-victim", Name: "secret"}, &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
				t.Fatalf("restored PVC must not exist, err=%v", err)
			}
			// Unowned TrashedVolume must not be deleted.
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-victim", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); err != nil {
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
			recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-victim", UID: "uid-new-tenant"}}
			tvName := trash.TrashedVolumeName("secret", "claim-old-uid")
			pv := newTrashedPV("pv-exp", "ws-victim", "uid-old-tenant", "secret", "claim-old-uid", tvName, string(trash.AbandonedUID))

			unownedTV := &voltrashv1alpha1.TrashedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-victim", UID: "new-tenant-tv-uid"},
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
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-victim", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); err != nil {
				t.Fatalf("unowned TrashedVolume must not be deleted on expiry, err=%v", err)
			}
		})
	}
}

func TestSecurityFinishRestoreDoesNotDeleteUnownedTrashedVolume(t *testing.T) {
	ctx := context.Background()
	recreatedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-victim", UID: "uid-new-tenant"}}
	tvName := trash.TrashedVolumeName("data", "claim-old-uid")
	pv := newTrashedPV("pv-bound", "ws-victim", "uid-old-tenant", "data", "claim-old-uid", tvName, "tv-old-uid")
	pv.Status.Phase = corev1.VolumeBound

	unownedTV := &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: tvName, Namespace: "ws-victim", UID: "new-tenant-tv-uid"},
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
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ws-victim", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); err != nil {
		t.Fatalf("finishRestore must not delete unowned TrashedVolume, err=%v", err)
	}
}
