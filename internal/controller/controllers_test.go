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
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	envTimeout  = 10 * time.Second
	envInterval = 100 * time.Millisecond
)

func eventually(t *testing.T, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(envTimeout)
	var lastErr error
	for {
		if err := fn(); err == nil {
			return
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s: %v", envTimeout, lastErr)
		}
		time.Sleep(envInterval)
	}
}

func consistently(t *testing.T, dur time.Duration, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(dur)
	for {
		if err := fn(); err != nil {
			t.Fatalf("invariant violated: %v", err)
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(envInterval)
	}
}

func createBoundPair(t *testing.T, ns, claimName, pvName string, policy corev1.PersistentVolumeReclaimPolicy) *corev1.PersistentVolumeClaim {
	t.Helper()
	return createBoundPairWithSC(t, ns, claimName, pvName, "standard", policy)
}

func createBoundPairWithSC(t *testing.T, ns, claimName, pvName, sc string, policy corev1.PersistentVolumeReclaimPolicy) *corev1.PersistentVolumeClaim {
	t.Helper()
	vm := corev1.PersistentVolumeFilesystem
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: claimName, Namespace: ns},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &sc,
			VolumeMode:       &vm,
			VolumeName:       pvName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	if err := k8sClient.Create(suiteCtx, pvc); err != nil {
		t.Fatal(err)
	}

	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: policy,
			StorageClassName:              sc,
			VolumeMode:                    &vm,
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  ns,
				Name:       claimName,
				UID:        pvc.UID,
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/" + pvName},
			},
		},
	}
	if err := k8sClient.Create(suiteCtx, pv); err != nil {
		t.Fatal(err)
	}

	pv.Status.Phase = corev1.VolumeBound
	if err := k8sClient.Status().Update(suiteCtx, pv); err != nil {
		t.Fatal(err)
	}
	pvc.Status.Phase = corev1.ClaimBound
	if err := k8sClient.Status().Update(suiteCtx, pvc); err != nil {
		t.Fatal(err)
	}

	return readPVC(t, ns, claimName)
}

func readPVC(t *testing.T, ns, name string) *corev1.PersistentVolumeClaim {
	t.Helper()
	pvc := &corev1.PersistentVolumeClaim{}
	if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns, Name: name}, pvc); err != nil {
		t.Fatal(err)
	}
	return pvc
}

func readPV(t *testing.T, name string) *corev1.PersistentVolume {
	t.Helper()
	pv := &corev1.PersistentVolume{}
	if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: name}, pv); err != nil {
		t.Fatal(err)
	}
	return pv
}

func readTV(t *testing.T, ns, name string) *voltrashv1alpha1.TrashedVolume {
	t.Helper()
	tv := &voltrashv1alpha1.TrashedVolume{}
	if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns, Name: name}, tv); err != nil {
		t.Fatal(err)
	}
	return tv
}

func deletePVCCompletely(t *testing.T, ns, claimName string) {
	t.Helper()
	pvc := readPVC(t, ns, claimName)
	if err := k8sClient.Delete(suiteCtx, pvc); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() error {
		cur := &corev1.PersistentVolumeClaim{}
		err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: ns, Name: claimName}, cur)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(cur.Finalizers) > 0 {
			cur.Finalizers = nil
			if err := k8sClient.Update(suiteCtx, cur); err != nil {
				return err
			}
		}
		return fmt.Errorf("PVC %s/%s still exists", ns, claimName)
	})
}

func forceDeletePVCAndReleasePV(t *testing.T, ns, claimName, pvName string) {
	t.Helper()
	deletePVCCompletely(t, ns, claimName)
	pv := readPV(t, pvName)
	pv.Status.Phase = corev1.VolumeReleased
	if err := k8sClient.Status().Update(suiteCtx, pv); err != nil {
		t.Fatal(err)
	}
}

func simulatePVBind(t *testing.T, ns, claimName, pvName string) {
	t.Helper()
	pvc := readPVC(t, ns, claimName)
	pv := readPV(t, pvName)

	pv.Spec.ClaimRef = &corev1.ObjectReference{
		APIVersion: "v1",
		Kind:       "PersistentVolumeClaim",
		Namespace:  ns,
		Name:       claimName,
		UID:        pvc.UID,
	}
	if err := k8sClient.Update(suiteCtx, pv); err != nil {
		t.Fatal(err)
	}

	pv = readPV(t, pvName)
	pv.Status.Phase = corev1.VolumeBound
	if err := k8sClient.Status().Update(suiteCtx, pv); err != nil {
		t.Fatal(err)
	}

	pvc = readPVC(t, ns, claimName)
	pvc.Status.Phase = corev1.ClaimBound
	if err := k8sClient.Status().Update(suiteCtx, pvc); err != nil {
		t.Fatal(err)
	}
}

func waitManaged(t *testing.T, pvName string) {
	t.Helper()
	eventually(t, func() error {
		pv := &corev1.PersistentVolume{}
		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: pvName}, pv); err != nil {
			return err
		}
		if !trash.IsManaged(pv.Labels) {
			return fmt.Errorf("PV %s not yet managed", pvName)
		}
		return nil
	})
}

func withinDelta(got, want time.Time, delta time.Duration) bool {
	diff := got.Sub(want)
	if diff < 0 {
		diff = -diff
	}
	return diff <= delta
}

func TestEnvProtectionAndSkipLabels(t *testing.T) {
	requireEnvTest(t)

	t.Run("protects Bound Delete PVs and leaves static Retain PVs untouched", func(t *testing.T) {
		createBoundPair(t, "ns-custom", "dyn-pvc", "pv-dyn", corev1.PersistentVolumeReclaimDelete)
		createBoundPair(t, "ns-custom", "static-pvc", "pv-static", corev1.PersistentVolumeReclaimRetain)

		eventually(t, func() error {
			pv := readPV(t, "pv-dyn")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
				!trash.IsManaged(pv.Labels) ||
				pv.Annotations[trash.AnnotationOriginalReclaimPolicy] != "Delete" {
				return fmt.Errorf("pv-dyn not protected: policy=%s labels=%v ann=%v",
					pv.Spec.PersistentVolumeReclaimPolicy, pv.Labels, pv.Annotations)
			}
			return nil
		})

		consistently(t, 1200*time.Millisecond, func() error {
			pv := readPV(t, "pv-static")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || trash.IsManaged(pv.Labels) {
				return fmt.Errorf("pv-static mutated: policy=%s labels=%v", pv.Spec.PersistentVolumeReclaimPolicy, pv.Labels)
			}
			return nil
		})
	})

	t.Run("unmanages PVs on PVC or Namespace trash=skip and re-protects when removed", func(t *testing.T) {
		createBoundPair(t, "ns-plain", "skip-pvc", "pv-skip-pvc", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-skip-pvc")

		// Opt out on the PVC.
		pvc := readPVC(t, "ns-plain", "skip-pvc")
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
		if err := k8sClient.Patch(suiteCtx, pvc, patch); err != nil {
			t.Fatal(err)
		}

		eventually(t, func() error {
			pv := readPV(t, "pv-skip-pvc")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete ||
				trash.IsManaged(pv.Labels) ||
				pv.Annotations[trash.AnnotationOriginalReclaimPolicy] != "" {
				return fmt.Errorf("pv-skip-pvc not unmanaged: policy=%s labels=%v", pv.Spec.PersistentVolumeReclaimPolicy, pv.Labels)
			}
			return nil
		})

		// Removing trash=skip on a live PVC re-protects its PV.
		pvc = readPVC(t, "ns-plain", "skip-pvc")
		patch = client.MergeFrom(pvc.DeepCopy())
		delete(pvc.Labels, trash.LabelTrash)
		if err := k8sClient.Patch(suiteCtx, pvc, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv := readPV(t, "pv-skip-pvc")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || !trash.IsManaged(pv.Labels) {
				return fmt.Errorf("pv-skip-pvc not re-protected")
			}
			return nil
		})

		// Re-skipping and deleting the PVC keeps the PV unmanaged (Delete) and out of trash.
		pvc = readPVC(t, "ns-plain", "skip-pvc")
		patch = client.MergeFrom(pvc.DeepCopy())
		pvc.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
		if err := k8sClient.Patch(suiteCtx, pvc, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv := readPV(t, "pv-skip-pvc")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || trash.IsManaged(pv.Labels) {
				return fmt.Errorf("pv-skip-pvc not unmanaged before delete")
			}
			return nil
		})

		forceDeletePVCAndReleasePV(t, "ns-plain", "skip-pvc", "pv-skip-pvc")
		consistently(t, 1200*time.Millisecond, func() error {
			pv := readPV(t, "pv-skip-pvc")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete ||
				trash.IsManaged(pv.Labels) || trash.IsTrashed(pv.Labels) {
				return fmt.Errorf("deleted skip-pvc was re-protected: policy=%s labels=%v", pv.Spec.PersistentVolumeReclaimPolicy, pv.Labels)
			}
			return nil
		})

		// Opt out at the Namespace level and verify toggle back restores protection.
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-skip"}}
		if err := k8sClient.Create(suiteCtx, ns); err != nil {
			t.Fatal(err)
		}
		createBoundPair(t, "ns-skip", "ns-pvc", "pv-skip-ns", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-skip-ns")

		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: "ns-skip"}, ns); err != nil {
			t.Fatal(err)
		}
		nsPatch := client.MergeFrom(ns.DeepCopy())
		ns.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
		if err := k8sClient.Patch(suiteCtx, ns, nsPatch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv := readPV(t, "pv-skip-ns")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || trash.IsManaged(pv.Labels) {
				return fmt.Errorf("pv-skip-ns not unmanaged")
			}
			return nil
		})

		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: "ns-skip"}, ns); err != nil {
			t.Fatal(err)
		}
		nsPatch = client.MergeFrom(ns.DeepCopy())
		delete(ns.Labels, trash.LabelTrash)
		if err := k8sClient.Patch(suiteCtx, ns, nsPatch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv := readPV(t, "pv-skip-ns")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || !trash.IsManaged(pv.Labels) {
				return fmt.Errorf("pv-skip-ns not re-protected")
			}
			return nil
		})
	})

	t.Run("ignores PVCs labeled with trash=true without deleting or migrating them", func(t *testing.T) {
		pending := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "trash-label-pending",
				Namespace: "ns-plain",
				Labels:    map[string]string{trash.LabelTrash: trash.ValueTrue},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		if err := k8sClient.Create(suiteCtx, pending); err != nil {
			t.Fatal(err)
		}

		createBoundPair(t, "ns-custom", "trash-label-bound", "pv-trash-label-bound", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-trash-label-bound")

		pvc := readPVC(t, "ns-custom", "trash-label-bound")
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Labels = map[string]string{trash.LabelTrash: trash.ValueTrue}
		pvc.Annotations = map[string]string{trash.AnnotationExpireAt: time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)}
		if err := k8sClient.Patch(suiteCtx, pvc, patch); err != nil {
			t.Fatal(err)
		}

		consistently(t, 1200*time.Millisecond, func() error {
			if !readPVC(t, "ns-plain", "trash-label-pending").DeletionTimestamp.IsZero() {
				return fmt.Errorf("pending PVC was deleted")
			}
			if !readPVC(t, "ns-custom", "trash-label-bound").DeletionTimestamp.IsZero() {
				return fmt.Errorf("bound PVC was deleted")
			}
			pv := readPV(t, "pv-trash-label-bound")
			if !trash.IsManaged(pv.Labels) || pv.Annotations[trash.AnnotationExpireAt] != "" {
				return fmt.Errorf("bound PV unexpectedly modified")
			}
			return nil
		})
	})
}

func TestEnvIntakeAndOneShotView(t *testing.T) {
	requireEnvTest(t)

	t.Run("creates TrashedVolume once with namespace retention and enforces CEL immutability", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-custom", "once-pvc", "pv-once", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-once")
		forceDeletePVCAndReleasePV(t, "ns-custom", "once-pvc", "pv-once")

		tvName := trash.TrashedVolumeName("once-pvc", pvc.UID)
		eventually(t, func() error {
			pv := readPV(t, "pv-once")
			if !trash.IsTrashed(pv.Labels) || pv.Annotations[trash.AnnotationTrashedVolume] != tvName {
				return fmt.Errorf("pv-once not trashed yet")
			}
			exp, ok := trash.ExpireAtFrom(pv.Annotations)
			if !ok || !withinDelta(exp, time.Now().Add(time.Hour), 5*time.Minute) {
				return fmt.Errorf("unexpected expireAt %v (ok=%v)", exp, ok)
			}
			tv := &voltrashv1alpha1.TrashedVolume{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, tv); err != nil {
				return err
			}
			if pv.Annotations[trash.AnnotationTrashedVolumeUID] != string(tv.UID) ||
				tv.Spec.ClaimName != "once-pvc" ||
				tv.Spec.VolumeName != "pv-once" ||
				tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed ||
				tv.Status.ObservedGeneration != tv.Generation ||
				tv.Status.ExpireAt == nil || !tv.Status.ExpireAt.Time.Equal(exp) {
				return fmt.Errorf("tv status not synced yet: %+v", tv.Status)
			}
			readyCond := apimeta.FindStatusCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeReady)
			if readyCond == nil || readyCond.Status != metav1.ConditionTrue {
				return fmt.Errorf("Ready condition not True yet")
			}
			return nil
		})

		// Validate CEL immutability and restoreClaimName pattern on the CRD.
		tv := readTV(t, "ns-custom", tvName)
		badClaim := tv.DeepCopy()
		badClaim.Spec.ClaimName = "tampered"
		if err := k8sClient.Update(suiteCtx, badClaim); err == nil {
			t.Fatal("expected CEL error on claimName mutation")
		}

		badVolume := tv.DeepCopy()
		badVolume.Spec.VolumeName = "pv-other"
		if err := k8sClient.Update(suiteCtx, badVolume); err == nil {
			t.Fatal("expected CEL error on volumeName mutation")
		}

		badRestoreName := tv.DeepCopy()
		badRestoreName.Spec.RestoreClaimName = "INVALID_NAME"
		if err := k8sClient.Update(suiteCtx, badRestoreName); err == nil {
			t.Fatal("expected CEL error on invalid restoreClaimName")
		}

		badVolumeMode := tv.DeepCopy()
		badVolumeMode.Name = "bad-volume-mode"
		badVolumeMode.ResourceVersion = ""
		badVolumeMode.Spec.VolumeMode = corev1.PersistentVolumeMode("BogusMode")
		if err := k8sClient.Create(suiteCtx, badVolumeMode); err == nil {
			t.Fatal("expected CEL error on invalid volumeMode")
		}

		// Deleting the TrashedVolume must NOT cause it to be recreated.
		if err := k8sClient.Delete(suiteCtx, readTV(t, "ns-custom", tvName)); err != nil {
			t.Fatal(err)
		}
		consistently(t, 1200*time.Millisecond, func() error {
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("expected NotFound, got %v", err)
			}
			return nil
		})
	})

	t.Run("does not create TrashedVolume for missing namespace even if recreated later", func(t *testing.T) {
		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pv-ghost-ns",
				Labels:      map[string]string{trash.LabelManaged: trash.ValueTrue},
				Annotations: map[string]string{trash.AnnotationOriginalReclaimPolicy: "Delete"},
			},
			Spec: corev1.PersistentVolumeSpec{
				Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				StorageClassName:              "standard",
				ClaimRef: &corev1.ObjectReference{
					APIVersion: "v1",
					Kind:       "PersistentVolumeClaim",
					Namespace:  "ns-reborn",
					Name:       "secret-data",
					UID:        "deadbeef-1234-5678-90ab-cdef12345678",
				},
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/pv-ghost-ns"},
				},
			},
		}
		if err := k8sClient.Create(suiteCtx, pv); err != nil {
			t.Fatal(err)
		}
		pv.Status.Phase = corev1.VolumeReleased
		if err := k8sClient.Status().Update(suiteCtx, pv); err != nil {
			t.Fatal(err)
		}

		tvName := trash.TrashedVolumeName("secret-data", "deadbeef-1234-5678-90ab-cdef12345678")
		eventually(t, func() error {
			cur := readPV(t, "pv-ghost-ns")
			if !trash.IsTrashed(cur.Labels) || cur.Annotations[trash.AnnotationTrashedVolume] != tvName {
				return fmt.Errorf("pv-ghost-ns not trashed yet")
			}
			exp, ok := trash.ExpireAtFrom(cur.Annotations)
			if !ok || !withinDelta(exp, time.Now().Add(24*time.Hour), 5*time.Minute) {
				return fmt.Errorf("unexpected expireAt %v", exp)
			}
			return nil
		})

		if err := k8sClient.Create(suiteCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-reborn"}}); err != nil {
			t.Fatal(err)
		}
		cur := readPV(t, "pv-ghost-ns")
		cur.Annotations["test/nudge"] = "1"
		if err := k8sClient.Update(suiteCtx, cur); err != nil {
			t.Fatal(err)
		}
		consistently(t, 1200*time.Millisecond, func() error {
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-reborn", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("expected NotFound, got %v", err)
			}
			return nil
		})
	})

	t.Run("honors day-unit namespace retention annotation", func(t *testing.T) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:        "ns-days",
			Annotations: map[string]string{trash.AnnotationRetention: "2d", "unrelated.example.com/big": "ignored"},
		}}
		if err := k8sClient.Create(suiteCtx, ns); err != nil {
			t.Fatal(err)
		}
		createBoundPair(t, "ns-days", "days-pvc", "pv-days", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-days")
		forceDeletePVCAndReleasePV(t, "ns-days", "days-pvc", "pv-days")

		eventually(t, func() error {
			pv := readPV(t, "pv-days")
			if !trash.IsTrashed(pv.Labels) {
				return fmt.Errorf("pv-days not trashed")
			}
			exp, ok := trash.ExpireAtFrom(pv.Annotations)
			if !ok || !withinDelta(exp, time.Now().Add(48*time.Hour), 5*time.Minute) {
				return fmt.Errorf("unexpected expireAt %v", exp)
			}
			return nil
		})
	})
}

func TestEnvRestoration(t *testing.T) {
	requireEnvTest(t)

	t.Run("restores to original claim name binding directly to new PVC UID and keeps Retain", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-plain", "restore-orig", "pv-restore-orig", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-restore-orig")
		forceDeletePVCAndReleasePV(t, "ns-plain", "restore-orig", "pv-restore-orig")

		tvName := trash.TrashedVolumeName("restore-orig", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})

		tv := readTV(t, "ns-plain", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}

		// CEL prevents reverting restore back to false.
		revert := readTV(t, "ns-plain", tvName)
		revert.Spec.Restore = false
		if err := k8sClient.Update(suiteCtx, revert); err == nil {
			t.Fatal("expected CEL error reverting restore")
		}

		// PVC recreated FIRST, then PV ClaimRef points directly to restored PVC UID (never empty UID).
		eventually(t, func() error {
			restored := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: "restore-orig"}, restored); err != nil {
				return err
			}
			if restored.Spec.VolumeName != "pv-restore-orig" || restored.Annotations[trash.AnnotationRestoredFrom] != tvName {
				return fmt.Errorf("unexpected restored PVC: %+v", restored)
			}
			pv := readPV(t, "pv-restore-orig")
			if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != "ns-plain" ||
				pv.Spec.ClaimRef.Name != "restore-orig" || pv.Spec.ClaimRef.UID != restored.UID {
				return fmt.Errorf("ClaimRef not aligned to restored UID %s: %+v", restored.UID, pv.Spec.ClaimRef)
			}
			return nil
		})

		simulatePVBind(t, "ns-plain", "restore-orig", "pv-restore-orig")

		eventually(t, func() error {
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); !apierrors.IsNotFound(err) {
				return fmt.Errorf("expected TV deleted, got %v", err)
			}
			pv := readPV(t, "pv-restore-orig")
			if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
				!trash.IsManaged(pv.Labels) || trash.IsTrashed(pv.Labels) ||
				pv.Annotations[trash.AnnotationTrashedAt] != "" ||
				pv.Annotations[trash.AnnotationExpireAt] != "" ||
				pv.Annotations[trash.AnnotationTrashedVolume] != "" {
				return fmt.Errorf("pv-restore-orig not cleaned after finishRestore: labels=%v ann=%v", pv.Labels, pv.Annotations)
			}
			return nil
		})
	})

	t.Run("emits RestoreConflict on collision and realigns claimRef when restoreClaimName changes", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-custom", "conflict-pvc", "pv-conflict", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-conflict")
		forceDeletePVCAndReleasePV(t, "ns-custom", "conflict-pvc", "pv-conflict")

		tvName := trash.TrashedVolumeName("conflict-pvc", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})

		occupant := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "conflict-pvc", Namespace: "ns-custom"},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		if err := k8sClient.Create(suiteCtx, occupant); err != nil {
			t.Fatal(err)
		}

		tv := readTV(t, "ns-custom", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}

		eventually(t, func() error {
			evList := &eventsv1.EventList{}
			if err := k8sClient.List(suiteCtx, evList, client.InNamespace("ns-custom")); err != nil {
				return err
			}
			found := false
			for i := range evList.Items {
				if evList.Items[i].Regarding.Name == tvName && evList.Items[i].Reason == eventReasonRestoreConflict {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("RestoreConflict event not found yet")
			}
			if readPV(t, "pv-conflict").Spec.ClaimRef.UID == "" {
				return fmt.Errorf("ClaimRef.UID should remain locked")
			}
			return nil
		})

		// Redirect restoration to a new claim name.
		tv = readTV(t, "ns-custom", tvName)
		patch = client.MergeFrom(tv.DeepCopy())
		tv.Spec.RestoreClaimName = "conflict-pvc-v1"
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			restored := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: "conflict-pvc-v1"}, restored); err != nil {
				return err
			}
			pv := readPV(t, "pv-conflict")
			if pv.Spec.ClaimRef.Name != "conflict-pvc-v1" || pv.Spec.ClaimRef.UID != restored.UID || restored.Spec.VolumeName != "pv-conflict" {
				return fmt.Errorf("v1 restore not aligned yet")
			}
			return nil
		})

		// Rename restoreClaimName again before bind; old v1 PVC is cleaned up.
		tv = readTV(t, "ns-custom", tvName)
		patch = client.MergeFrom(tv.DeepCopy())
		tv.Spec.RestoreClaimName = "conflict-pvc-v2"
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			restored := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: "conflict-pvc-v2"}, restored); err != nil {
				return err
			}
			cur := readPV(t, "pv-conflict")
			if cur.Spec.ClaimRef.Name != "conflict-pvc-v2" || cur.Spec.ClaimRef.UID != restored.UID {
				return fmt.Errorf("v2 restore not aligned yet")
			}
			stale := &corev1.PersistentVolumeClaim{}
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: "conflict-pvc-v1"}, stale)
			if !apierrors.IsNotFound(err) && (err != nil || stale.DeletionTimestamp.IsZero()) {
				return fmt.Errorf("stale v1 PVC not deleted yet")
			}
			return nil
		})

		simulatePVBind(t, "ns-custom", "conflict-pvc-v2", "pv-conflict")
		eventually(t, func() error {
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("TV still exists: %v", err)
			}
			return nil
		})
	})

	t.Run("auto-resumes after conflicting PVC deleted and preserves unrelated PV metadata", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-plain", "auto-resume", "pv-auto-resume", corev1.PersistentVolumeReclaimDelete)
		pv := readPV(t, "pv-auto-resume")
		pvPatch := client.MergeFrom(pv.DeepCopy())
		if pv.Labels == nil {
			pv.Labels = map[string]string{}
		}
		if pv.Annotations == nil {
			pv.Annotations = map[string]string{}
		}
		pv.Labels["custom.example.com/tier"] = "gold"
		pv.Annotations["custom.example.com/owner"] = "team-a"
		if err := k8sClient.Patch(suiteCtx, pv, pvPatch); err != nil {
			t.Fatal(err)
		}

		eventually(t, func() error {
			cur := readPV(t, "pv-auto-resume")
			if !trash.IsManaged(cur.Labels) || cur.Labels["custom.example.com/tier"] != "gold" || cur.Annotations["custom.example.com/owner"] != "team-a" {
				return fmt.Errorf("pv-auto-resume not protected cleanly")
			}
			return nil
		})

		forceDeletePVCAndReleasePV(t, "ns-plain", "auto-resume", "pv-auto-resume")
		tvName := trash.TrashedVolumeName("auto-resume", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})

		occupant := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "auto-resume", Namespace: "ns-plain"},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		if err := k8sClient.Create(suiteCtx, occupant); err != nil {
			t.Fatal(err)
		}

		tv := readTV(t, "ns-plain", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}

		consistently(t, 1000*time.Millisecond, func() error {
			if readPV(t, "pv-auto-resume").Spec.ClaimRef.UID == "" {
				return fmt.Errorf("ClaimRef.UID unexpectedly cleared")
			}
			return nil
		})

		deletePVCCompletely(t, "ns-plain", "auto-resume")

		eventually(t, func() error {
			restored := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: "auto-resume"}, restored); err != nil {
				return err
			}
			if restored.Spec.VolumeName != "pv-auto-resume" || restored.Annotations[trash.AnnotationRestoredFrom] != tvName {
				return fmt.Errorf("restored PVC mismatch")
			}
			curPV := readPV(t, "pv-auto-resume")
			if curPV.Labels["custom.example.com/tier"] != "gold" || curPV.Annotations["custom.example.com/owner"] != "team-a" {
				return fmt.Errorf("unrelated PV metadata lost")
			}
			return nil
		})
	})

	t.Run("unmanages restored PV when namespace became trash=skip while trashed", func(t *testing.T) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-restore-skip"}}
		if err := k8sClient.Create(suiteCtx, ns); err != nil {
			t.Fatal(err)
		}
		pvc := createBoundPair(t, "ns-restore-skip", "rs-pvc", "pv-rs", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-rs")
		forceDeletePVCAndReleasePV(t, "ns-restore-skip", "rs-pvc", "pv-rs")

		tvName := trash.TrashedVolumeName("rs-pvc", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-restore-skip", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})

		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: "ns-restore-skip"}, ns); err != nil {
			t.Fatal(err)
		}
		nsPatch := client.MergeFrom(ns.DeepCopy())
		ns.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
		if err := k8sClient.Patch(suiteCtx, ns, nsPatch); err != nil {
			t.Fatal(err)
		}

		tv := readTV(t, "ns-restore-skip", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-restore-skip", Name: "rs-pvc"}, &corev1.PersistentVolumeClaim{})
		})

		simulatePVBind(t, "ns-restore-skip", "rs-pvc", "pv-rs")

		eventually(t, func() error {
			cur := readPV(t, "pv-rs")
			if trash.IsTrashed(cur.Labels) || trash.IsManaged(cur.Labels) || cur.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
				return fmt.Errorf("pv-rs not unmanaged after restore: policy=%s labels=%v", cur.Spec.PersistentVolumeReclaimPolicy, cur.Labels)
			}
			return nil
		})
	})
}

func TestEnvExpiryAndSafety(t *testing.T) {
	requireEnvTest(t)

	t.Run("reverts expired Released PVs back to Delete and deletes TrashedVolume", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-custom", "expire-pvc", "pv-expire", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-expire")

		pv := readPV(t, "pv-expire")
		pv.Annotations[trash.AnnotationExpireAt] = time.Now().UTC().Add(time.Second).Format(time.RFC3339)
		if err := k8sClient.Update(suiteCtx, pv); err != nil {
			t.Fatal(err)
		}

		forceDeletePVCAndReleasePV(t, "ns-custom", "expire-pvc", "pv-expire")
		tvName := trash.TrashedVolumeName("expire-pvc", pvc.UID)
		eventually(t, func() error {
			cur := readPV(t, "pv-expire")
			if cur.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete ||
				trash.IsManaged(cur.Labels) || trash.IsTrashed(cur.Labels) ||
				cur.Annotations[trash.AnnotationOriginalReclaimPolicy] != "" ||
				cur.Annotations[trash.AnnotationExpireAt] != "" ||
				cur.Annotations[trash.AnnotationTrashedVolume] != "" {
				return fmt.Errorf("pv-expire not expired yet: policy=%s labels=%v", cur.Spec.PersistentVolumeReclaimPolicy, cur.Labels)
			}
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("TV still exists: %v", err)
			}
			return nil
		})
	})

	t.Run("does not expire a volume whose TrashedVolume has restore=true", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-custom", "restoring-pvc", "pv-restoring", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-restoring")
		forceDeletePVCAndReleasePV(t, "ns-custom", "restoring-pvc", "pv-restoring")

		tvName := trash.TrashedVolumeName("restoring-pvc", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})

		occupant := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "restoring-pvc", Namespace: "ns-custom"},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		if err := k8sClient.Create(suiteCtx, occupant); err != nil {
			t.Fatal(err)
		}

		tv := readTV(t, "ns-custom", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}

		pv := readPV(t, "pv-restoring")
		pv.Annotations[trash.AnnotationExpireAt] = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
		if err := k8sClient.Update(suiteCtx, pv); err != nil {
			t.Fatal(err)
		}

		consistently(t, 1200*time.Millisecond, func() error {
			cur := readPV(t, "pv-restoring")
			if cur.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || !trash.IsTrashed(cur.Labels) {
				return fmt.Errorf("restoring PV expired unexpectedly")
			}
			return nil
		})
	})

	t.Run("does not create TrashedVolume in recreated namespace with same name", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-plain", "reborn-pvc", "pv-reborn", corev1.PersistentVolumeReclaimDelete)
		eventually(t, func() error {
			pv := readPV(t, "pv-reborn")
			if !trash.IsManaged(pv.Labels) || pv.Annotations[trash.AnnotationNamespaceUID] == "" {
				return fmt.Errorf("pv-reborn not protected")
			}
			return nil
		})

		pv := readPV(t, "pv-reborn")
		pv.Annotations[trash.AnnotationNamespaceUID] = "old-namespace-uid"
		if err := k8sClient.Update(suiteCtx, pv); err != nil {
			t.Fatal(err)
		}
		forceDeletePVCAndReleasePV(t, "ns-plain", "reborn-pvc", "pv-reborn")

		tvName := trash.TrashedVolumeName("reborn-pvc", pvc.UID)
		eventually(t, func() error {
			cur := readPV(t, "pv-reborn")
			if !trash.IsTrashed(cur.Labels) || cur.Annotations[trash.AnnotationTrashedVolume] != tvName {
				return fmt.Errorf("pv-reborn not trashed")
			}
			return nil
		})
		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected TV NotFound for recreated namespace, got %v", err)
		}
	})

	t.Run("releases a PV reserved for restore whose TrashedVolume disappeared", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-plain", "abandon-pvc", "pv-abandon", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-abandon")
		forceDeletePVCAndReleasePV(t, "ns-plain", "abandon-pvc", "pv-abandon")

		tvName := trash.TrashedVolumeName("abandon-pvc", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})
		tv := readTV(t, "ns-plain", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}

		// Wait until restored PVC is created and PV ClaimRef points to new PVC UID.
		var newPVCUID types.UID
		eventually(t, func() error {
			restored := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: "abandon-pvc"}, restored); err != nil {
				return err
			}
			cur := readPV(t, "pv-abandon")
			if cur.Spec.ClaimRef.UID != restored.UID {
				return fmt.Errorf("ClaimRef UID %q != restored UID %q", cur.Spec.ClaimRef.UID, restored.UID)
			}
			newPVCUID = restored.UID
			return nil
		})
		if newPVCUID == pvc.UID {
			t.Fatal("expected distinct UID for recreated PVC")
		}

		// Delete TrashedVolume before bind -> PV must relock back to original pvc.UID!
		if err := k8sClient.Delete(suiteCtx, readTV(t, "ns-plain", tvName)); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			if got := readPV(t, "pv-abandon").Spec.ClaimRef.UID; got != pvc.UID {
				return fmt.Errorf("ClaimRef.UID = %q, want %q", got, pvc.UID)
			}
			return nil
		})
	})
}

func TestEnvPurgeExtendAndFeatures(t *testing.T) {
	requireEnvTest(t)

	t.Run("enforces CEL rules on purge and immediately reclaims PV when spec.purge=true", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-plain", "purge-pvc", "pv-purge", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-purge")
		forceDeletePVCAndReleasePV(t, "ns-plain", "purge-pvc", "pv-purge")

		tvName := trash.TrashedVolumeName("purge-pvc", pvc.UID)
		eventually(t, func() error {
			tv := &voltrashv1alpha1.TrashedVolume{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, tv); err != nil {
				return err
			}
			if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed {
				return fmt.Errorf("phase=%s", tv.Status.Phase)
			}
			return nil
		})

		// CEL rejects setting both restore=true and purge=true simultaneously.
		both := readTV(t, "ns-plain", tvName)
		both.Spec.Restore = true
		both.Spec.Purge = true
		if err := k8sClient.Update(suiteCtx, both); err == nil {
			t.Fatal("expected CEL error on restore+purge")
		}

		// CEL prevents clearing purge once set.
		now := metav1.Now()
		celTV := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-purge-check", Namespace: "ns-plain"},
			Spec: voltrashv1alpha1.TrashedVolumeSpec{
				ClaimName:   "cel-claim",
				VolumeName:  "pv-nonexistent",
				Capacity:    resource.MustParse("1Gi"),
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				TrashedAt:   now,
				ExpireAt:    metav1.NewTime(now.Add(time.Hour)),
				Purge:       true,
			},
		}
		if err := k8sClient.Create(suiteCtx, celTV); err != nil {
			t.Fatal(err)
		}
		celTV.Spec.Purge = false
		if err := k8sClient.Update(suiteCtx, celTV); err == nil {
			t.Fatal("expected CEL error clearing purge")
		}
		if err := k8sClient.Delete(suiteCtx, celTV); err != nil {
			t.Fatal(err)
		}

		tv := readTV(t, "ns-plain", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Purge = true
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			cur := readPV(t, "pv-purge")
			if cur.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete ||
				trash.IsManaged(cur.Labels) || trash.IsTrashed(cur.Labels) ||
				cur.Annotations[trash.AnnotationExpireAt] != "" || cur.Annotations[trash.AnnotationTrashedVolume] != "" {
				return fmt.Errorf("pv-purge not reclaimed yet")
			}
			err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("TV still exists: %v", err)
			}
			return nil
		})
	})

	t.Run("extends retention within maxRetention, rejects over-limit, and syncs admin PV expire-at", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-custom", "extend-pvc", "pv-extend", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-extend")
		forceDeletePVCAndReleasePV(t, "ns-custom", "extend-pvc", "pv-extend")

		tvName := trash.TrashedVolumeName("extend-pvc", pvc.UID)
		var initialTV *voltrashv1alpha1.TrashedVolume
		eventually(t, func() error {
			tv := &voltrashv1alpha1.TrashedVolume{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, tv); err != nil {
				return err
			}
			if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed || tv.Status.ExpireAt == nil {
				return fmt.Errorf("status not synced")
			}
			initialTV = tv.DeepCopy()
			return nil
		})

		// CEL rejects extendUntil <= spec.expireAt.
		badExtend := initialTV.DeepCopy()
		earlier := metav1.NewTime(initialTV.Spec.ExpireAt.Add(-10 * time.Minute))
		badExtend.Spec.ExtendUntil = &earlier
		if err := k8sClient.Update(suiteCtx, badExtend); err == nil {
			t.Fatal("expected CEL error for earlier extendUntil")
		}

		equalExtend := initialTV.DeepCopy()
		same := initialTV.Spec.ExpireAt
		equalExtend.Spec.ExtendUntil = &same
		if err := k8sClient.Update(suiteCtx, equalExtend); err == nil {
			t.Fatal("expected CEL error for equal extendUntil")
		}

		// Exceeding maxRetention (72h) rejected.
		tooFar := metav1.NewTime(initialTV.Spec.TrashedAt.Add(200 * time.Hour).UTC().Truncate(time.Second))
		tv := readTV(t, "ns-custom", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.ExtendUntil = &tooFar
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			curTV := readTV(t, "ns-custom", tvName)
			cond := apimeta.FindStatusCondition(curTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
			if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != eventReasonExtendRejected ||
				!strings.Contains(curTV.Status.Message, "exceeds maximum retention deadline") {
				return fmt.Errorf("ExtendRejected not reflected yet: %+v", curTV.Status)
			}
			exp, ok := trash.ExpireAtFrom(readPV(t, "pv-extend").Annotations)
			if !ok || !exp.Equal(initialTV.Spec.ExpireAt.Time) {
				return fmt.Errorf("PV expire-at changed unexpectedly")
			}
			return nil
		})

		// Valid deadline (48h) succeeds.
		validTarget := initialTV.Spec.TrashedAt.Add(48 * time.Hour).UTC().Truncate(time.Second)
		validTime := metav1.NewTime(validTarget)
		tv = readTV(t, "ns-custom", tvName)
		patch = client.MergeFrom(tv.DeepCopy())
		tv.Spec.ExtendUntil = &validTime
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			exp, ok := trash.ExpireAtFrom(readPV(t, "pv-extend").Annotations)
			if !ok || !exp.Equal(validTarget) {
				return fmt.Errorf("PV expire-at = %v, want %v", exp, validTarget)
			}
			curTV := readTV(t, "ns-custom", tvName)
			if curTV.Status.ExpireAt == nil || !curTV.Status.ExpireAt.Time.Equal(validTarget) || curTV.Status.Message != "" {
				return fmt.Errorf("TV status not updated: %+v", curTV.Status)
			}
			cond := apimeta.FindStatusCondition(curTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != eventReasonRetentionExtended {
				return fmt.Errorf("RetentionExtended condition not True")
			}
			return nil
		})

		// Admin directly extending PV expire-at syncs to TrashedVolume status.expireAt.
		adminTarget := initialTV.Spec.TrashedAt.Add(96 * time.Hour).UTC().Truncate(time.Second)
		pv := readPV(t, "pv-extend")
		pvPatch := client.MergeFrom(pv.DeepCopy())
		pv.Annotations[trash.AnnotationExpireAt] = adminTarget.Format(time.RFC3339)
		if err := k8sClient.Patch(suiteCtx, pv, pvPatch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			curTV := readTV(t, "ns-custom", tvName)
			if curTV.Status.ExpireAt == nil || !curTV.Status.ExpireAt.Time.Equal(adminTarget) {
				return fmt.Errorf("status.expireAt not synced to %v", adminTarget)
			}
			return nil
		})
	})

	t.Run("emits InvalidRetention Warning event on malformed Namespace annotation", func(t *testing.T) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:        "ns-bad-retention",
			Annotations: map[string]string{trash.AnnotationRetention: "7days"},
		}}
		if err := k8sClient.Create(suiteCtx, ns); err != nil {
			t.Fatal(err)
		}
		createBoundPair(t, "ns-bad-retention", "bad-ret-pvc", "pv-bad-ret", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-bad-ret")
		forceDeletePVCAndReleasePV(t, "ns-bad-retention", "bad-ret-pvc", "pv-bad-ret")

		eventually(t, func() error {
			pv := readPV(t, "pv-bad-ret")
			if !trash.IsTrashed(pv.Labels) {
				return fmt.Errorf("not trashed yet")
			}
			exp, ok := trash.ExpireAtFrom(pv.Annotations)
			if !ok || !withinDelta(exp, time.Now().Add(testDefaultRetention), 5*time.Minute) {
				return fmt.Errorf("unexpected expireAt %v", exp)
			}
			evList := &eventsv1.EventList{}
			if err := k8sClient.List(suiteCtx, evList); err != nil {
				return err
			}
			for i := range evList.Items {
				e := &evList.Items[i]
				if e.Regarding.Kind == "Namespace" && e.Regarding.Name == "ns-bad-retention" && e.Reason == eventReasonInvalidRetention {
					return nil
				}
			}
			return fmt.Errorf("InvalidRetention event not found yet")
		})
	})

	t.Run("unmanages and re-protects on StorageClass trash=skip toggle", func(t *testing.T) {
		sc := &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: "sc-toggle"},
			Provisioner: "csi.example.com",
		}
		if err := k8sClient.Create(suiteCtx, sc); err != nil {
			t.Fatal(err)
		}
		createBoundPairWithSC(t, "ns-plain", "sc-toggle-pvc", "pv-sc-toggle", "sc-toggle", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-sc-toggle")

		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: "sc-toggle"}, sc); err != nil {
			t.Fatal(err)
		}
		scPatch := client.MergeFrom(sc.DeepCopy())
		sc.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
		if err := k8sClient.Patch(suiteCtx, sc, scPatch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv := readPV(t, "pv-sc-toggle")
			if trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
				return fmt.Errorf("pv-sc-toggle not unmanaged")
			}
			return nil
		})

		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: "sc-toggle"}, sc); err != nil {
			t.Fatal(err)
		}
		scPatch = client.MergeFrom(sc.DeepCopy())
		delete(sc.Labels, trash.LabelTrash)
		if err := k8sClient.Patch(suiteCtx, sc, scPatch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv := readPV(t, "pv-sc-toggle")
			if !trash.IsManaged(pv.Labels) || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return fmt.Errorf("pv-sc-toggle not re-protected")
			}
			return nil
		})
	})

	t.Run("resolves StorageClass retention, caps at maxRetention, attaches searchable labels", func(t *testing.T) {
		sc := &storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "sc-ret-capped",
				Annotations: map[string]string{trash.AnnotationRetention: "200h"},
			},
			Provisioner: "csi.example.com",
		}
		if err := k8sClient.Create(suiteCtx, sc); err != nil {
			t.Fatal(err)
		}
		pvc := createBoundPairWithSC(t, "ns-plain", "sc-ret-pvc", "pv-sc-ret", "sc-ret-capped", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-sc-ret")
		forceDeletePVCAndReleasePV(t, "ns-plain", "sc-ret-pvc", "pv-sc-ret")

		tvName := trash.TrashedVolumeName("sc-ret-pvc", pvc.UID)
		eventually(t, func() error {
			pv := readPV(t, "pv-sc-ret")
			if !trash.IsTrashed(pv.Labels) {
				return fmt.Errorf("not trashed yet")
			}
			exp, ok := trash.ExpireAtFrom(pv.Annotations)
			if !ok || !withinDelta(exp, time.Now().Add(testMaxRetention), 5*time.Minute) {
				return fmt.Errorf("unexpected expireAt %v", exp)
			}
			tvList := &voltrashv1alpha1.TrashedVolumeList{}
			if err := k8sClient.List(suiteCtx, tvList,
				client.InNamespace("ns-plain"),
				client.MatchingLabels{
					trash.LabelStorageClass: "sc-ret-capped",
					trash.LabelClaim:        "sc-ret-pvc",
					trash.LabelVolume:       "pv-sc-ret",
				}); err != nil {
				return err
			}
			if len(tvList.Items) != 1 || tvList.Items[0].Name != tvName {
				return fmt.Errorf("searchable label query returned %d items", len(tvList.Items))
			}
			evList := &eventsv1.EventList{}
			if err := k8sClient.List(suiteCtx, evList); err != nil {
				return err
			}
			for i := range evList.Items {
				e := &evList.Items[i]
				if e.Regarding.Kind == "StorageClass" && e.Regarding.Name == "sc-ret-capped" && e.Reason == eventReasonRetentionCapped {
					return nil
				}
			}
			return fmt.Errorf("RetentionCapped event not found")
		})
	})

	t.Run("enforces expanded CEL validation on restoreLabels/restoreAnnotations and applies via live APIReader", func(t *testing.T) {
		pvc := createBoundPair(t, "ns-plain", "meta-restore-pvc", "pv-meta-restore", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-meta-restore")
		forceDeletePVCAndReleasePV(t, "ns-plain", "meta-restore-pvc", "pv-meta-restore")

		tvName := trash.TrashedVolumeName("meta-restore-pvc", pvc.UID)
		eventually(t, func() error {
			return k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
		})

		for _, badPrefix := range []string{
			"voltrash.scclabs.dev/trash",
			"kubernetes.io/metadata.name",
			"k8s.io/foo",
			"storage.k8s.io/foo",
			"csi.storage.k8s.io/secret",
			"beta.kubernetes.io/os",
			"alpha.kubernetes.io/foo",
			"node.kubernetes.io/instance-type",
			"topology.kubernetes.io/zone",
			"pv.kubernetes.io/bind-completed",
			"volume.kubernetes.io/storage-provisioner",
			"volume.beta.kubernetes.io/storage-class",
		} {
			badLbl := readTV(t, "ns-plain", tvName)
			badLbl.Spec.RestoreLabels = map[string]string{badPrefix: "val"}
			if err := k8sClient.Update(suiteCtx, badLbl); err == nil {
				t.Fatalf("expected CEL error for restoreLabels key %q", badPrefix)
			}

			badAnn := readTV(t, "ns-plain", tvName)
			badAnn.Spec.RestoreAnnotations = map[string]string{badPrefix: "val"}
			if err := k8sClient.Update(suiteCtx, badAnn); err == nil {
				t.Fatalf("expected CEL error for restoreAnnotations key %q", badPrefix)
			}
		}

		tooMany := make(map[string]string, 33)
		for i := range 33 {
			tooMany[fmt.Sprintf("k-%d", i)] = "v"
		}
		badCount := readTV(t, "ns-plain", tvName)
		badCount.Spec.RestoreLabels = tooMany
		if err := k8sClient.Update(suiteCtx, badCount); err == nil {
			t.Fatal("expected CEL error for >32 restoreLabels")
		}

		badLblVal := readTV(t, "ns-plain", tvName)
		badLblVal.Spec.RestoreLabels = map[string]string{"team": strings.Repeat("a", 64)}
		if err := k8sClient.Update(suiteCtx, badLblVal); err == nil {
			t.Fatal("expected CEL error for >63 char label value")
		}

		badAnnVal := readTV(t, "ns-plain", tvName)
		badAnnVal.Spec.RestoreAnnotations = map[string]string{"note": strings.Repeat("b", 1025)}
		if err := k8sClient.Update(suiteCtx, badAnnVal); err == nil {
			t.Fatal("expected CEL error for >1024 char annotation value")
		}

		// Valid restoreLabels & restoreAnnotations succeed (even though cache strips them,
		// executeRestore reads live TV via APIReader before creating PVC).
		tv := readTV(t, "ns-plain", tvName)
		patch := client.MergeFrom(tv.DeepCopy())
		tv.Spec.Restore = true
		tv.Spec.RestoreLabels = map[string]string{
			"app.kubernetes.io/name": "mydb",
			"team":                   "core",
		}
		tv.Spec.RestoreAnnotations = map[string]string{
			"backup.example.com/tier": "gold",
		}
		if err := k8sClient.Patch(suiteCtx, tv, patch); err != nil {
			t.Fatal(err)
		}

		eventually(t, func() error {
			restored := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-plain", Name: "meta-restore-pvc"}, restored); err != nil {
				return err
			}
			if restored.Labels["app.kubernetes.io/name"] != "mydb" ||
				restored.Labels["team"] != "core" ||
				restored.Annotations["backup.example.com/tier"] != "gold" ||
				restored.Annotations[trash.AnnotationRestoredFrom] != tvName {
				return fmt.Errorf("restored PVC metadata mismatch: labels=%v ann=%v", restored.Labels, restored.Annotations)
			}
			return nil
		})
	})

	t.Run("honors Namespace allow-purge=false, live toggle to true, and per-Namespace quota skip", func(t *testing.T) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: "ns-policy",
			Annotations: map[string]string{
				trash.AnnotationAllowPurge:        "false",
				trash.AnnotationMaxTrashedVolumes: "1",
			},
		}}
		if err := k8sClient.Create(suiteCtx, ns); err != nil {
			t.Fatal(err)
		}

		pvc1 := createBoundPair(t, "ns-policy", "pol-pvc-1", "pv-pol-1", corev1.PersistentVolumeReclaimDelete)
		createBoundPair(t, "ns-policy", "pol-pvc-2", "pv-pol-2", corev1.PersistentVolumeReclaimDelete)
		waitManaged(t, "pv-pol-1")
		waitManaged(t, "pv-pol-2")

		// First PVC enters trash normally.
		forceDeletePVCAndReleasePV(t, "ns-policy", "pol-pvc-1", "pv-pol-1")
		tv1Name := trash.TrashedVolumeName("pol-pvc-1", pvc1.UID)
		eventually(t, func() error {
			tv := &voltrashv1alpha1.TrashedVolume{}
			if err := k8sClient.Get(suiteCtx, types.NamespacedName{Namespace: "ns-policy", Name: tv1Name}, tv); err != nil {
				return err
			}
			if tv.Status.Phase != voltrashv1alpha1.TrashedVolumePhaseTrashed {
				return fmt.Errorf("phase=%s", tv.Status.Phase)
			}
			return nil
		})

		// Setting spec.purge=true is blocked by Namespace allow-purge=false.
		tv1 := readTV(t, "ns-policy", tv1Name)
		patch := client.MergeFrom(tv1.DeepCopy())
		tv1.Spec.Purge = true
		if err := k8sClient.Patch(suiteCtx, tv1, patch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			curTV := readTV(t, "ns-policy", tv1Name)
			if curTV.Status.Phase != voltrashv1alpha1.TrashedVolumePhasePurgeDisabled ||
				readPV(t, "pv-pol-1").Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return fmt.Errorf("PurgeDisabled not set yet")
			}
			return nil
		})

		// Second PVC exceeds Namespace max-trashed-volumes=1 -> skipped & reclaimed to Delete.
		forceDeletePVCAndReleasePV(t, "ns-policy", "pol-pvc-2", "pv-pol-2")
		eventually(t, func() error {
			pv2 := readPV(t, "pv-pol-2")
			if pv2.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete ||
				trash.IsManaged(pv2.Labels) || trash.IsTrashed(pv2.Labels) {
				return fmt.Errorf("pv-pol-2 not reclaimed on quota skip")
			}
			return nil
		})

		// Removing allow-purge=false from Namespace immediately wakes TrashReconciler and completes purge!
		if err := k8sClient.Get(suiteCtx, types.NamespacedName{Name: "ns-policy"}, ns); err != nil {
			t.Fatal(err)
		}
		nsPatch := client.MergeFrom(ns.DeepCopy())
		delete(ns.Annotations, trash.AnnotationAllowPurge)
		if err := k8sClient.Patch(suiteCtx, ns, nsPatch); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() error {
			pv1 := readPV(t, "pv-pol-1")
			if pv1.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || trash.IsTrashed(pv1.Labels) {
				return fmt.Errorf("pv-pol-1 not purged after lifting allow-purge=false")
			}
			return nil
		})
	})

	t.Run("enforces RFC3339 timestamp comparison and UTF-8 byte limits in CRD CEL", func(t *testing.T) {
		baseTime := time.Date(2026, 12, 12, 20, 0, 0, 0, time.UTC)
		tv := &voltrashv1alpha1.TrashedVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cel-tz-utf8-test",
				Namespace: "ns-plain",
			},
			Spec: voltrashv1alpha1.TrashedVolumeSpec{
				ClaimName:   "cel-claim",
				VolumeName:  "pv-cel-nonexistent",
				Capacity:    resource.MustParse("1Gi"),
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				TrashedAt:   metav1.NewTime(baseTime.Add(-time.Hour)),
				ExpireAt:    metav1.NewTime(baseTime), // 2026-12-12T20:00:00Z
			},
		}
		if err := k8sClient.Create(suiteCtx, tv); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = k8sClient.Delete(suiteCtx, tv) }()

		// 1. Positive timezone offset representing an EARLIER instant (22:00+08:00 == 14:00Z < 20:00Z)
		// is lexicographically greater ("22" > "20") as string, so only timestamp() rejects it.
		if err := k8sClient.Patch(suiteCtx, tv, client.RawPatch(types.MergePatchType,
			[]byte(`{"spec":{"extendUntil":"2026-12-12T22:00:00+08:00"}}`))); err == nil {
			t.Fatal("expected CEL timestamp() to reject earlier instant with positive timezone offset")
		}

		// 2. Negative timezone offset representing a LATER instant (17:00-05:00 == 22:00Z > 20:00Z)
		// is lexicographically smaller ("17" < "20") as string, so only timestamp() accepts it.
		if err := k8sClient.Patch(suiteCtx, tv, client.RawPatch(types.MergePatchType,
			[]byte(`{"spec":{"extendUntil":"2026-12-12T17:00:00-05:00"}}`))); err != nil {
			t.Fatalf("expected CEL timestamp() to accept later instant with negative timezone offset, got %v", err)
		}

		// 3. 400 CJK characters == 400 runes (<= 1024) but 1200 UTF-8 bytes: both CEL and Go must accept,
		// while >1024 CJK characters must be rejected at admission by CEL.
		cjk400 := strings.Repeat("卷", 400)
		if err := k8sClient.Patch(suiteCtx, tv, client.RawPatch(types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"restoreAnnotations":{"example.com/note":%q}}}`, cjk400)))); err != nil {
			t.Fatalf("expected CEL to accept 400-rune CJK restoreAnnotations value, got %v", err)
		}
		if err := trash.ValidateRestoreAnnotations(map[string]string{"example.com/note": cjk400}); err != nil {
			t.Fatalf("expected Go ValidateRestoreAnnotations to match CEL on 400-rune CJK value, got %v", err)
		}
		cjk1025 := strings.Repeat("卷", 1025)
		if err := k8sClient.Patch(suiteCtx, tv, client.RawPatch(types.MergePatchType,
			[]byte(fmt.Sprintf(`{"spec":{"restoreAnnotations":{"example.com/note":%q}}}`, cjk1025)))); err == nil {
			t.Fatal("expected CEL size() to reject 1025-rune CJK restoreAnnotations value")
		}
	})
}
