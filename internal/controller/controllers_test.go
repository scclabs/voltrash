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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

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
	timeout  = 10 * time.Second
	interval = 200 * time.Millisecond
)

func createBoundPair(ns, claimName, pvName string, policy corev1.PersistentVolumeReclaimPolicy) *corev1.PersistentVolumeClaim {
	return createBoundPairWithSC(ns, claimName, pvName, "standard", policy)
}

func createBoundPairWithSC(ns, claimName, pvName, sc string, policy corev1.PersistentVolumeReclaimPolicy) *corev1.PersistentVolumeClaim {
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
	Expect(k8sClient.Create(ctx, pvc)).To(Succeed())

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
	Expect(k8sClient.Create(ctx, pv)).To(Succeed())

	pv.Status.Phase = corev1.VolumeBound
	Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())
	pvc.Status.Phase = corev1.ClaimBound
	Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())

	return readPVC(ns, claimName)
}

func readPVC(ns, name string) *corev1.PersistentVolumeClaim {
	pvc := &corev1.PersistentVolumeClaim{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, pvc)).To(Succeed())
	return pvc
}

func readPV(name string) *corev1.PersistentVolume {
	pv := &corev1.PersistentVolume{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, pv)).To(Succeed())
	return pv
}

func readTV(ns, name string) *voltrashv1alpha1.TrashedVolume {
	tv := &voltrashv1alpha1.TrashedVolume{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, tv)).To(Succeed())
	return tv
}

// forceDeletePVC simulates kube-controller-manager removing pvc-protection
// and releasing the bound PV after a PVC is deleted in envtest.
func forceDeletePVCAndReleasePV(ns, claimName, pvName string) {
	pvc := readPVC(ns, claimName)
	Expect(k8sClient.Delete(ctx, pvc)).To(Succeed())

	// Strip the apiserver-added pvc-protection finalizer so the claim disappears.
	Eventually(func() error {
		cur := &corev1.PersistentVolumeClaim{}
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: claimName}, cur)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(cur.Finalizers) > 0 {
			cur.Finalizers = nil
			if err := k8sClient.Update(ctx, cur); err != nil {
				return err
			}
		}
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: claimName}, cur)
	}, timeout, interval).Should(Satisfy(apierrors.IsNotFound))

	pv := readPV(pvName)
	pv.Status.Phase = corev1.VolumeReleased
	Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())
}

// simulatePVBind simulates kube-controller-manager binding an Available/Released
// PV to the recreated PVC.
func simulatePVBind(ns, claimName, pvName string) {
	pvc := readPVC(ns, claimName)
	pv := readPV(pvName)

	pv.Spec.ClaimRef = &corev1.ObjectReference{
		APIVersion: "v1",
		Kind:       "PersistentVolumeClaim",
		Namespace:  ns,
		Name:       claimName,
		UID:        pvc.UID,
	}
	Expect(k8sClient.Update(ctx, pv)).To(Succeed())

	pv = readPV(pvName)
	pv.Status.Phase = corev1.VolumeBound
	Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())

	pvc = readPVC(ns, claimName)
	pvc.Status.Phase = corev1.ClaimBound
	Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())
}

var _ = Describe("voltrash controllers", func() {
	Context("protection", func() {
		It("protects dynamically provisioned Bound PVs and leaves static Retain PVs untouched", func() {
			createBoundPair("ns-custom", "dyn-pvc", "pv-dyn", corev1.PersistentVolumeReclaimDelete)
			createBoundPair("ns-custom", "static-pvc", "pv-static", corev1.PersistentVolumeReclaimRetain)

			Eventually(func(g Gomega) {
				pv := readPV("pv-dyn")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(pv.Annotations).To(HaveKeyWithValue(trash.AnnotationOriginalReclaimPolicy, "Delete"))
			}, timeout, interval).Should(Succeed())

			Consistently(func(g Gomega) {
				pv := readPV("pv-static")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelManaged))
			}, 2*time.Second, interval).Should(Succeed())
		})

		It("unmanages PVs when PVC or Namespace has trash=skip and re-protects when removed", func() {
			createBoundPair("ns-plain", "skip-pvc", "pv-skip-pvc", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-skip-pvc").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			// Opt out on the PVC.
			pvc := readPVC("ns-plain", "skip-pvc")
			patch := client.MergeFrom(pvc.DeepCopy())
			pvc.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
			Expect(k8sClient.Patch(ctx, pvc, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-skip-pvc")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(pv.Annotations).NotTo(HaveKey(trash.AnnotationOriginalReclaimPolicy))
			}, timeout, interval).Should(Succeed())

			// Removing trash=skip on a live PVC re-protects its PV.
			pvc = readPVC("ns-plain", "skip-pvc")
			patch = client.MergeFrom(pvc.DeepCopy())
			delete(pvc.Labels, trash.LabelTrash)
			Expect(k8sClient.Patch(ctx, pvc, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-skip-pvc")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			// Re-skipping and deleting the PVC keeps the PV unmanaged (Delete) and out of trash.
			pvc = readPVC("ns-plain", "skip-pvc")
			patch = client.MergeFrom(pvc.DeepCopy())
			pvc.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
			Expect(k8sClient.Patch(ctx, pvc, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-skip-pvc")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelManaged))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-plain", "skip-pvc", "pv-skip-pvc")
			Consistently(func(g Gomega) {
				pv := readPV("pv-skip-pvc")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelTrash))
			}, 1500*time.Millisecond, interval).Should(Succeed())

			// Opt out at the Namespace level and verify toggle back restores protection.
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-skip"}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			createBoundPair("ns-skip", "ns-pvc", "pv-skip-ns", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-skip-ns").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "ns-skip"}, ns)).To(Succeed())
			nsPatch := client.MergeFrom(ns.DeepCopy())
			ns.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
			Expect(k8sClient.Patch(ctx, ns, nsPatch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-skip-ns")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelManaged))
			}, timeout, interval).Should(Succeed())

			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "ns-skip"}, ns)).To(Succeed())
			nsPatch = client.MergeFrom(ns.DeepCopy())
			delete(ns.Labels, trash.LabelTrash)
			Expect(k8sClient.Patch(ctx, ns, nsPatch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-skip-ns")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())
		})

		It("ignores PVCs labeled with trash=true without deleting or migrating them", func() {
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
			Expect(k8sClient.Create(ctx, pending)).To(Succeed())

			createBoundPair("ns-custom", "trash-label-bound", "pv-trash-label-bound", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-trash-label-bound").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			pvc := readPVC("ns-custom", "trash-label-bound")
			patch := client.MergeFrom(pvc.DeepCopy())
			pvc.Labels = map[string]string{trash.LabelTrash: trash.ValueTrue}
			pvc.Annotations = map[string]string{trash.AnnotationExpireAt: time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)}
			Expect(k8sClient.Patch(ctx, pvc, patch)).To(Succeed())

			Consistently(func(g Gomega) {
				pendingCur := readPVC("ns-plain", "trash-label-pending")
				g.Expect(pendingCur.DeletionTimestamp.IsZero()).To(BeTrue())

				boundCur := readPVC("ns-custom", "trash-label-bound")
				g.Expect(boundCur.DeletionTimestamp.IsZero()).To(BeTrue())

				pv := readPV("pv-trash-label-bound")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(pv.Annotations).NotTo(HaveKey(trash.AnnotationExpireAt))
			}, 2*time.Second, interval).Should(Succeed())
		})
	})

	Context("intake and one-shot TrashedVolume creation", func() {
		It("creates TrashedVolume once with namespace retention annotation and never recreates it", func() {
			pvc := createBoundPair("ns-custom", "once-pvc", "pv-once", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-once").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-custom", "once-pvc", "pv-once")

			tvName := trash.TrashedVolumeName("once-pvc", pvc.UID)
			Eventually(func(g Gomega) {
				pv := readPV("pv-once")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
				g.Expect(pv.Annotations).To(HaveKeyWithValue(trash.AnnotationTrashedVolume, tvName))
				exp, ok := trash.ExpireAtFrom(pv.Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("~", time.Now().Add(time.Hour), 5*time.Minute))

				tv := &voltrashv1alpha1.TrashedVolume{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, tv)).To(Succeed())
				g.Expect(pv.Annotations).To(HaveKeyWithValue(trash.AnnotationTrashedVolumeUID, string(tv.UID)))
				g.Expect(tv.Spec.ClaimName).To(Equal("once-pvc"))
				g.Expect(tv.Spec.VolumeName).To(Equal("pv-once"))
				g.Expect(tv.Spec.Restore).To(BeFalse())
				g.Expect(tv.Spec.Purge).To(BeFalse())
				g.Expect(tv.Status.Phase).To(Equal(voltrashv1alpha1.TrashedVolumePhaseTrashed))
				g.Expect(tv.Status.ObservedGeneration).To(Equal(tv.Generation))
				g.Expect(tv.Status.ExpireAt).NotTo(BeNil())
				g.Expect(tv.Status.ExpireAt.Time).To(BeTemporally("==", exp))
				readyCond := apimeta.FindStatusCondition(tv.Status.Conditions, voltrashv1alpha1.ConditionTypeReady)
				g.Expect(readyCond).NotTo(BeNil())
				g.Expect(readyCond.Status).To(Equal(metav1.ConditionTrue))
			}, timeout, interval).Should(Succeed())

			// Validate CEL immutability and restoreClaimName pattern on the CRD.
			tv := readTV("ns-custom", tvName)
			badClaim := tv.DeepCopy()
			badClaim.Spec.ClaimName = "tampered"
			Expect(k8sClient.Update(ctx, badClaim)).NotTo(Succeed())

			badVolume := tv.DeepCopy()
			badVolume.Spec.VolumeName = "pv-other"
			Expect(k8sClient.Update(ctx, badVolume)).NotTo(Succeed())

			badRestoreName := tv.DeepCopy()
			badRestoreName.Spec.RestoreClaimName = "INVALID_NAME"
			Expect(k8sClient.Update(ctx, badRestoreName)).NotTo(Succeed())

			badVolumeMode := tv.DeepCopy()
			badVolumeMode.Name = "bad-volume-mode"
			badVolumeMode.ResourceVersion = ""
			badVolumeMode.Spec.VolumeMode = corev1.PersistentVolumeMode("BogusMode")
			Expect(k8sClient.Create(ctx, badVolumeMode)).NotTo(Succeed())

			// Deleting the TrashedVolume must NOT cause it to be recreated.
			Expect(k8sClient.Delete(ctx, readTV("ns-custom", tvName))).To(Succeed())
			Consistently(func() bool {
				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
				return apierrors.IsNotFound(err)
			}, 2*time.Second, interval).Should(BeTrue())
		})

		It("does not create TrashedVolume for a missing namespace even if recreated later", func() {
			// Create a managed Released PV whose namespace does not exist yet.
			pv := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{
					Name: "pv-ghost-ns",
					Labels: map[string]string{
						trash.LabelManaged: trash.ValueTrue,
					},
					Annotations: map[string]string{
						trash.AnnotationOriginalReclaimPolicy: "Delete",
					},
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
			Expect(k8sClient.Create(ctx, pv)).To(Succeed())
			pv.Status.Phase = corev1.VolumeReleased
			Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())

			tvName := trash.TrashedVolumeName("secret-data", "deadbeef-1234-5678-90ab-cdef12345678")
			Eventually(func(g Gomega) {
				cur := readPV("pv-ghost-ns")
				g.Expect(cur.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
				g.Expect(cur.Annotations).To(HaveKeyWithValue(trash.AnnotationTrashedVolume, tvName))
				// Missing namespace falls back to default retention (24h).
				exp, ok := trash.ExpireAtFrom(cur.Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("~", time.Now().Add(24*time.Hour), 5*time.Minute))
			}, timeout, interval).Should(Succeed())

			// Now recreate the same namespace name; TV must still never be created.
			Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-reborn"}})).To(Succeed())
			// Trigger a PV update to force another reconcile pass.
			cur := readPV("pv-ghost-ns")
			cur.Annotations["test/nudge"] = "1"
			Expect(k8sClient.Update(ctx, cur)).To(Succeed())

			Consistently(func() bool {
				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-reborn", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
				return apierrors.IsNotFound(err)
			}, 2*time.Second, interval).Should(BeTrue())
		})

		It("honors day-unit namespace retention annotations in the informer cache", func() {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:        "ns-days",
				Annotations: map[string]string{trash.AnnotationRetention: "2d", "unrelated.example.com/big": "ignored"},
			}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())

			createBoundPair("ns-days", "days-pvc", "pv-days", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-days").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-days", "days-pvc", "pv-days")

			Eventually(func(g Gomega) {
				pv := readPV("pv-days")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
				exp, ok := trash.ExpireAtFrom(pv.Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("~", time.Now().Add(48*time.Hour), 5*time.Minute))
			}, timeout, interval).Should(Succeed())
		})
	})

	Context("restoration", func() {
		It("restores a volume to its original claim name and keeps PV managed with Retain", func() {
			pvc := createBoundPair("ns-plain", "restore-orig", "pv-restore-orig", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-restore-orig").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-plain", "restore-orig", "pv-restore-orig")

			tvName := trash.TrashedVolumeName("restore-orig", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())

			// Trigger restore.
			tv := readTV("ns-plain", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			// CEL prevents reverting restore back to false.
			revert := readTV("ns-plain", tvName)
			revert.Spec.Restore = false
			Expect(k8sClient.Update(ctx, revert)).NotTo(Succeed())

			// PV claimRef UID cleared and PVC recreated.
			Eventually(func(g Gomega) {
				pv := readPV("pv-restore-orig")
				g.Expect(pv.Spec.ClaimRef).NotTo(BeNil())
				g.Expect(pv.Spec.ClaimRef.Namespace).To(Equal("ns-plain"))
				g.Expect(pv.Spec.ClaimRef.Name).To(Equal("restore-orig"))
				g.Expect(pv.Spec.ClaimRef.UID).To(BeEmpty())

				restored := readPVC("ns-plain", "restore-orig")
				g.Expect(restored.Spec.VolumeName).To(Equal("pv-restore-orig"))
				g.Expect(restored.Annotations).To(HaveKeyWithValue(trash.AnnotationRestoredFrom, tvName))
			}, timeout, interval).Should(Succeed())

			// Simulate PV controller binding the recreated PVC.
			simulatePVBind("ns-plain", "restore-orig", "pv-restore-orig")

			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())

				pv := readPV("pv-restore-orig")
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelTrash))
				g.Expect(pv.Annotations).NotTo(HaveKey(trash.AnnotationTrashedAt))
				g.Expect(pv.Annotations).NotTo(HaveKey(trash.AnnotationExpireAt))
				g.Expect(pv.Annotations).NotTo(HaveKey(trash.AnnotationTrashedVolume))
			}, timeout, interval).Should(Succeed())
		})

		It("emits RestoreConflict on name collision and realigns claimRef when restoreClaimName changes", func() {
			pvc := createBoundPair("ns-custom", "conflict-pvc", "pv-conflict", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-conflict").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-custom", "conflict-pvc", "pv-conflict")

			tvName := trash.TrashedVolumeName("conflict-pvc", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())

			// Create an unrelated PVC occupying the original name.
			occupant := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "conflict-pvc", Namespace: "ns-custom"},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					},
				},
			}
			Expect(k8sClient.Create(ctx, occupant)).To(Succeed())

			// Request restore to the occupied name.
			tv := readTV("ns-custom", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			// Expect a RestoreConflict Warning event and PV claimRef still holding original UID.
			Eventually(func(g Gomega) {
				evList := &eventsv1.EventList{}
				g.Expect(k8sClient.List(ctx, evList, client.InNamespace("ns-custom"))).To(Succeed())
				found := false
				for i := range evList.Items {
					e := &evList.Items[i]
					if e.Regarding.Name == tvName && e.Reason == eventReasonRestoreConflict {
						found = true
						break
					}
				}
				g.Expect(found).To(BeTrue())
				g.Expect(readPV("pv-conflict").Spec.ClaimRef.UID).NotTo(BeEmpty())
			}, timeout, interval).Should(Succeed())

			// Redirect restoration to a new claim name.
			tv = readTV("ns-custom", tvName)
			patch = client.MergeFrom(tv.DeepCopy())
			tv.Spec.RestoreClaimName = "conflict-pvc-v1"
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-conflict")
				g.Expect(pv.Spec.ClaimRef.Name).To(Equal("conflict-pvc-v1"))
				g.Expect(pv.Spec.ClaimRef.UID).To(BeEmpty())
				g.Expect(readPVC("ns-custom", "conflict-pvc-v1").Spec.VolumeName).To(Equal("pv-conflict"))
			}, timeout, interval).Should(Succeed())

			// Simulate PV transitioning to Available, then rename restoreClaimName again before bind.
			pv := readPV("pv-conflict")
			pv.Status.Phase = corev1.VolumeAvailable
			Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())

			tv = readTV("ns-custom", tvName)
			patch = client.MergeFrom(tv.DeepCopy())
			tv.Spec.RestoreClaimName = "conflict-pvc-v2"
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				cur := readPV("pv-conflict")
				g.Expect(cur.Spec.ClaimRef.Name).To(Equal("conflict-pvc-v2"))
				g.Expect(cur.Spec.ClaimRef.UID).To(BeEmpty())
				g.Expect(readPVC("ns-custom", "conflict-pvc-v2").Spec.VolumeName).To(Equal("pv-conflict"))

				// The claim created for the earlier name is removed.
				stale := &corev1.PersistentVolumeClaim{}
				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: "conflict-pvc-v1"}, stale)
				g.Expect(apierrors.IsNotFound(err) || (err == nil && !stale.DeletionTimestamp.IsZero())).To(BeTrue())
			}, timeout, interval).Should(Succeed())

			simulatePVBind("ns-custom", "conflict-pvc-v2", "pv-conflict")
			Eventually(func() bool {
				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
				return apierrors.IsNotFound(err)
			}, timeout, interval).Should(BeTrue())
		})

		It("automatically resumes restoration once a conflicting PVC is deleted and preserves unrelated PV metadata", func() {
			pvc := createBoundPair("ns-plain", "auto-resume", "pv-auto-resume", corev1.PersistentVolumeReclaimDelete)
			// Add unrelated PV label and annotation to confirm raw merge patches preserve them.
			pv := readPV("pv-auto-resume")
			pvPatch := client.MergeFrom(pv.DeepCopy())
			if pv.Labels == nil {
				pv.Labels = map[string]string{}
			}
			if pv.Annotations == nil {
				pv.Annotations = map[string]string{}
			}
			pv.Labels["custom.example.com/tier"] = "gold"
			pv.Annotations["custom.example.com/owner"] = "team-a"
			Expect(k8sClient.Patch(ctx, pv, pvPatch)).To(Succeed())

			Eventually(func(g Gomega) {
				cur := readPV("pv-auto-resume")
				g.Expect(cur.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(cur.Labels).To(HaveKeyWithValue("custom.example.com/tier", "gold"))
				g.Expect(cur.Annotations).To(HaveKeyWithValue("custom.example.com/owner", "team-a"))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-plain", "auto-resume", "pv-auto-resume")

			tvName := trash.TrashedVolumeName("auto-resume", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())

			// Occupy the target name, request restore, then delete the occupant.
			occupant := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "auto-resume", Namespace: "ns-plain"},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					},
				},
			}
			Expect(k8sClient.Create(ctx, occupant)).To(Succeed())

			tv := readTV("ns-plain", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Consistently(func(g Gomega) {
				g.Expect(readPV("pv-auto-resume").Spec.ClaimRef.UID).NotTo(BeEmpty())
			}, 1200*time.Millisecond, interval).Should(Succeed())

			// Delete the conflicting claim and remove its pvc-protection finalizer.
			Expect(k8sClient.Delete(ctx, occupant)).To(Succeed())
			Eventually(func() error {
				cur := &corev1.PersistentVolumeClaim{}
				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: "auto-resume"}, cur)
				if apierrors.IsNotFound(err) {
					return nil
				}
				if err != nil {
					return err
				}
				if len(cur.Finalizers) > 0 {
					cur.Finalizers = nil
					if err := k8sClient.Update(ctx, cur); err != nil {
						return err
					}
				}
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: "auto-resume"}, cur)
			}, timeout, interval).Should(Satisfy(apierrors.IsNotFound))

			// Backoff requeue automatically detects clearance and restores the claim.
			Eventually(func(g Gomega) {
				restored := &corev1.PersistentVolumeClaim{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: "auto-resume"}, restored)).To(Succeed())
				g.Expect(restored.Spec.VolumeName).To(Equal("pv-auto-resume"))
				g.Expect(restored.Annotations).To(HaveKeyWithValue(trash.AnnotationRestoredFrom, tvName))
				curPV := &corev1.PersistentVolume{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "pv-auto-resume"}, curPV)).To(Succeed())
				g.Expect(curPV.Labels).To(HaveKeyWithValue("custom.example.com/tier", "gold"))
				g.Expect(curPV.Annotations).To(HaveKeyWithValue("custom.example.com/owner", "team-a"))
			}, timeout, interval).Should(Succeed())
		})

		It("unmanages a restored PV when its namespace became trash=skip while trashed", func() {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-restore-skip"}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())

			pvc := createBoundPair("ns-restore-skip", "rs-pvc", "pv-rs", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-rs").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-restore-skip", "rs-pvc", "pv-rs")

			tvName := trash.TrashedVolumeName("rs-pvc", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-restore-skip", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())

			// Label the namespace trash=skip while the volume is in the trash.
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "ns-restore-skip"}, ns)).To(Succeed())
			nsPatch := client.MergeFrom(ns.DeepCopy())
			ns.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
			Expect(k8sClient.Patch(ctx, ns, nsPatch)).To(Succeed())

			// Restore the volume.
			tv := readTV("ns-restore-skip", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-restore-skip", Name: "rs-pvc"}, &corev1.PersistentVolumeClaim{})
			}, timeout, interval).Should(Succeed())

			simulatePVBind("ns-restore-skip", "rs-pvc", "pv-rs")

			// Once finishRestore clears trash=true on the Bound PV, ProtectReconciler
			// immediately honors the namespace's trash=skip label.
			Eventually(func(g Gomega) {
				cur := readPV("pv-rs")
				g.Expect(cur.Labels).NotTo(HaveKey(trash.LabelTrash))
				g.Expect(cur.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(cur.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
			}, timeout, interval).Should(Succeed())
		})
	})

	Context("expiry", func() {
		It("reverts expired Released PVs back to Delete and deletes their TrashedVolume", func() {
			pvc := createBoundPair("ns-custom", "expire-pvc", "pv-expire", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-expire").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			// Pre-stamp a near-future expiry before releasing.
			pv := readPV("pv-expire")
			pv.Annotations[trash.AnnotationExpireAt] = time.Now().UTC().Add(time.Second).Format(time.RFC3339)
			Expect(k8sClient.Update(ctx, pv)).To(Succeed())

			forceDeletePVCAndReleasePV("ns-custom", "expire-pvc", "pv-expire")

			tvName := trash.TrashedVolumeName("expire-pvc", pvc.UID)
			Eventually(func(g Gomega) {
				cur := readPV("pv-expire")
				g.Expect(cur.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(cur.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(cur.Labels).NotTo(HaveKey(trash.LabelTrash))
				g.Expect(cur.Annotations).NotTo(HaveKey(trash.AnnotationOriginalReclaimPolicy))
				g.Expect(cur.Annotations).NotTo(HaveKey(trash.AnnotationExpireAt))
				g.Expect(cur.Annotations).NotTo(HaveKey(trash.AnnotationTrashedVolume))

				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}, timeout, interval).Should(Succeed())
		})

		It("does not expire a volume whose TrashedVolume has restore=true", func() {
			pvc := createBoundPair("ns-custom", "restoring-pvc", "pv-restoring", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-restoring").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-custom", "restoring-pvc", "pv-restoring")

			tvName := trash.TrashedVolumeName("restoring-pvc", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())

			// Occupy the claim name so restoration pauses on conflict, then set restore=true.
			occupant := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "restoring-pvc", Namespace: "ns-custom"},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					},
				},
			}
			Expect(k8sClient.Create(ctx, occupant)).To(Succeed())

			tv := readTV("ns-custom", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			// Move expire-at into the past; volume must remain Retain because restore=true.
			pv := readPV("pv-restoring")
			pv.Annotations[trash.AnnotationExpireAt] = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
			Expect(k8sClient.Update(ctx, pv)).To(Succeed())

			Consistently(func(g Gomega) {
				cur := readPV("pv-restoring")
				g.Expect(cur.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
				g.Expect(cur.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
			}, 2*time.Second, interval).Should(Succeed())
		})
	})

	Context("safety", func() {
		It("does not create a TrashedVolume in a recreated namespace with the same name", func() {
			pvc := createBoundPair("ns-plain", "reborn-pvc", "pv-reborn", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				pv := readPV("pv-reborn")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(pv.Annotations).To(HaveKey(trash.AnnotationNamespaceUID))
			}, timeout, interval).Should(Succeed())

			// Simulate the claim having lived in an earlier incarnation of the namespace.
			pv := readPV("pv-reborn")
			pv.Annotations[trash.AnnotationNamespaceUID] = "old-namespace-uid"
			Expect(k8sClient.Update(ctx, pv)).To(Succeed())
			forceDeletePVCAndReleasePV("ns-plain", "reborn-pvc", "pv-reborn")

			tvName := trash.TrashedVolumeName("reborn-pvc", pvc.UID)
			Eventually(func(g Gomega) {
				cur := readPV("pv-reborn")
				g.Expect(cur.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
				g.Expect(cur.Annotations).To(HaveKeyWithValue(trash.AnnotationTrashedVolume, tvName))
			}, timeout, interval).Should(Succeed())
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		})

		It("releases a PV reserved for a restore whose TrashedVolume disappeared", func() {
			pvc := createBoundPair("ns-plain", "abandon-pvc", "pv-abandon", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-abandon").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())
			forceDeletePVCAndReleasePV("ns-plain", "abandon-pvc", "pv-abandon")

			tvName := trash.TrashedVolumeName("abandon-pvc", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())
			tv := readTV("ns-plain", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-abandon").Spec.ClaimRef.UID).To(BeEmpty())
			}, timeout, interval).Should(Succeed())

			// The PV controller makes the reserved PV Available, then the view goes away.
			pv := readPV("pv-abandon")
			pv.Status.Phase = corev1.VolumeAvailable
			Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())
			Expect(k8sClient.Delete(ctx, readTV("ns-plain", tvName))).To(Succeed())

			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-abandon").Spec.ClaimRef.UID).To(Equal(pvc.UID))
			}, timeout, interval).Should(Succeed())
		})
	})

	Context("purge, retention extension, and events", func() {
		It("enforces CEL rules on purge and immediately reclaims PV when spec.purge=true", func() {
			pvc := createBoundPair("ns-plain", "purge-pvc", "pv-purge", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-purge").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-plain", "purge-pvc", "pv-purge")

			tvName := trash.TrashedVolumeName("purge-pvc", pvc.UID)
			Eventually(func(g Gomega) {
				tv := &voltrashv1alpha1.TrashedVolume{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, tv)).To(Succeed())
				g.Expect(tv.Status.Phase).To(Equal(voltrashv1alpha1.TrashedVolumePhaseTrashed))
			}, timeout, interval).Should(Succeed())

			// CEL rejects setting both restore=true and purge=true simultaneously.
			both := readTV("ns-plain", tvName)
			both.Spec.Restore = true
			both.Spec.Purge = true
			Expect(k8sClient.Update(ctx, both)).NotTo(Succeed())

			// CEL prevents clearing purge once set to true (tested on a standalone TV).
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
			Expect(k8sClient.Create(ctx, celTV)).To(Succeed())
			celTV.Spec.Purge = false
			Expect(k8sClient.Update(ctx, celTV)).NotTo(Succeed())
			Expect(k8sClient.Delete(ctx, celTV)).To(Succeed())

			// Trigger immediate purge.
			tv := readTV("ns-plain", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Purge = true
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				cur := readPV("pv-purge")
				g.Expect(cur.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(cur.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(cur.Labels).NotTo(HaveKey(trash.LabelTrash))
				g.Expect(cur.Annotations).NotTo(HaveKey(trash.AnnotationExpireAt))
				g.Expect(cur.Annotations).NotTo(HaveKey(trash.AnnotationTrashedVolume))

				err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}, timeout, interval).Should(Succeed())
		})

		It("extends retention within maxRetention, rejects over-limit requests, and syncs admin PV expire-at", func() {
			pvc := createBoundPair("ns-custom", "extend-pvc", "pv-extend", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-extend").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-custom", "extend-pvc", "pv-extend")

			tvName := trash.TrashedVolumeName("extend-pvc", pvc.UID)
			var initialTV *voltrashv1alpha1.TrashedVolume
			Eventually(func(g Gomega) {
				tv := &voltrashv1alpha1.TrashedVolume{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-custom", Name: tvName}, tv)).To(Succeed())
				g.Expect(tv.Status.Phase).To(Equal(voltrashv1alpha1.TrashedVolumePhaseTrashed))
				g.Expect(tv.Status.ExpireAt).NotTo(BeNil())
				initialTV = tv.DeepCopy()
			}, timeout, interval).Should(Succeed())

			// CEL rejects extendUntil <= spec.expireAt.
			badExtend := initialTV.DeepCopy()
			earlier := metav1.NewTime(initialTV.Spec.ExpireAt.Add(-10 * time.Minute))
			badExtend.Spec.ExtendUntil = &earlier
			Expect(k8sClient.Update(ctx, badExtend)).NotTo(Succeed())

			equalExtend := initialTV.DeepCopy()
			same := initialTV.Spec.ExpireAt
			equalExtend.Spec.ExtendUntil = &same
			Expect(k8sClient.Update(ctx, equalExtend)).NotTo(Succeed())

			// Request exceeding testMaxRetention (72h) is rejected with status condition and Warning event.
			tooFar := metav1.NewTime(initialTV.Spec.TrashedAt.Add(200 * time.Hour).UTC().Truncate(time.Second))
			tv := readTV("ns-custom", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.ExtendUntil = &tooFar
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				curTV := readTV("ns-custom", tvName)
				cond := apimeta.FindStatusCondition(curTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Reason).To(Equal(eventReasonExtendRejected))
				g.Expect(curTV.Status.Message).To(ContainSubstring("exceeds maximum retention deadline"))
				// PV expire-at remains untouched.
				exp, ok := trash.ExpireAtFrom(readPV("pv-extend").Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("==", initialTV.Spec.ExpireAt.Time))
			}, timeout, interval).Should(Succeed())

			// Fixing extendUntil to a valid deadline (48h) updates PV expire-at and status.expireAt.
			validTarget := initialTV.Spec.TrashedAt.Add(48 * time.Hour).UTC().Truncate(time.Second)
			validTime := metav1.NewTime(validTarget)
			tv = readTV("ns-custom", tvName)
			patch = client.MergeFrom(tv.DeepCopy())
			tv.Spec.ExtendUntil = &validTime
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				exp, ok := trash.ExpireAtFrom(readPV("pv-extend").Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("==", validTarget))

				curTV := readTV("ns-custom", tvName)
				g.Expect(curTV.Status.ExpireAt).NotTo(BeNil())
				g.Expect(curTV.Status.ExpireAt.Time).To(BeTemporally("==", validTarget))
				g.Expect(curTV.Status.Message).To(BeEmpty())
				cond := apimeta.FindStatusCondition(curTV.Status.Conditions, voltrashv1alpha1.ConditionTypeRetentionExtended)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Reason).To(Equal(eventReasonRetentionExtended))
			}, timeout, interval).Should(Succeed())

			// Cluster admin directly extending PV expire-at syncs to TrashedVolume status.expireAt.
			adminTarget := initialTV.Spec.TrashedAt.Add(96 * time.Hour).UTC().Truncate(time.Second)
			pv := readPV("pv-extend")
			pvPatch := client.MergeFrom(pv.DeepCopy())
			pv.Annotations[trash.AnnotationExpireAt] = adminTarget.Format(time.RFC3339)
			Expect(k8sClient.Patch(ctx, pv, pvPatch)).To(Succeed())

			Eventually(func(g Gomega) {
				curTV := readTV("ns-custom", tvName)
				g.Expect(curTV.Status.ExpireAt).NotTo(BeNil())
				g.Expect(curTV.Status.ExpireAt.Time).To(BeTemporally("==", adminTarget))
			}, timeout, interval).Should(Succeed())
		})

		It("emits InvalidRetention Warning event when Namespace retention annotation is malformed", func() {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:        "ns-bad-retention",
				Annotations: map[string]string{trash.AnnotationRetention: "7days"},
			}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())

			createBoundPair("ns-bad-retention", "bad-ret-pvc", "pv-bad-ret", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-bad-ret").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-bad-retention", "bad-ret-pvc", "pv-bad-ret")

			Eventually(func(g Gomega) {
				pv := readPV("pv-bad-ret")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
				exp, ok := trash.ExpireAtFrom(pv.Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("~", time.Now().Add(testDefaultRetention), 5*time.Minute))

				evList := &eventsv1.EventList{}
				g.Expect(k8sClient.List(ctx, evList)).To(Succeed())
				found := false
				for i := range evList.Items {
					e := &evList.Items[i]
					if e.Regarding.Kind == "Namespace" && e.Regarding.Name == "ns-bad-retention" && e.Reason == eventReasonInvalidRetention {
						found = true
						break
					}
				}
				g.Expect(found).To(BeTrue())
			}, timeout, interval).Should(Succeed())
		})
	})

	Context("storageclass scope, retention cap, allow-purge, quota, and restore metadata", func() {
		It("unmanages and re-protects Bound PVs when StorageClass trash=skip toggles", func() {
			sc := &storagev1.StorageClass{
				ObjectMeta:  metav1.ObjectMeta{Name: "sc-toggle"},
				Provisioner: "csi.example.com",
			}
			Expect(k8sClient.Create(ctx, sc)).To(Succeed())

			createBoundPairWithSC("ns-plain", "sc-toggle-pvc", "pv-sc-toggle", "sc-toggle", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-sc-toggle").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			// Label StorageClass with trash=skip -> PV unmanaged.
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "sc-toggle"}, sc)).To(Succeed())
			scPatch := client.MergeFrom(sc.DeepCopy())
			sc.Labels = map[string]string{trash.LabelTrash: trash.ValueSkip}
			Expect(k8sClient.Patch(ctx, sc, scPatch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-sc-toggle")
				g.Expect(pv.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
			}, timeout, interval).Should(Succeed())

			// Removing trash=skip re-protects PV.
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "sc-toggle"}, sc)).To(Succeed())
			scPatch = client.MergeFrom(sc.DeepCopy())
			delete(sc.Labels, trash.LabelTrash)
			Expect(k8sClient.Patch(ctx, sc, scPatch)).To(Succeed())

			Eventually(func(g Gomega) {
				pv := readPV("pv-sc-toggle")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
			}, timeout, interval).Should(Succeed())
		})

		It("resolves StorageClass retention, caps retention at maxRetention, and attaches searchable labels", func() {
			sc := &storagev1.StorageClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "sc-ret-capped",
					Annotations: map[string]string{trash.AnnotationRetention: "200h"},
				},
				Provisioner: "csi.example.com",
			}
			Expect(k8sClient.Create(ctx, sc)).To(Succeed())

			pvc := createBoundPairWithSC("ns-plain", "sc-ret-pvc", "pv-sc-ret", "sc-ret-capped", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-sc-ret").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-plain", "sc-ret-pvc", "pv-sc-ret")

			tvName := trash.TrashedVolumeName("sc-ret-pvc", pvc.UID)
			Eventually(func(g Gomega) {
				pv := readPV("pv-sc-ret")
				g.Expect(pv.Labels).To(HaveKeyWithValue(trash.LabelTrash, trash.ValueTrue))
				// 200h StorageClass annotation must be capped to testMaxRetention (72h).
				exp, ok := trash.ExpireAtFrom(pv.Annotations)
				g.Expect(ok).To(BeTrue())
				g.Expect(exp).To(BeTemporally("~", time.Now().Add(testMaxRetention), 5*time.Minute))

				// Searchable labels queryable directly on the API server.
				tvList := &voltrashv1alpha1.TrashedVolumeList{}
				g.Expect(k8sClient.List(ctx, tvList,
					client.InNamespace("ns-plain"),
					client.MatchingLabels{
						trash.LabelStorageClass: "sc-ret-capped",
						trash.LabelClaim:        "sc-ret-pvc",
						trash.LabelVolume:       "pv-sc-ret",
					})).To(Succeed())
				g.Expect(tvList.Items).To(HaveLen(1))
				g.Expect(tvList.Items[0].Name).To(Equal(tvName))

				// RetentionCapped Warning event emitted on StorageClass.
				evList := &eventsv1.EventList{}
				g.Expect(k8sClient.List(ctx, evList)).To(Succeed())
				found := false
				for i := range evList.Items {
					e := &evList.Items[i]
					if e.Regarding.Kind == "StorageClass" && e.Regarding.Name == "sc-ret-capped" && e.Reason == eventReasonRetentionCapped {
						found = true
						break
					}
				}
				g.Expect(found).To(BeTrue())
			}, timeout, interval).Should(Succeed())
		})

		It("enforces CEL validation on restoreLabels/restoreAnnotations and applies them on restore", func() {
			pvc := createBoundPair("ns-plain", "meta-restore-pvc", "pv-meta-restore", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-meta-restore").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			forceDeletePVCAndReleasePV("ns-plain", "meta-restore-pvc", "pv-meta-restore")

			tvName := trash.TrashedVolumeName("meta-restore-pvc", pvc.UID)
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: tvName}, &voltrashv1alpha1.TrashedVolume{})
			}, timeout, interval).Should(Succeed())

			// CEL rejects reserved key prefixes in restoreLabels and restoreAnnotations.
			for _, badPrefix := range []string{
				"voltrash.scclabs.dev/trash",
				"kubernetes.io/metadata.name",
				"k8s.io/foo",
				"pv.kubernetes.io/bind-completed",
				"volume.kubernetes.io/storage-provisioner",
				"volume.beta.kubernetes.io/storage-class",
			} {
				badLbl := readTV("ns-plain", tvName)
				badLbl.Spec.RestoreLabels = map[string]string{badPrefix: "val"}
				Expect(k8sClient.Update(ctx, badLbl)).NotTo(Succeed())

				badAnn := readTV("ns-plain", tvName)
				badAnn.Spec.RestoreAnnotations = map[string]string{badPrefix: "val"}
				Expect(k8sClient.Update(ctx, badAnn)).NotTo(Succeed())
			}

			// CEL rejects >32 entries and oversized values.
			tooMany := make(map[string]string, 33)
			for i := range 33 {
				tooMany[fmt.Sprintf("k-%d", i)] = "v"
			}
			badCount := readTV("ns-plain", tvName)
			badCount.Spec.RestoreLabels = tooMany
			Expect(k8sClient.Update(ctx, badCount)).NotTo(Succeed())

			badLblVal := readTV("ns-plain", tvName)
			badLblVal.Spec.RestoreLabels = map[string]string{"team": strings.Repeat("a", 64)}
			Expect(k8sClient.Update(ctx, badLblVal)).NotTo(Succeed())

			badAnnVal := readTV("ns-plain", tvName)
			badAnnVal.Spec.RestoreAnnotations = map[string]string{"note": strings.Repeat("b", 1025)}
			Expect(k8sClient.Update(ctx, badAnnVal)).NotTo(Succeed())

			// Valid restoreLabels (including app.kubernetes.io/name) and restoreAnnotations succeed and apply to PVC.
			tv := readTV("ns-plain", tvName)
			patch := client.MergeFrom(tv.DeepCopy())
			tv.Spec.Restore = true
			tv.Spec.RestoreLabels = map[string]string{
				"app.kubernetes.io/name": "mydb",
				"team":                   "core",
			}
			tv.Spec.RestoreAnnotations = map[string]string{
				"backup.example.com/tier": "gold",
			}
			Expect(k8sClient.Patch(ctx, tv, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				restored := &corev1.PersistentVolumeClaim{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-plain", Name: "meta-restore-pvc"}, restored)).To(Succeed())
				g.Expect(restored.Labels).To(HaveKeyWithValue("app.kubernetes.io/name", "mydb"))
				g.Expect(restored.Labels).To(HaveKeyWithValue("team", "core"))
				g.Expect(restored.Annotations).To(HaveKeyWithValue("backup.example.com/tier", "gold"))
				g.Expect(restored.Annotations).To(HaveKeyWithValue(trash.AnnotationRestoredFrom, tvName))
			}, timeout, interval).Should(Succeed())
		})

		It("honors Namespace allow-purge=false and per-Namespace quota skip annotations", func() {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "ns-policy",
				Annotations: map[string]string{
					trash.AnnotationAllowPurge:        "false",
					trash.AnnotationMaxTrashedVolumes: "1",
				},
			}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())

			pvc1 := createBoundPair("ns-policy", "pol-pvc-1", "pv-pol-1", corev1.PersistentVolumeReclaimDelete)
			createBoundPair("ns-policy", "pol-pvc-2", "pv-pol-2", corev1.PersistentVolumeReclaimDelete)
			Eventually(func(g Gomega) {
				g.Expect(readPV("pv-pol-1").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
				g.Expect(readPV("pv-pol-2").Labels).To(HaveKeyWithValue(trash.LabelManaged, trash.ValueTrue))
			}, timeout, interval).Should(Succeed())

			// First PVC enters trash normally.
			forceDeletePVCAndReleasePV("ns-policy", "pol-pvc-1", "pv-pol-1")
			tv1Name := trash.TrashedVolumeName("pol-pvc-1", pvc1.UID)
			Eventually(func(g Gomega) {
				tv := &voltrashv1alpha1.TrashedVolume{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "ns-policy", Name: tv1Name}, tv)).To(Succeed())
				g.Expect(tv.Status.Phase).To(Equal(voltrashv1alpha1.TrashedVolumePhaseTrashed))
			}, timeout, interval).Should(Succeed())

			// Setting spec.purge=true is blocked by Namespace allow-purge=false.
			tv1 := readTV("ns-policy", tv1Name)
			patch := client.MergeFrom(tv1.DeepCopy())
			tv1.Spec.Purge = true
			Expect(k8sClient.Patch(ctx, tv1, patch)).To(Succeed())

			Eventually(func(g Gomega) {
				curTV := readTV("ns-policy", tv1Name)
				g.Expect(curTV.Status.Phase).To(Equal(voltrashv1alpha1.TrashedVolumePhasePurgeDisabled))
				g.Expect(readPV("pv-pol-1").Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
			}, timeout, interval).Should(Succeed())

			// Second PVC exceeds Namespace max-trashed-volumes=1 -> skipped & reclaimed to Delete.
			forceDeletePVCAndReleasePV("ns-policy", "pol-pvc-2", "pv-pol-2")
			Eventually(func(g Gomega) {
				pv2 := readPV("pv-pol-2")
				g.Expect(pv2.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimDelete))
				g.Expect(pv2.Labels).NotTo(HaveKey(trash.LabelManaged))
				g.Expect(pv2.Labels).NotTo(HaveKey(trash.LabelTrash))
			}, timeout, interval).Should(Succeed())
		})
	})
})
