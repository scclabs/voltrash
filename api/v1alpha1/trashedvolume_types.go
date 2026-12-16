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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TrashedVolumeSpec describes a deleted PersistentVolumeClaim whose backing
// PersistentVolume is retained in the trash until expiry or restoration.
// +kubebuilder:validation:XValidation:rule="self.claimName == oldSelf.claimName",message="claimName is immutable"
// +kubebuilder:validation:XValidation:rule="self.volumeName == oldSelf.volumeName",message="volumeName is immutable"
// +kubebuilder:validation:XValidation:rule="self.capacity == oldSelf.capacity",message="capacity is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.storageClassName) == has(oldSelf.storageClassName) && (!has(self.storageClassName) || self.storageClassName == oldSelf.storageClassName)",message="storageClassName is immutable"
// +kubebuilder:validation:XValidation:rule="self.accessModes == oldSelf.accessModes",message="accessModes is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.volumeMode) == has(oldSelf.volumeMode) && (!has(self.volumeMode) || self.volumeMode == oldSelf.volumeMode)",message="volumeMode is immutable"
// +kubebuilder:validation:XValidation:rule="self.trashedAt == oldSelf.trashedAt",message="trashedAt is immutable"
// +kubebuilder:validation:XValidation:rule="self.expireAt == oldSelf.expireAt",message="expireAt is immutable"
// +kubebuilder:validation:XValidation:rule="!(has(oldSelf.restore) && oldSelf.restore) || (has(self.restore) && self.restore)",message="restore cannot be cleared once set"
// +kubebuilder:validation:XValidation:rule="!(has(oldSelf.purge) && oldSelf.purge) || (has(self.purge) && self.purge)",message="purge cannot be cleared once set"
// +kubebuilder:validation:XValidation:rule="!(has(self.restore) && self.restore && has(self.purge) && self.purge)",message="restore and purge are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.extendUntil) || timestamp(self.extendUntil) > timestamp(self.expireAt)",message="extendUntil must be after initial expireAt"
type TrashedVolumeSpec struct {
	// ClaimName is the original PersistentVolumeClaim name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClaimName string `json:"claimName"`

	// VolumeName is the backing PersistentVolume name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	VolumeName string `json:"volumeName"`

	// Capacity is the storage capacity of the backing PersistentVolume.
	Capacity resource.Quantity `json:"capacity"`

	// StorageClassName is the storage class of the backing PersistentVolume.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	StorageClassName string `json:"storageClassName,omitempty"`

	// AccessModes lists the access modes of the backing PersistentVolume.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes"`

	// VolumeMode is the volume mode of the backing PersistentVolume.
	// +optional
	// +kubebuilder:validation:Enum=Filesystem;Block
	VolumeMode corev1.PersistentVolumeMode `json:"volumeMode,omitempty"`

	// TrashedAt is when the volume entered the trash.
	TrashedAt metav1.Time `json:"trashedAt"`

	// ExpireAt is the initial expiration timestamp recorded when the volume entered the trash.
	// Effective expiration (including extensions) is reported in status.expireAt.
	ExpireAt metav1.Time `json:"expireAt"`

	// Restore triggers restoring the volume to a PersistentVolumeClaim in this
	// namespace when set to true. Once set to true, it cannot be reverted.
	// Mutually exclusive with Purge.
	// +optional
	// +kubebuilder:default=false
	Restore bool `json:"restore,omitempty"`

	// RestoreClaimName optionally overrides ClaimName when restoring the volume.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)?$`
	RestoreClaimName string `json:"restoreClaimName,omitempty"`

	// RestoreLabels optionally specifies additional labels to apply to the
	// recreated PersistentVolumeClaim on restoration. Reserved Kubernetes and
	// voltrash key prefixes are forbidden.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) >= 1 && size(k) <= 317 && size(self[k]) <= 63 && !k.startsWith('voltrash.scclabs.dev/') && !k.startsWith('kubernetes.io/') && !k.startsWith('k8s.io/') && !k.startsWith('pv.kubernetes.io/') && !k.startsWith('volume.kubernetes.io/') && !k.startsWith('volume.beta.kubernetes.io/') && !k.startsWith('beta.kubernetes.io/') && !k.startsWith('alpha.kubernetes.io/') && !k.startsWith('storage.k8s.io/') && !k.startsWith('csi.storage.k8s.io/') && !k.startsWith('snapshot.storage.kubernetes.io/') && !k.startsWith('node.kubernetes.io/') && !k.startsWith('topology.kubernetes.io/') && !k.startsWith('security.kubernetes.io/') && !k.startsWith('serviceaccount.kubernetes.io/'))",message="restoreLabels must not use reserved key prefixes, keys must be 1-317 chars, and values at most 63 chars"
	RestoreLabels map[string]string `json:"restoreLabels,omitempty"`

	// RestoreAnnotations optionally specifies additional annotations to apply to
	// the recreated PersistentVolumeClaim on restoration. Reserved Kubernetes and
	// voltrash key prefixes are forbidden.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) >= 1 && size(k) <= 317 && size(self[k]) <= 1024 && !k.startsWith('voltrash.scclabs.dev/') && !k.startsWith('kubernetes.io/') && !k.startsWith('k8s.io/') && !k.startsWith('pv.kubernetes.io/') && !k.startsWith('volume.kubernetes.io/') && !k.startsWith('volume.beta.kubernetes.io/') && !k.startsWith('beta.kubernetes.io/') && !k.startsWith('alpha.kubernetes.io/') && !k.startsWith('storage.k8s.io/') && !k.startsWith('csi.storage.k8s.io/') && !k.startsWith('snapshot.storage.kubernetes.io/') && !k.startsWith('node.kubernetes.io/') && !k.startsWith('topology.kubernetes.io/') && !k.startsWith('security.kubernetes.io/') && !k.startsWith('serviceaccount.kubernetes.io/'))",message="restoreAnnotations must not use reserved key prefixes, keys must be 1-317 chars, and values at most 1024 chars"
	RestoreAnnotations map[string]string `json:"restoreAnnotations,omitempty"`

	// Purge triggers immediate reclamation of the backing PersistentVolume before
	// ExpireAt when set to true, provided the operator allows purge. Once set to
	// true, it cannot be reverted, and it is mutually exclusive with Restore.
	// +optional
	// +kubebuilder:default=false
	Purge bool `json:"purge,omitempty"`

	// ExtendUntil requests extending the volume's expiration time beyond its
	// initial ExpireAt, subject to the operator's maximum retention policy.
	// It never shortens an existing expiration time on the backing PV.
	// +optional
	ExtendUntil *metav1.Time `json:"extendUntil,omitempty"`
}

// TrashedVolumePhase summarizes the lifecycle state of a TrashedVolume.
// +kubebuilder:validation:Enum=Trashed;Restoring;RestoreConflict;RestoreInvalid;PurgeDisabled
type TrashedVolumePhase string

const (
	// TrashedVolumePhaseTrashed indicates the volume is retained in the trash awaiting restoration or expiry.
	TrashedVolumePhaseTrashed TrashedVolumePhase = "Trashed"
	// TrashedVolumePhaseRestoring indicates restoration is in progress and waiting for the recreated PVC to bind.
	TrashedVolumePhaseRestoring TrashedVolumePhase = "Restoring"
	// TrashedVolumePhaseRestoreConflict indicates restoration is blocked because the target PVC name already exists.
	TrashedVolumePhaseRestoreConflict TrashedVolumePhase = "RestoreConflict"
	// TrashedVolumePhaseRestoreInvalid indicates restoration or purge was rejected because ownership validation failed.
	TrashedVolumePhaseRestoreInvalid TrashedVolumePhase = "RestoreInvalid"
	// TrashedVolumePhasePurgeDisabled indicates purge was requested while immediate purge is disabled by operator policy.
	TrashedVolumePhasePurgeDisabled TrashedVolumePhase = "PurgeDisabled"

	// ConditionTypeReady indicates whether the trashed volume is in a healthy waiting state in the trash.
	ConditionTypeReady = "Ready"
	// ConditionTypeRetentionExtended reports the status of a spec.extendUntil request.
	ConditionTypeRetentionExtended = "RetentionExtended"
	// ConditionTypeExpiringSoon indicates the trashed volume is within the configured expiring-soon window.
	ConditionTypeExpiringSoon = "ExpiringSoon"
	// ConditionTypeExpiryPaused indicates automatic expiration reclamation is currently paused by operator configuration.
	ConditionTypeExpiryPaused = "ExpiryPaused"
)

// TrashedVolumeStatus reports the observed state of a TrashedVolume.
type TrashedVolumeStatus struct {
	// ObservedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase is a high-level summary of the TrashedVolume lifecycle state.
	// +optional
	Phase TrashedVolumePhase `json:"phase,omitempty"`

	// ExpireAt is the effective expiration timestamp synced from the backing PersistentVolume.
	// +optional
	ExpireAt *metav1.Time `json:"expireAt,omitempty"`

	// RestoreClaimName is the effective target PVC name when restoration is requested.
	// +optional
	RestoreClaimName string `json:"restoreClaimName,omitempty"`

	// Message provides human-readable details about the current phase or policy feedback.
	// +optional
	Message string `json:"message,omitempty"`

	// Conditions represent the latest available observations of the TrashedVolume's state.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=vt
// +kubebuilder:printcolumn:name="Claim",type=string,JSONPath=".spec.claimName"
// +kubebuilder:printcolumn:name="Capacity",type=string,JSONPath=".spec.capacity"
// +kubebuilder:printcolumn:name="StorageClass",type=string,JSONPath=".spec.storageClassName"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Expires",type=string,JSONPath=".status.expireAt"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
// +kubebuilder:printcolumn:name="Volume",type=string,JSONPath=".spec.volumeName",priority=1
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=".status.restoreClaimName",priority=1
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=".status.message",priority=1

// TrashedVolume represents a deleted PersistentVolumeClaim retained in the trash.
type TrashedVolume struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TrashedVolumeSpec   `json:"spec"`
	Status TrashedVolumeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TrashedVolumeList contains a list of TrashedVolume.
type TrashedVolumeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrashedVolume `json:"items"`
}
