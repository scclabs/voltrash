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

	// ExpireAt is when the backing PersistentVolume will be released for reclamation.
	ExpireAt metav1.Time `json:"expireAt"`

	// Restore triggers restoring the volume to a PersistentVolumeClaim in this
	// namespace when set to true. Once set to true, it cannot be reverted.
	// +optional
	// +kubebuilder:default=false
	Restore bool `json:"restore,omitempty"`

	// RestoreClaimName optionally overrides ClaimName when restoring the volume.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)?$`
	RestoreClaimName string `json:"restoreClaimName,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:shortName=vt
// +kubebuilder:printcolumn:name="Claim",type=string,JSONPath=".spec.claimName"
// +kubebuilder:printcolumn:name="Capacity",type=string,JSONPath=".spec.capacity"
// +kubebuilder:printcolumn:name="StorageClass",type=string,JSONPath=".spec.storageClassName"
// +kubebuilder:printcolumn:name="Expires",type=string,JSONPath=".spec.expireAt"
// +kubebuilder:printcolumn:name="Restore",type=boolean,JSONPath=".spec.restore"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// TrashedVolume represents a deleted PersistentVolumeClaim retained in the trash.
type TrashedVolume struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec TrashedVolumeSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// TrashedVolumeList contains a list of TrashedVolume.
type TrashedVolumeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrashedVolume `json:"items"`
}
