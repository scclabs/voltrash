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
	"encoding/json"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type pvMergePatch struct {
	Metadata pvMergeMetadata `json:"metadata"`
	Spec     *pvMergeSpec    `json:"spec,omitempty"`
}

type pvMergeMetadata struct {
	ResourceVersion string             `json:"resourceVersion,omitempty"`
	Labels          map[string]*string `json:"labels,omitempty"`
	Annotations     map[string]*string `json:"annotations,omitempty"`
}

type pvMergeSpec struct {
	PersistentVolumeReclaimPolicy *corev1.PersistentVolumeReclaimPolicy `json:"persistentVolumeReclaimPolicy,omitempty"`
	ClaimRef                      *pvMergeClaimRef                      `json:"claimRef,omitempty"`
}

type pvMergeClaimRef struct {
	APIVersion      *string    `json:"apiVersion,omitempty"`
	Kind            *string    `json:"kind,omitempty"`
	Namespace       *string    `json:"namespace,omitempty"`
	Name            *string    `json:"name,omitempty"`
	UID             *types.UID `json:"uid"`
	ResourceVersion *string    `json:"resourceVersion"`
}

// patchPVMerge applies a minimal RFC 7396 JSON Merge Patch with optimistic
// concurrency locking (metadata.resourceVersion) to a fresh PersistentVolume
// target, avoiding both DeepCopy and mutation of cached informer objects.
func patchPVMerge(ctx context.Context, c client.Client, name, rv string, patch pvMergePatch) (*corev1.PersistentVolume, error) {
	patch.Metadata.ResourceVersion = rv
	data, err := json.Marshal(&patch)
	if err != nil {
		return nil, err
	}
	target := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	if err := c.Patch(ctx, target, client.RawPatch(types.MergePatchType, data)); err != nil {
		return nil, err
	}
	return target, nil
}

func apiReaderOrClient(apiReader client.Reader, c client.Client) client.Reader {
	if apiReader != nil {
		return apiReader
	}
	return c
}

func maxConcurrent(n int) int {
	if n > 0 {
		return n
	}
	return 1
}

func reconcileWithConflictRetry(res ctrl.Result, err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		// A stale cached object; the newer version triggers another pass.
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return res, err
}
