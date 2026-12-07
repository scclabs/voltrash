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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as an RFC 8259 JSON string literal with zero
// heap allocations.
func appendJSONString(buf []byte, s string) []byte {
	buf = append(buf, '"')
	start := 0
	for i := range len(s) {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		if start < i {
			buf = append(buf, s[start:i]...)
		}
		switch c {
		case '"':
			buf = append(buf, `\"`...)
		case '\\':
			buf = append(buf, `\\`...)
		case '\b':
			buf = append(buf, `\b`...)
		case '\f':
			buf = append(buf, `\f`...)
		case '\n':
			buf = append(buf, `\n`...)
		case '\r':
			buf = append(buf, `\r`...)
		case '\t':
			buf = append(buf, `\t`...)
		default:
			buf = append(buf, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		start = i + 1
	}
	if start < len(s) {
		buf = append(buf, s[start:]...)
	}
	return append(buf, '"')
}

type kvPatch struct {
	key    string
	val    string
	isNull bool
}

func kvSet(key, val string) kvPatch {
	return kvPatch{key: key, val: val}
}

func kvDelete(key string) kvPatch {
	return kvPatch{key: key, isNull: true}
}

type pvMergePatch struct {
	resourceVersion string
	labels          []kvPatch
	annotations     []kvPatch
	reclaimPolicy   corev1.PersistentVolumeReclaimPolicy
	claimRef        *pvMergeClaimRef
}

type pvMergeClaimRef struct {
	apiVersion           string
	kind                 string
	namespace            string
	name                 string
	uid                  types.UID
	clearUID             bool
	clearResourceVersion bool
}

func appendJSONKVList(buf []byte, entries []kvPatch) []byte {
	buf = append(buf, '{')
	for i, e := range entries {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendJSONString(buf, e.key)
		buf = append(buf, ':')
		if e.isNull {
			buf = append(buf, "null"...)
		} else {
			buf = appendJSONString(buf, e.val)
		}
	}
	return append(buf, '}')
}

// marshalPVMergePatch builds a minimal RFC 7396 JSON Merge Patch directly into
// a single pre-sized buffer without reflection or intermediate map allocations.
func marshalPVMergePatch(p *pvMergePatch) []byte {
	buf := make([]byte, 0, 256)
	buf = append(buf, `{"metadata":{`...)
	metaField := false
	if p.resourceVersion != "" {
		buf = append(buf, `"resourceVersion":`...)
		buf = appendJSONString(buf, p.resourceVersion)
		metaField = true
	}
	if len(p.labels) > 0 {
		if metaField {
			buf = append(buf, ',')
		}
		buf = append(buf, `"labels":`...)
		buf = appendJSONKVList(buf, p.labels)
		metaField = true
	}
	if len(p.annotations) > 0 {
		if metaField {
			buf = append(buf, ',')
		}
		buf = append(buf, `"annotations":`...)
		buf = appendJSONKVList(buf, p.annotations)
	}
	buf = append(buf, '}')

	if p.reclaimPolicy != "" || p.claimRef != nil {
		buf = append(buf, `,"spec":{`...)
		specField := false
		if p.reclaimPolicy != "" {
			buf = append(buf, `"persistentVolumeReclaimPolicy":`...)
			buf = appendJSONString(buf, string(p.reclaimPolicy))
			specField = true
		}
		if ref := p.claimRef; ref != nil {
			if specField {
				buf = append(buf, ',')
			}
			buf = append(buf, `"claimRef":{`...)
			refField := false
			if ref.apiVersion != "" {
				buf = append(buf, `"apiVersion":`...)
				buf = appendJSONString(buf, ref.apiVersion)
				refField = true
			}
			if ref.kind != "" {
				if refField {
					buf = append(buf, ',')
				}
				buf = append(buf, `"kind":`...)
				buf = appendJSONString(buf, ref.kind)
				refField = true
			}
			if ref.namespace != "" {
				if refField {
					buf = append(buf, ',')
				}
				buf = append(buf, `"namespace":`...)
				buf = appendJSONString(buf, ref.namespace)
				refField = true
			}
			if ref.name != "" {
				if refField {
					buf = append(buf, ',')
				}
				buf = append(buf, `"name":`...)
				buf = appendJSONString(buf, ref.name)
				refField = true
			}
			if ref.clearUID || ref.uid != "" {
				if refField {
					buf = append(buf, ',')
				}
				buf = append(buf, `"uid":`...)
				if ref.clearUID {
					buf = append(buf, "null"...)
				} else {
					buf = appendJSONString(buf, string(ref.uid))
				}
				refField = true
			}
			if ref.clearResourceVersion {
				if refField {
					buf = append(buf, ',')
				}
				buf = append(buf, `"resourceVersion":null`...)
			}
			buf = append(buf, '}')
		}
		buf = append(buf, '}')
	}
	return append(buf, '}')
}

// patchPVMerge applies a minimal RFC 7396 JSON Merge Patch with optimistic
// concurrency locking (metadata.resourceVersion) to a fresh PersistentVolume
// target, avoiding both DeepCopy and mutation of cached informer objects.
func patchPVMerge(ctx context.Context, c client.Client, name, rv string, patch pvMergePatch) (*corev1.PersistentVolume, error) {
	patch.resourceVersion = rv
	data := marshalPVMergePatch(&patch)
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

func recordEvent(recorder events.EventRecorder, regarding, related client.Object, eventType, reason, action, note string, args ...any) {
	if recorder == nil || regarding == nil {
		return
	}
	recorder.Eventf(regarding, related, eventType, reason, action, note, args...)
}

func reconcileWithConflictRetry(res ctrl.Result, err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
	}
	return res, err
}
