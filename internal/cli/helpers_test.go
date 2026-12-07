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

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

var fixedNow = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

type testHarness struct {
	app *App
	c   client.Client
	in  *bytes.Buffer
	out *bytes.Buffer
	err *bytes.Buffer
}

func newTestHarness(t *testing.T, defaultNS string, funcs interceptor.Funcs, objs ...client.Object) *testHarness {
	t.Helper()
	scheme := NewScheme()
	builder := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(
			&voltrashv1alpha1.TrashedVolume{},
			&corev1.PersistentVolume{},
			&corev1.PersistentVolumeClaim{},
		).
		WithObjects(objs...)
	if funcs.Patch != nil || funcs.Delete != nil || funcs.Create != nil || funcs.Get != nil || funcs.List != nil {
		builder = builder.WithInterceptorFuncs(funcs)
	}
	c := builder.Build()

	inBuf := &bytes.Buffer{}
	outBuf := &bytes.Buffer{}
	errBuf := &bytes.Buffer{}

	app := &App{
		ClientFactory: func(GlobalOptions) (client.Client, string, error) {
			return c, defaultNS, nil
		},
		In:           inBuf,
		Out:          outBuf,
		Err:          errBuf,
		Now:          func() time.Time { return fixedNow },
		PollInterval: 2 * time.Millisecond,
		Version:      VersionInfo{Version: "v0.2.0-test", Commit: "abc1234", Date: "2026-12-10"},
		Scheme:       scheme,
	}
	return &testHarness{app: app, c: c, in: inBuf, out: outBuf, err: errBuf}
}

func makeNS(name string, uid types.UID, terminating bool) *corev1.Namespace {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			UID:  uid,
		},
	}
	if terminating {
		ns.DeletionTimestamp = new(metav1.NewTime(fixedNow))
		ns.Finalizers = []string{"kubernetes"}
	}
	return ns
}

func makeTV(ns, name, claim, pv, sc, capStr string, uid types.UID, trashedAt, expireAt time.Time, phase voltrashv1alpha1.TrashedVolumePhase) *voltrashv1alpha1.TrashedVolume {
	return &voltrashv1alpha1.TrashedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      name,
			UID:       uid,
		},
		Spec: voltrashv1alpha1.TrashedVolumeSpec{
			ClaimName:        claim,
			VolumeName:       pv,
			Capacity:         resource.MustParse(capStr),
			StorageClassName: sc,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:       corev1.PersistentVolumeFilesystem,
			TrashedAt:        metav1.NewTime(trashedAt),
			ExpireAt:         metav1.NewTime(expireAt),
		},
		Status: voltrashv1alpha1.TrashedVolumeStatus{
			Phase:    phase,
			ExpireAt: new(metav1.NewTime(expireAt)),
		},
	}
}

func makeTrashedPV(pvName, origNS, origClaim string, origClaimUID, nsUID types.UID, tvName, tvUID string, expireAt time.Time) *corev1.PersistentVolume {
	ann := map[string]string{
		trash.AnnotationOriginalReclaimPolicy: string(corev1.PersistentVolumeReclaimDelete),
		trash.AnnotationTrashedAt:             fixedNow.Add(-24 * time.Hour).Format(time.RFC3339),
		trash.AnnotationExpireAt:              expireAt.Format(time.RFC3339),
		trash.AnnotationClaimUID:              string(origClaimUID),
	}
	if nsUID != "" {
		ann[trash.AnnotationNamespaceUID] = string(nsUID)
	}
	if tvName != "" {
		ann[trash.AnnotationTrashedVolume] = tvName
	}
	if tvUID != "" {
		ann[trash.AnnotationTrashedVolumeUID] = tvUID
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:            pvName,
			ResourceVersion: "100",
			Labels: map[string]string{
				trash.LabelManaged: trash.ValueTrue,
				trash.LabelTrash:   trash.ValueTrue,
			},
			Annotations: ann,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("10Gi"),
			},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              "standard",
			VolumeMode:                    new(corev1.PersistentVolumeFilesystem),
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  origNS,
				Name:       origClaim,
				UID:        origClaimUID,
			},
		},
		Status: corev1.PersistentVolumeStatus{
			Phase: corev1.VolumeReleased,
		},
	}
}

func TestFormatRemaining(t *testing.T) {
	tests := []struct {
		name     string
		expireAt time.Time
		want     string
	}{
		{name: "zero", expireAt: time.Time{}, want: "-"},
		{name: "expired-past", expireAt: fixedNow.Add(-5 * time.Minute), want: "EXPIRED"},
		{name: "expired-exact", expireAt: fixedNow, want: "EXPIRED"},
		{name: "subsecond", expireAt: fixedNow.Add(300 * time.Millisecond), want: "1s"},
		{name: "seconds", expireAt: fixedNow.Add(42 * time.Second), want: "42s"},
		{name: "minutes", expireAt: fixedNow.Add(45*time.Minute + 20*time.Second), want: "45m"},
		{name: "hours-exact", expireAt: fixedNow.Add(3 * time.Hour), want: "3h"},
		{name: "hours-minutes", expireAt: fixedNow.Add(5*time.Hour + 20*time.Minute), want: "5h20m"},
		{name: "days-exact", expireAt: fixedNow.Add(7 * 24 * time.Hour), want: "7d"},
		{name: "days-hours", expireAt: fixedNow.Add(6*24*time.Hour + 12*time.Hour + 30*time.Minute), want: "6d12h"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatRemaining(tc.expireAt, fixedNow); got != tc.want {
				t.Fatalf("formatRemaining() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestVersionAndRootHelp(t *testing.T) {
	t.Run("root-help-default", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{})
		if err := h.app.Run(context.Background(), nil); err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if !strings.Contains(h.out.String(), "recover-orphan") {
			t.Fatalf("expected usage to list subcommands, got:\n%s", h.out.String())
		}
	})

	t.Run("help-subcommand", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{})
		if err := h.app.Run(context.Background(), []string{"help", "restore"}); err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if !strings.Contains(h.out.String(), "--as") {
			t.Fatalf("expected restore help, got:\n%s", h.out.String())
		}
	})

	t.Run("unknown-command", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{})
		err := h.app.Run(context.Background(), []string{"bogus"})
		if err == nil || !strings.Contains(err.Error(), "unknown command") {
			t.Fatalf("expected unknown command error, got %v", err)
		}
	})

	t.Run("version-text-and-json-and-yaml", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{})
		if err := h.app.Run(context.Background(), []string{"version"}); err != nil {
			t.Fatalf("version error = %v", err)
		}
		if !strings.Contains(h.out.String(), "kubectl-voltrash v0.2.0-test (commit: abc1234, date: 2026-12-10)") {
			t.Fatalf("unexpected version output: %q", h.out.String())
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"version", "-o", "json"}); err != nil {
			t.Fatalf("version -o json error = %v", err)
		}
		var ver VersionInfo
		if err := json.Unmarshal(h.out.Bytes(), &ver); err != nil {
			t.Fatalf("unmarshal version json: %v", err)
		}
		if ver.Version != "v0.2.0-test" || ver.Commit != "abc1234" {
			t.Fatalf("unexpected version json: %+v", ver)
		}

		h.out.Reset()
		if err := h.app.Run(context.Background(), []string{"version", "-o", "yaml"}); err != nil {
			t.Fatalf("version -o yaml error = %v", err)
		}
		if !strings.Contains(h.out.String(), "version: v0.2.0-test") {
			t.Fatalf("unexpected version yaml:\n%s", h.out.String())
		}
	})

	t.Run("version-flag-dev-default", func(t *testing.T) {
		h := newTestHarness(t, "default", interceptor.Funcs{})
		h.app.Version = VersionInfo{Version: "dev", Commit: "none", Date: "unknown"}
		if err := h.app.Run(context.Background(), []string{"--version"}); err != nil {
			t.Fatalf("--version error = %v", err)
		}
		if got := strings.TrimSpace(h.out.String()); got != "kubectl-voltrash dev" {
			t.Fatalf("got %q, want %q", got, "kubectl-voltrash dev")
		}
	})
}
