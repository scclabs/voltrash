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
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

func BenchmarkCLIList10k(b *testing.B) {
	objs := make([]runtime.Object, 0, 10000)
	for i := range 10000 {
		ns := fmt.Sprintf("ns-%03d", i%100)
		objs = append(objs, makeTV(ns, fmt.Sprintf("claim-%05d-abcd1234", i), fmt.Sprintf("claim-%05d", i),
			fmt.Sprintf("pv-%05d", i), "fast", "10Gi", types.UID(fmt.Sprintf("uid-%05d", i)),
			fixedNow.Add(-time.Hour), fixedNow.Add(72*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed))
	}
	fc := newFakeClient(fakeHooks{}, objs...)
	app := &App{
		ClientFactory: func(GlobalOptions) (Client, string, error) { return fc, "default", nil },
		Out:           io.Discard,
		Err:           io.Discard,
		Now:           func() time.Time { return fixedNow },
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := app.Run(ctx, []string{"list", "-A"}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCLIListOrphans10k(b *testing.B) {
	objs := make([]runtime.Object, 0, 10200)
	for i := range 100 {
		objs = append(objs, makeNS(fmt.Sprintf("ns-%03d", i), types.UID(fmt.Sprintf("ns-uid-%03d", i)), false))
	}
	for i := range 10000 {
		nsIdx := i % 100
		nsName := fmt.Sprintf("ns-%03d", nsIdx)
		nsUID := types.UID(fmt.Sprintf("ns-uid-%03d", nsIdx))
		pvName := fmt.Sprintf("pv-%05d", i)
		tvName := fmt.Sprintf("claim-%05d-abcd1234", i)
		if i%20 == 0 {
			// 5% orphaned (deleted namespace)
			objs = append(objs, makeTrashedPV(pvName, "deleted-ns", fmt.Sprintf("claim-%05d", i),
				types.UID(fmt.Sprintf("c-%05d", i)), "old-ns-uid", tvName, string(trash.AbandonedUID), fixedNow.Add(24*time.Hour)))
			continue
		}
		tvUID := types.UID(fmt.Sprintf("tv-uid-%05d", i))
		objs = append(objs, makeTV(nsName, tvName, fmt.Sprintf("claim-%05d", i), pvName, "fast", "10Gi", tvUID,
			fixedNow.Add(-time.Hour), fixedNow.Add(24*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed))
		objs = append(objs, makeTrashedPV(pvName, nsName, fmt.Sprintf("claim-%05d", i),
			types.UID(fmt.Sprintf("c-%05d", i)), nsUID, tvName, string(tvUID), fixedNow.Add(24*time.Hour)))
	}
	fc := newFakeClient(fakeHooks{}, objs...)
	app := &App{
		ClientFactory: func(GlobalOptions) (Client, string, error) { return fc, "default", nil },
		Out:           io.Discard,
		Err:           io.Discard,
		Now:           func() time.Time { return fixedNow },
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := app.Run(ctx, []string{"list", "--orphans"}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCLIPurgeAll1k(b *testing.B) {
	objs := make([]runtime.Object, 0, 1000)
	for i := range 1000 {
		objs = append(objs, makeTV("demo", fmt.Sprintf("claim-%04d-abcd1234", i), fmt.Sprintf("claim-%04d", i),
			fmt.Sprintf("pv-%04d", i), "fast", "10Gi", types.UID(fmt.Sprintf("uid-%04d", i)),
			fixedNow.Add(-time.Hour), fixedNow.Add(72*time.Hour), voltrashv1alpha1.TrashedVolumePhaseTrashed))
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		fc := newFakeClient(fakeHooks{}, objs...)
		app := &App{
			ClientFactory: func(GlobalOptions) (Client, string, error) { return fc, "demo", nil },
			Out:           io.Discard,
			Err:           io.Discard,
			Now:           func() time.Time { return fixedNow },
		}
		b.StartTimer()
		if err := app.Run(ctx, []string{"purge", "--all", "-y"}); err != nil {
			b.Fatal(err)
		}
	}
}
