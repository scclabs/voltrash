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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
)

const (
	defaultCLIQPS       = 50
	defaultCLIBurst     = 100
	defaultChunkSize    = 500
	trashedVolumesRes   = "trashedvolumes"
	metaListAcceptValue = "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"
)

// Client is a lightweight, zero-discovery Kubernetes API client covering only
// the four static resources used by kubectl-voltrash (PV, PVC, Namespace, and
// TrashedVolume). Avoiding controller-runtime's dynamic REST mapper removes
// startup discovery HTTP roundtrips and shrinks the CLI binary.
type Client interface {
	GetPV(ctx context.Context, name string) (*corev1.PersistentVolume, error)
	ListPVs(ctx context.Context, opts metav1.ListOptions) (*corev1.PersistentVolumeList, error)
	PatchPV(ctx context.Context, name string, patch []byte) (*corev1.PersistentVolume, error)
	WatchPV(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)

	GetPVC(ctx context.Context, ns, name string) (*corev1.PersistentVolumeClaim, error)
	CreatePVC(ctx context.Context, ns string, pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error)
	PatchPVC(ctx context.Context, ns, name string, patch []byte) (*corev1.PersistentVolumeClaim, error)
	DeletePVC(ctx context.Context, ns, name string, opts metav1.DeleteOptions) error
	WatchPVC(ctx context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error)

	GetNamespace(ctx context.Context, name string) (*corev1.Namespace, error)
	ListNamespaceMeta(ctx context.Context, opts metav1.ListOptions) (*metav1.PartialObjectMetadataList, error)

	GetTrashedVolume(ctx context.Context, ns, name string) (*voltrashv1alpha1.TrashedVolume, error)
	ListTrashedVolumes(ctx context.Context, ns string, opts metav1.ListOptions) (*voltrashv1alpha1.TrashedVolumeList, error)
	PatchTrashedVolume(ctx context.Context, ns, name string, patch []byte) (*voltrashv1alpha1.TrashedVolume, error)
	DeleteTrashedVolume(ctx context.Context, ns, name string, opts metav1.DeleteOptions) error
	WatchTrashedVolumes(ctx context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error)
}

var (
	cliScheme     = newCLIScheme()
	cliCodecs     = serializer.NewCodecFactory(cliScheme)
	cliParamCodec = runtime.NewParameterCodec(cliScheme)
)

func newCLIScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	metav1.AddToGroupVersion(s, corev1.SchemeGroupVersion)
	utilruntime.Must(metav1.AddMetaToScheme(s))
	utilruntime.Must(voltrashv1alpha1.AddToScheme(s))
	return s
}

type kubeClient struct {
	core     corev1client.CoreV1Interface
	metaREST rest.Interface
	vt       rest.Interface
}

func defaultClientFactory(opts GlobalOptions) (Client, string, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if opts.Kubeconfig != "" {
		loadingRules.ExplicitPath = opts.Kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if opts.Context != "" {
		overrides.CurrentContext = opts.Context
	}
	kubeCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	restCfg, err := kubeCfg.ClientConfig()
	if err != nil {
		return nil, "", fmt.Errorf("load kubeconfig: %w", err)
	}
	if restCfg.QPS <= 0 {
		restCfg.QPS = defaultCLIQPS
	}
	if restCfg.Burst <= 0 {
		restCfg.Burst = defaultCLIBurst
	}
	defaultNS, _, err := kubeCfg.Namespace()
	if err != nil || defaultNS == "" {
		defaultNS = defaultNamespaceName
	}

	httpClient, err := rest.HTTPClientFor(restCfg)
	if err != nil {
		return nil, "", fmt.Errorf("create http client: %w", err)
	}
	coreClient, err := corev1client.NewForConfigAndClient(restCfg, httpClient)
	if err != nil {
		return nil, "", fmt.Errorf("create corev1 client: %w", err)
	}

	// Dedicated core/v1 REST client backed by cliCodecs (which registers
	// meta.k8s.io/v1 PartialObjectMetadataList) so ListNamespaceMeta decodes
	// PartialObjectMetadataList responses cleanly on real API servers.
	metaCfg := rest.CopyConfig(restCfg)
	metaCfg.GroupVersion = &corev1.SchemeGroupVersion
	metaCfg.APIPath = "/api"
	metaCfg.ContentType = runtime.ContentTypeJSON
	metaCfg.NegotiatedSerializer = cliCodecs.WithoutConversion()
	metaREST, err := rest.RESTClientForConfigAndClient(metaCfg, httpClient)
	if err != nil {
		return nil, "", fmt.Errorf("create metadata REST client: %w", err)
	}

	vtCfg := rest.CopyConfig(restCfg)
	vtCfg.GroupVersion = &voltrashv1alpha1.GroupVersion
	vtCfg.APIPath = "/apis"
	vtCfg.ContentType = runtime.ContentTypeJSON
	vtCfg.NegotiatedSerializer = cliCodecs.WithoutConversion()
	vtREST, err := rest.RESTClientForConfigAndClient(vtCfg, httpClient)
	if err != nil {
		return nil, "", fmt.Errorf("create voltrash REST client: %w", err)
	}

	return &kubeClient{
		core:     coreClient,
		metaREST: metaREST,
		vt:       vtREST,
	}, defaultNS, nil
}

func (c *kubeClient) GetPV(ctx context.Context, name string) (*corev1.PersistentVolume, error) {
	return c.core.PersistentVolumes().Get(ctx, name, metav1.GetOptions{})
}

func (c *kubeClient) ListPVs(ctx context.Context, opts metav1.ListOptions) (*corev1.PersistentVolumeList, error) {
	return c.core.PersistentVolumes().List(ctx, opts)
}

func (c *kubeClient) PatchPV(ctx context.Context, name string, patch []byte) (*corev1.PersistentVolume, error) {
	return c.core.PersistentVolumes().Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
}

func (c *kubeClient) WatchPV(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	return c.core.PersistentVolumes().Watch(ctx, opts)
}

func (c *kubeClient) GetPVC(ctx context.Context, ns, name string) (*corev1.PersistentVolumeClaim, error) {
	return c.core.PersistentVolumeClaims(ns).Get(ctx, name, metav1.GetOptions{})
}

func (c *kubeClient) CreatePVC(ctx context.Context, ns string, pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	return c.core.PersistentVolumeClaims(ns).Create(ctx, pvc, metav1.CreateOptions{})
}

func (c *kubeClient) PatchPVC(ctx context.Context, ns, name string, patch []byte) (*corev1.PersistentVolumeClaim, error) {
	return c.core.PersistentVolumeClaims(ns).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
}

func (c *kubeClient) DeletePVC(ctx context.Context, ns, name string, opts metav1.DeleteOptions) error {
	return c.core.PersistentVolumeClaims(ns).Delete(ctx, name, opts)
}

func (c *kubeClient) WatchPVC(ctx context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error) {
	return c.core.PersistentVolumeClaims(ns).Watch(ctx, opts)
}

func (c *kubeClient) GetNamespace(ctx context.Context, name string) (*corev1.Namespace, error) {
	return c.core.Namespaces().Get(ctx, name, metav1.GetOptions{})
}

func (c *kubeClient) ListNamespaceMeta(ctx context.Context, opts metav1.ListOptions) (*metav1.PartialObjectMetadataList, error) {
	out := &metav1.PartialObjectMetadataList{}
	err := c.metaREST.Get().
		Resource("namespaces").
		SetHeader("Accept", metaListAcceptValue).
		VersionedParams(&opts, cliParamCodec).
		Do(ctx).
		Into(out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *kubeClient) GetTrashedVolume(ctx context.Context, ns, name string) (*voltrashv1alpha1.TrashedVolume, error) {
	out := &voltrashv1alpha1.TrashedVolume{}
	err := c.vt.Get().
		Namespace(ns).
		Resource(trashedVolumesRes).
		Name(name).
		Do(ctx).
		Into(out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *kubeClient) ListTrashedVolumes(ctx context.Context, ns string, opts metav1.ListOptions) (*voltrashv1alpha1.TrashedVolumeList, error) {
	out := &voltrashv1alpha1.TrashedVolumeList{}
	req := c.vt.Get().Resource(trashedVolumesRes).VersionedParams(&opts, cliParamCodec)
	if ns != "" {
		req = req.Namespace(ns)
	}
	if err := req.Do(ctx).Into(out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *kubeClient) PatchTrashedVolume(ctx context.Context, ns, name string, patch []byte) (*voltrashv1alpha1.TrashedVolume, error) {
	out := &voltrashv1alpha1.TrashedVolume{}
	err := c.vt.Patch(types.MergePatchType).
		Namespace(ns).
		Resource(trashedVolumesRes).
		Name(name).
		Body(patch).
		Do(ctx).
		Into(out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *kubeClient) DeleteTrashedVolume(ctx context.Context, ns, name string, opts metav1.DeleteOptions) error {
	return c.vt.Delete().
		Namespace(ns).
		Resource(trashedVolumesRes).
		Name(name).
		Body(&opts).
		Do(ctx).
		Error()
}

func (c *kubeClient) WatchTrashedVolumes(ctx context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error) {
	opts.Watch = true
	req := c.vt.Get().Resource(trashedVolumesRes).VersionedParams(&opts, cliParamCodec)
	if ns != "" {
		req = req.Namespace(ns)
	}
	return req.Watch(ctx)
}
