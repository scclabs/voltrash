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
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/scclabs/voltrash/internal/trash"
)

const (
	cmdList          = "list"
	cmdRestore       = "restore"
	cmdExtend        = "extend"
	cmdPurge         = "purge"
	cmdHardDelete    = "hard-delete"
	cmdRecoverOrphan = "recover-orphan"
	cmdVersion       = "version"

	flagWait       = "wait"
	flagTimeout    = "timeout"
	flagYes        = "yes"
	flagLabel      = "label"
	flagAnnotation = "annotation"
	flagChunkSize  = "chunk-size"

	jsonFieldMetadata = "metadata"
	jsonFieldSpec     = "spec"
	jsonFieldRestore  = "restore"
	jsonFieldPurge    = "purge"

	errFmtGetTrashedVolume   = "get trashedvolume %s/%s: %w"
	errFmtPatchTrashedVolume = "patch trashedvolume %s/%s: %w"
)

type flagScope struct {
	kube      bool
	namespace bool
	allNS     bool
	output    bool
}

func newSubcommandFlagSet(name string, opts *GlobalOptions, scope flagScope) *pflag.FlagSet {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.SetInterspersed(true)
	if scope.kube {
		fs.StringVar(&opts.Kubeconfig, "kubeconfig", opts.Kubeconfig, "Path to the kubeconfig file")
		fs.StringVar(&opts.Context, "context", opts.Context, "Name of the kubeconfig context to use")
	}
	if scope.namespace {
		fs.StringVarP(&opts.Namespace, "namespace", "n", opts.Namespace, "Kubernetes namespace")
	}
	if scope.allNS {
		fs.BoolVarP(&opts.AllNamespaces, "all-namespaces", "A", opts.AllNamespaces, "Operate across all namespaces")
	}
	if scope.output {
		fs.StringVarP(&opts.Output, "output", "o", opts.Output, "Output format")
	}
	return fs
}

// validatePreParsedGlobalFlags rejects global flags supplied before a subcommand
// when that subcommand does not support them.
func validatePreParsedGlobalFlags(cmdName string, opts GlobalOptions, scope flagScope) error {
	if !scope.namespace && opts.Namespace != "" {
		return fmt.Errorf("--namespace is not supported for %s", cmdName)
	}
	if !scope.allNS && opts.AllNamespaces {
		return fmt.Errorf("--all-namespaces is not supported for %s", cmdName)
	}
	if !scope.output && opts.Output != "" {
		return fmt.Errorf("--output is not supported for %s", cmdName)
	}
	if opts.Namespace != "" && opts.AllNamespaces {
		return errors.New("--namespace and --all-namespaces cannot be used together")
	}
	return nil
}

func validatePositiveTimeout(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("--timeout must be positive, got %s", d)
	}
	return nil
}

func validateChunkSize(chunkSize int64) error {
	if chunkSize <= 0 {
		return fmt.Errorf("--chunk-size must be positive, got %d", chunkSize)
	}
	return nil
}

func parseMetadataEntries(raw []string, isLabel bool) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	kind := flagAnnotation
	if isLabel {
		kind = flagLabel
	}
	out := make(map[string]string, len(raw))
	for _, entry := range raw {
		key, val, ok := strings.Cut(entry, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("invalid %s %q: expected key=value", kind, entry)
		}
		out[key] = val
	}
	if isLabel {
		if err := trash.ValidateRestoreLabels(out); err != nil {
			return nil, err
		}
	} else {
		if err := trash.ValidateRestoreAnnotations(out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func validateClaimName(name string) error {
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return fmt.Errorf("invalid claim name %q: %s", name, strings.Join(errs, "; "))
	}
	return nil
}

func validateNamespaceName(name string) error {
	if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
		return fmt.Errorf("invalid namespace %q: %s", name, strings.Join(errs, "; "))
	}
	return nil
}

func buildPreconditionMeta(rv string, uid types.UID) map[string]any {
	if rv == "" && uid == "" {
		return nil
	}
	m := make(map[string]any, 2)
	if rv != "" {
		m["resourceVersion"] = rv
	}
	if uid != "" {
		m["uid"] = string(uid)
	}
	return m
}
