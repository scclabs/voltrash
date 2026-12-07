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
	"flag"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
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

	jsonFieldSpec = "spec"

	errFmtGetTrashedVolume   = "get trashedvolume %s/%s: %w"
	errFmtPatchTrashedVolume = "patch trashedvolume %s/%s: %w"

	maxRestoreMetadataEntries  = 32
	maxRestoreAnnotationLength = 1024
)

var reservedMetadataPrefixes = []string{
	"voltrash.scclabs.dev/",
	"kubernetes.io/",
	"k8s.io/",
	"pv.kubernetes.io/",
	"volume.kubernetes.io/",
	"volume.beta.kubernetes.io/",
}

type boolFlag interface {
	IsBoolFlag() bool
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

func bindGlobalFlags(fs *flag.FlagSet, opts *GlobalOptions) {
	fs.StringVar(&opts.Kubeconfig, "kubeconfig", opts.Kubeconfig, "Path to the kubeconfig file")
	fs.StringVar(&opts.Context, "context", opts.Context, "Name of the kubeconfig context to use")
	fs.StringVar(&opts.Namespace, "namespace", opts.Namespace, "Kubernetes namespace")
	fs.StringVar(&opts.Namespace, "n", opts.Namespace, "Kubernetes namespace (shorthand)")
	fs.BoolVar(&opts.AllNamespaces, "all-namespaces", opts.AllNamespaces, "Operate across all namespaces")
	fs.BoolVar(&opts.AllNamespaces, "A", opts.AllNamespaces, "Operate across all namespaces (shorthand)")
	fs.StringVar(&opts.Output, "output", opts.Output, "Output format (table|wide|json|yaml)")
	fs.StringVar(&opts.Output, "o", opts.Output, "Output format (shorthand)")
}

func validatePositiveTimeout(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("--timeout must be positive, got %s", d)
	}
	return nil
}

// parseLeadingFlags parses flags appearing before the first positional argument
// (such as a subcommand name), leaving that argument and everything after it unparsed.
func parseLeadingFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	cur := args
	for len(cur) > 0 {
		tok := cur[0]
		if tok == "--" {
			return cur[1:], nil
		}
		if tok == "-" || !strings.HasPrefix(tok, "-") {
			return cur, nil
		}
		step, err := parseOneFlag(fs, cur)
		if err != nil {
			return nil, err
		}
		cur = cur[step:]
	}
	return nil, nil
}

// parseInterspersed parses flags anywhere in args (before, between, or after
// positional arguments), stopping flag parsing at "--".
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	cur := args
	for len(cur) > 0 {
		tok := cur[0]
		if tok == "--" {
			positional = append(positional, cur[1:]...)
			break
		}
		if tok == "-" || !strings.HasPrefix(tok, "-") {
			positional = append(positional, tok)
			cur = cur[1:]
			continue
		}
		step, err := parseOneFlag(fs, cur)
		if err != nil {
			return nil, err
		}
		cur = cur[step:]
	}
	return positional, nil
}

func parseOneFlag(fs *flag.FlagSet, cur []string) (int, error) {
	tok := cur[0]
	trimmed, ok := strings.CutPrefix(tok, "--")
	if !ok {
		trimmed = strings.TrimPrefix(tok, "-")
	}
	name, _, hasEq := strings.Cut(trimmed, "=")
	f := fs.Lookup(name)
	if f == nil {
		// Delegate to stdlib flag for standard error formatting and -h/--help detection.
		return 0, fs.Parse(cur)
	}
	isBool := false
	if bf, ok := f.Value.(boolFlag); ok && bf.IsBoolFlag() {
		isBool = true
	}
	if hasEq || isBool {
		if err := fs.Parse(cur[:1]); err != nil {
			return 0, err
		}
		return 1, nil
	}
	if len(cur) < 2 {
		return 0, fs.Parse(cur)
	}
	if err := fs.Parse(cur[:2]); err != nil {
		return 0, err
	}
	return 2, nil
}

func isReservedMetadataKey(key string) bool {
	for _, prefix := range reservedMetadataPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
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
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return nil, fmt.Errorf("invalid %s key %q: %s", kind, key, strings.Join(errs, "; "))
		}
		if isReservedMetadataKey(key) {
			return nil, fmt.Errorf("%s key %q uses a reserved prefix", kind, key)
		}
		if isLabel {
			if errs := validation.IsValidLabelValue(val); len(errs) > 0 {
				return nil, fmt.Errorf("invalid label value for %q: %s", key, strings.Join(errs, "; "))
			}
		} else if len(val) > maxRestoreAnnotationLength {
			return nil, fmt.Errorf("annotation value for %q exceeds maximum length of %d bytes", key, maxRestoreAnnotationLength)
		}
		out[key] = val
		if len(out) > maxRestoreMetadataEntries {
			return nil, fmt.Errorf("at most %d %ss may be specified", maxRestoreMetadataEntries, kind)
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
