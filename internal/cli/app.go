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

// Package cli implements the kubectl-voltrash CLI plugin commands.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/spf13/pflag"
)

const (
	defaultNamespaceName = "default"
	defaultPollInterval  = 500 * time.Millisecond
)

// GlobalOptions holds kubeconfig, scoping, and output options accepted across commands.
type GlobalOptions struct {
	Kubeconfig    string
	Context       string
	Namespace     string
	AllNamespaces bool
	Output        string
}

// VersionInfo describes build-time CLI version metadata.
type VersionInfo struct {
	Version string `json:"version"`
	Commit  string `json:"commit,omitempty"`
	Date    string `json:"date,omitempty"`
}

// ClientFactory builds a zero-discovery Kubernetes API client and resolves the default namespace.
type ClientFactory func(GlobalOptions) (Client, string, error)

// App encapsulates dependencies and I/O streams for kubectl-voltrash.
type App struct {
	ClientFactory ClientFactory
	In            io.Reader
	Out           io.Writer
	Err           io.Writer
	Now           func() time.Time
	PollInterval  time.Duration
	Version       VersionInfo
}

// NewApp creates an App wired with production defaults.
func NewApp(in io.Reader, out, errOut io.Writer, ver VersionInfo) *App {
	return &App{
		ClientFactory: defaultClientFactory,
		In:            in,
		Out:           out,
		Err:           errOut,
		Now:           time.Now,
		PollInterval:  defaultPollInterval,
		Version:       ver,
	}
}

func (a *App) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *App) pollInterval() time.Duration {
	if a.PollInterval > 0 {
		return a.PollInterval
	}
	return defaultPollInterval
}

func (a *App) getClient(opts GlobalOptions) (Client, string, error) {
	if a.ClientFactory == nil {
		return nil, "", errors.New("kubernetes client factory is not configured")
	}
	return a.ClientFactory(opts)
}

func resolveNamespace(opts GlobalOptions, defaultNS string) string {
	if opts.Namespace != "" {
		return opts.Namespace
	}
	if defaultNS != "" {
		return defaultNS
	}
	return defaultNamespaceName
}

// Run parses command-line arguments and executes the requested subcommand.
func (a *App) Run(ctx context.Context, args []string) error {
	var opts GlobalOptions
	var showVersion bool

	rootFS := pflag.NewFlagSet("kubectl-voltrash", pflag.ContinueOnError)
	rootFS.SetOutput(io.Discard)
	// Stop parsing flags at the first positional argument (the subcommand) so
	// command-specific flags are handled by the subcommand's FlagSet.
	rootFS.SetInterspersed(false)
	rootFS.StringVar(&opts.Kubeconfig, "kubeconfig", "", "Path to the kubeconfig file")
	rootFS.StringVar(&opts.Context, "context", "", "Name of the kubeconfig context to use")
	rootFS.StringVarP(&opts.Namespace, "namespace", "n", "", "Kubernetes namespace")
	rootFS.BoolVarP(&opts.AllNamespaces, "all-namespaces", "A", false, "Operate across all namespaces")
	rootFS.StringVarP(&opts.Output, "output", "o", "", "Output format")
	rootFS.BoolVar(&showVersion, cmdVersion, false, "Print CLI version")

	if err := rootFS.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printRootUsage()
		}
		return err
	}
	rest := rootFS.Args()
	if showVersion {
		if len(rest) > 0 {
			return fmt.Errorf("unexpected arguments with --version: %v", rest)
		}
		return a.runVersion(opts, nil)
	}
	if len(rest) == 0 {
		return a.printRootUsage()
	}

	subcmd := rest[0]
	subArgs := rest[1:]
	if subcmd == "help" {
		if len(subArgs) == 0 || subArgs[0] == "help" {
			return a.printRootUsage()
		}
		if len(subArgs) > 1 {
			return fmt.Errorf("unexpected arguments for help: %v", subArgs[1:])
		}
		subcmd = subArgs[0]
		subArgs = []string{"--help"}
	}

	switch subcmd {
	case cmdList, "ls":
		return a.runList(ctx, opts, subArgs)
	case cmdRestore:
		return a.runRestore(ctx, opts, subArgs)
	case cmdExtend:
		return a.runExtend(ctx, opts, subArgs)
	case cmdPurge:
		return a.runPurge(ctx, opts, subArgs)
	case cmdHardDelete:
		return a.runHardDelete(ctx, opts, subArgs)
	case cmdRecoverOrphan:
		return a.runRecoverOrphan(ctx, opts, subArgs)
	case cmdVersion:
		return a.runVersion(opts, subArgs)
	default:
		return fmt.Errorf("unknown command %q (run 'kubectl voltrash --help' for usage)", subcmd)
	}
}

func (a *App) printRootUsage() error {
	const usage = `kubectl-voltrash manages Kubernetes volumes protected by the voltrash operator.

Usage:
  kubectl voltrash [global flags] <command> [command flags] [args]

Commands:
  list (ls)        List trashed volumes (or orphaned trashed PVs with --orphans)
  restore          Restore a trashed volume to a PersistentVolumeClaim
  extend           Extend the retention expiration of a trashed volume
  purge            Permanently purge one or all trashed volumes
  hard-delete      Safely opt a PVC out of trash and hard-delete it
  recover-orphan   Cluster-admin recovery for an orphaned Released trashed PV
  version          Print the kubectl-voltrash version

Global Flags:
  --kubeconfig string        Path to kubeconfig file
  --context string           Kubeconfig context name
  -n, --namespace string     Kubernetes namespace (where supported)
  -A, --all-namespaces       Operate across all namespaces (where supported)
  -o, --output string        Output format (where supported)

Run 'kubectl voltrash <command> --help' for command-specific flags and usage.
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
