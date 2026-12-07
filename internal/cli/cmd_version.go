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

	"github.com/spf13/pflag"
)

var versionScope = flagScope{kube: true, output: true}

func (a *App) runVersion(opts GlobalOptions, args []string) error {
	fs := newSubcommandFlagSet(cmdVersion, &opts, versionScope)

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return a.printVersionUsage()
		}
		return err
	}
	if err := validatePreParsedGlobalFlags(cmdVersion, opts, versionScope); err != nil {
		return err
	}
	if pos := fs.Args(); len(pos) > 0 {
		return fmt.Errorf("unexpected arguments for version: %v", pos)
	}

	ver := a.Version
	if ver.Version == "" {
		ver.Version = "dev"
	}

	outFmt, err := normalizeOutput(opts.Output, false)
	if err != nil {
		return err
	}
	switch outFmt {
	case outputJSON:
		return writeJSON(a.Out, ver)
	case outputYAML:
		return writeYAML(a.Out, ver)
	default:
		var parts []string
		if ver.Commit != "" && ver.Commit != "none" {
			parts = append(parts, "commit: "+ver.Commit)
		}
		if ver.Date != "" && ver.Date != "unknown" {
			parts = append(parts, "date: "+ver.Date)
		}
		if len(parts) == 0 {
			_, err = fmt.Fprintf(a.Out, "kubectl-voltrash %s\n", ver.Version)
			return err
		}
		_, err = fmt.Fprintf(a.Out, "kubectl-voltrash %s (%s)\n", ver.Version, strings.Join(parts, ", "))
		return err
	}
}

func (a *App) printVersionUsage() error {
	const usage = `Print the kubectl-voltrash CLI version.

Usage:
  kubectl voltrash version [flags]

Flags:
  -o, --output string        Output format (table|json|yaml)
`
	_, err := io.WriteString(a.Out, usage)
	return err
}
