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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"sigs.k8s.io/yaml"
)

const (
	outputTable = "table"
	outputWide  = "wide"
	outputJSON  = "json"
	outputYAML  = "yaml"

	dashPlaceholder = "-"
)

func normalizeOutput(raw string, allowWide bool) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", outputTable:
		return outputTable, nil
	case outputWide:
		if !allowWide {
			return "", fmt.Errorf("unsupported output format %q (expected table, json, or yaml)", raw)
		}
		return outputWide, nil
	case outputJSON:
		return outputJSON, nil
	case outputYAML:
		return outputYAML, nil
	default:
		if allowWide {
			return "", fmt.Errorf("unsupported output format %q (expected table, wide, json, or yaml)", raw)
		}
		return "", fmt.Errorf("unsupported output format %q (expected table, json, or yaml)", raw)
	}
}

// sanitizeTerminal replaces control characters (including ANSI ESC, CR, LF, TAB)
// so untrusted cluster strings cannot break tabwriter alignment or spoof prompts.
func sanitizeTerminal(s string) string {
	if s == "" {
		return ""
	}
	clean := true
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			clean = false
			break
		}
	}
	if clean {
		return s
	}
	const (
		stateNormal = iota
		stateEsc
		stateCSI
		stateOSC
	)
	var b strings.Builder
	b.Grow(len(s))
	state := stateNormal
	for _, r := range s {
		switch state {
		case stateEsc:
			switch r {
			case '[':
				state = stateCSI
			case ']':
				state = stateOSC
			default:
				state = stateNormal
			}
			continue
		case stateCSI:
			if r >= 0x40 && r <= 0x7e {
				state = stateNormal
			}
			continue
		case stateOSC:
			switch r {
			case 0x07:
				state = stateNormal
			case 0x1b:
				state = stateEsc
			}
			continue
		}
		if r == 0x1b {
			state = stateEsc
			continue
		}
		if r == '\t' || r == '\n' || r == '\r' {
			b.WriteByte(' ')
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func formatRemaining(expireAt, now time.Time) string {
	if expireAt.IsZero() {
		return dashPlaceholder
	}
	rem := expireAt.Sub(now)
	if rem <= 0 {
		return "EXPIRED"
	}
	const day = 24 * time.Hour
	days := rem / day
	hours := (rem % day) / time.Hour
	mins := (rem % time.Hour) / time.Minute
	secs := (rem % time.Minute) / time.Second

	switch {
	case days > 0:
		if hours > 0 {
			return fmt.Sprintf("%dd%dh", days, hours)
		}
		return fmt.Sprintf("%dd", days)
	case hours > 0:
		if mins > 0 {
			return fmt.Sprintf("%dh%dm", hours, mins)
		}
		return fmt.Sprintf("%dh", hours)
	case mins > 0:
		return fmt.Sprintf("%dm", mins)
	default:
		secs = max(secs, 1)
		return fmt.Sprintf("%ds", secs)
	}
}

func formatRFC3339(t time.Time) string {
	if t.IsZero() {
		return dashPlaceholder
	}
	return t.UTC().Truncate(time.Second).Format(time.RFC3339)
}

func valueOrDash(s string) string {
	if s == "" {
		return dashPlaceholder
	}
	return sanitizeTerminal(s)
}

func newTableWriter(out io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(out, 0, 8, 3, ' ', 0)
}

func writeTableRow(tw *tabwriter.Writer, cols ...string) error {
	for i, c := range cols {
		if i > 0 {
			if _, err := tw.Write([]byte{'\t'}); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(tw, c); err != nil {
			return err
		}
	}
	_, err := tw.Write([]byte{'\n'})
	return err
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func writeYAML(out io.Writer, v any) error {
	data, err := yaml.Marshal(v)
	if err != nil {
		return err
	}
	_, err = out.Write(data)
	return err
}

func confirmPrompt(in io.Reader, errOut io.Writer, warningLines []string, prompt string) error {
	for _, line := range warningLines {
		if _, err := fmt.Fprintln(errOut, sanitizeTerminal(line)); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(errOut, "%s [y/N]: ", sanitizeTerminal(prompt)); err != nil {
		return err
	}
	if in == nil {
		return errors.New("aborted: confirmation requires input on stdin (pass --yes/-y to skip prompt)")
	}
	reader := bufio.NewReader(in)
	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	trimmed := strings.TrimSpace(line)
	if errors.Is(err, io.EOF) && trimmed == "" {
		return errors.New("aborted: no confirmation received on stdin (pass --yes/-y for non-interactive use)")
	}
	answer := strings.ToLower(trimmed)
	if answer != "y" && answer != "yes" {
		return errors.New("aborted by user")
	}
	return nil
}

func pollUntil(ctx context.Context, interval time.Duration, check func(context.Context) (bool, error)) error {
	done, err := check(ctx)
	if err != nil || done {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			done, err := check(ctx)
			if err != nil || done {
				return err
			}
		}
	}
}
