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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sjson "k8s.io/apimachinery/pkg/runtime/serializer/json"
)

const (
	outputTable = "table"
	outputWide  = "wide"
	outputJSON  = "json"
	outputYAML  = "yaml"

	dashPlaceholder = "-"
)

func normalizeOutput(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", outputTable:
		return outputTable, nil
	case outputWide:
		return outputWide, nil
	case outputJSON:
		return outputJSON, nil
	case outputYAML:
		return outputYAML, nil
	default:
		return "", fmt.Errorf("unsupported output format %q (expected table, wide, json, or yaml)", raw)
	}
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
	return s
}

func writeTable(out io.Writer, headers []string, rows [][]string) error {
	tw := tabwriter.NewWriter(out, 0, 8, 3, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.Join(headers, "\t")); err != nil {
		return err
	}
	for _, row := range rows {
		if _, err := fmt.Fprintln(tw, strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func writeYAMLObject(out io.Writer, scheme *runtime.Scheme, obj runtime.Object) error {
	ser := k8sjson.NewSerializerWithOptions(k8sjson.DefaultMetaFactory, scheme, scheme, k8sjson.SerializerOptions{
		Yaml:   true,
		Pretty: true,
	})
	return ser.Encode(obj, out)
}

func writeYAMLValue(out io.Writer, scheme *runtime.Scheme, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return err
	}
	ser := k8sjson.NewSerializerWithOptions(k8sjson.DefaultMetaFactory, scheme, scheme, k8sjson.SerializerOptions{
		Yaml:   true,
		Pretty: true,
	})
	return ser.Encode(&unstructured.Unstructured{Object: m}, out)
}

func confirmPrompt(in io.Reader, errOut io.Writer, warningLines []string, prompt string) error {
	for _, line := range warningLines {
		if _, err := fmt.Fprintln(errOut, line); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(errOut, "%s [y/N]: ", prompt); err != nil {
		return err
	}
	if in == nil {
		return errors.New("aborted: confirmation requires interactive input (pass --yes/-y to skip prompt)")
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
	if answer != "y" && answer != flagYes {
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
