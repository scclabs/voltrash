//go:build e2e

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

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	voltrashv1alpha1 "github.com/scclabs/voltrash/api/v1alpha1"
	"github.com/scclabs/voltrash/internal/trash"
)

const (
	e2eRunLabelKey  = "voltrash-e2e-run"
	e2ePrefixFormat = "e2e-vt-%s"
)

var (
	e2eScheme     = runtime.NewScheme()
	e2eRepoRoot   string
	e2eManagerBin string
	e2eCLIBin     string
)

func init() {
	ctrl.SetLogger(zap.New(zap.WriteTo(io.Discard)))
	utilruntime.Must(corev1.AddToScheme(e2eScheme))
	utilruntime.Must(storagev1.AddToScheme(e2eScheme))
	utilruntime.Must(coordinationv1.AddToScheme(e2eScheme))
	utilruntime.Must(eventsv1.AddToScheme(e2eScheme))
	utilruntime.Must(voltrashv1alpha1.AddToScheme(e2eScheme))
}

func TestMain(m *testing.M) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve repo root: %v\n", err)
		os.Exit(1)
	}
	e2eRepoRoot = root

	tmpDir, err := os.MkdirTemp("", "voltrash-e2e-bin-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp bin dir: %v\n", err)
		os.Exit(1)
	}

	e2eManagerBin = os.Getenv("E2E_MANAGER_BIN")
	if e2eManagerBin == "" {
		e2eManagerBin = filepath.Join(tmpDir, "manager")
		if err := buildBinary(root, "./cmd", e2eManagerBin); err != nil {
			_ = os.RemoveAll(tmpDir)
			fmt.Fprintf(os.Stderr, "build manager binary: %v\n", err)
			os.Exit(1)
		}
	}

	e2eCLIBin = os.Getenv("E2E_CLI_BIN")
	if e2eCLIBin == "" {
		e2eCLIBin = filepath.Join(tmpDir, "kubectl-voltrash")
		if err := buildBinary(root, "./cmd/kubectl-voltrash", e2eCLIBin); err != nil {
			_ = os.RemoveAll(tmpDir)
			fmt.Fprintf(os.Stderr, "build kubectl-voltrash binary: %v\n", err)
			os.Exit(1)
		}
	}

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	os.Exit(code)
}

func buildBinary(repoRoot, pkg, outPath string) error {
	cmd := exec.Command("go", "build", "-trimpath", "-o", outPath, pkg)
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("go build %s failed: %w\n%s", pkg, err, string(out))
	}
	return nil
}

func newRunID(t *testing.T) string {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("generate run id: %v", err)
	}
	return hex.EncodeToString(b[:])
}

func eventually(t *testing.T, timeout, interval time.Duration, desc string, cond func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		lastErr = cond()
		if lastErr == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s: last error: %v", timeout, desc, lastErr)
		}
		time.Sleep(interval)
	}
}

func consistently(t *testing.T, duration, interval time.Duration, desc string, cond func() error) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for {
		if err := cond(); err != nil {
			t.Fatalf("condition %s failed during consistency window: %v", desc, err)
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(interval)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// syncBuffer is a goroutine-safe bytes.Buffer for capturing process logs.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// cliResult holds the captured output of a kubectl-voltrash invocation.
type cliResult struct {
	Stdout string
	Stderr string
	Err    error
}

func runCLI(t *testing.T, timeout time.Duration, kubeconfig, kubeContext string, args ...string) cliResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return runCLIWithContext(ctx, kubeconfig, kubeContext, args...)
}

func runCLIWithContext(ctx context.Context, kubeconfig, kubeContext string, args ...string) cliResult {
	fullArgs := make([]string, 0, len(args)+4)
	if kubeconfig != "" {
		fullArgs = append(fullArgs, "--kubeconfig", kubeconfig)
	}
	if kubeContext != "" {
		fullArgs = append(fullArgs, "--context", kubeContext)
	}
	fullArgs = append(fullArgs, args...)

	cmd := exec.CommandContext(ctx, e2eCLIBin, fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return cliResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
		Err:    err,
	}
}

func mustCLI(t *testing.T, timeout time.Duration, kubeconfig, kubeContext string, args ...string) string {
	t.Helper()
	res := runCLI(t, timeout, kubeconfig, kubeContext, args...)
	if res.Err != nil {
		t.Fatalf("kubectl-voltrash %v failed: %v\nstdout:\n%s\nstderr:\n%s",
			args, res.Err, res.Stdout, res.Stderr)
	}
	return res.Stdout
}

// assertNoDuplicateJSONKeys validates every JSON log line for syntax and unique
// object keys at all nesting levels, and checks there are no panic/runtime errors.
func assertNoDuplicateJSONKeys(t *testing.T, source, raw string) {
	t.Helper()
	jsonLines := 0
	scanner := bufio.NewScanner(strings.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.Contains(line, "panic:") || strings.Contains(line, "runtime error:") {
			t.Fatalf("%s line %d contains panic/runtime error: %s", source, lineNo, line)
		}
		if !strings.HasPrefix(line, "{") {
			continue
		}
		jsonLines++
		dec := json.NewDecoder(strings.NewReader(line))
		if err := validateJSONValueUniqueKeys(dec); err != nil {
			t.Fatalf("%s line %d invalid/duplicate JSON key: %v\nline: %s", source, lineNo, err, line)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan %s logs: %v", source, err)
	}
	if jsonLines == 0 {
		t.Fatalf("%s emitted zero JSON log lines", source)
	}
}

func validateJSONValueUniqueKeys(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyTok.(string)
			if !ok {
				return fmt.Errorf("expected string key, got %T", keyTok)
			}
			if _, dup := seen[key]; dup {
				return fmt.Errorf("duplicate key %q", key)
			}
			seen[key] = struct{}{}
			if err := validateJSONValueUniqueKeys(dec); err != nil {
				return err
			}
		}
		_, err := dec.Token()
		return err
	case '[':
		for dec.More() {
			if err := validateJSONValueUniqueKeys(dec); err != nil {
				return err
			}
		}
		_, err := dec.Token()
		return err
	default:
		return nil
	}
}

// faultRule defines an injectable HTTP failure rule for faultProxy.
type faultRule struct {
	Method       string
	PathContains string
	BodyContains string
	StatusCode   int
	Reason       metav1.StatusReason
	Message      string
	// Remaining > 0 injects that many times; < 0 injects indefinitely until cleared.
	Remaining int
	Hits      int
}

// faultProxy is an in-process HTTP reverse proxy in front of an envtest
// kube-apiserver that supports outage injection, active TCP/Watch teardown,
// artificial latency, and targeted Kubernetes API error responses.
type faultProxy struct {
	server    *http.Server
	ln        net.Listener
	upstream  *url.URL
	transport http.RoundTripper
	proxy     *httputil.ReverseProxy

	outage atomic.Bool
	delay  atomic.Int64 // nanoseconds

	rulesMu sync.Mutex
	rules   []*faultRule

	connMu sync.Mutex
	conns  map[net.Conn]struct{}
}

func newFaultProxy(t *testing.T, upstreamCfg *rest.Config) *faultProxy {
	t.Helper()
	upstreamURL, err := url.Parse(upstreamCfg.Host)
	if err != nil {
		t.Fatalf("parse upstream host %q: %v", upstreamCfg.Host, err)
	}
	transport, err := rest.TransportFor(upstreamCfg)
	if err != nil {
		t.Fatalf("build upstream transport: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fault proxy: %v", err)
	}

	p := &faultProxy{
		ln:        ln,
		upstream:  upstreamURL,
		transport: transport,
		conns:     make(map[net.Conn]struct{}),
	}

	rp := httputil.NewSingleHostReverseProxy(upstreamURL)
	rp.Transport = transport
	rp.FlushInterval = -1 // stream Watch events immediately
	rp.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		writeK8sStatus(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, err.Error())
	}
	p.proxy = rp

	p.server = &http.Server{
		Handler:           http.HandlerFunc(p.serveHTTP),
		ReadHeaderTimeout: 30 * time.Second,
		ConnState: func(c net.Conn, state http.ConnState) {
			p.connMu.Lock()
			defer p.connMu.Unlock()
			switch state {
			case http.StateNew, http.StateActive, http.StateIdle:
				p.conns[c] = struct{}{}
			case http.StateHijacked, http.StateClosed:
				delete(p.conns, c)
			}
		},
	}

	go func() {
		_ = p.server.Serve(ln)
	}()

	t.Cleanup(func() {
		p.Close()
	})
	return p
}

func (p *faultProxy) URL() string {
	return "http://" + p.ln.Addr().String()
}

func (p *faultProxy) Close() {
	p.DropActiveConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.server.Shutdown(ctx)
}

func (p *faultProxy) SetOutage(down bool) {
	p.outage.Store(down)
}

func (p *faultProxy) SetDelay(d time.Duration) {
	p.delay.Store(int64(d))
}

func (p *faultProxy) DropActiveConnections() {
	p.connMu.Lock()
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.connMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *faultProxy) AddRule(r *faultRule) {
	p.rulesMu.Lock()
	defer p.rulesMu.Unlock()
	p.rules = append(p.rules, r)
}

func (p *faultProxy) ClearRules() {
	p.rulesMu.Lock()
	defer p.rulesMu.Unlock()
	p.rules = nil
}

func (p *faultProxy) WriteKubeconfig(t *testing.T, dir string) string {
	t.Helper()
	cfg := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			"e2e": {Server: p.URL()},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"e2e": {},
		},
		Contexts: map[string]*clientcmdapi.Context{
			"e2e": {Cluster: "e2e", AuthInfo: "e2e", Namespace: "default"},
		},
		CurrentContext: "e2e",
	}
	path := filepath.Join(dir, "kubeconfig")
	if err := clientcmd.WriteToFile(cfg, path); err != nil {
		t.Fatalf("write kubeconfig %s: %v", path, err)
	}
	return path
}

func (p *faultProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if d := time.Duration(p.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-r.Context().Done():
			return
		}
	}
	if p.outage.Load() {
		writeK8sStatus(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, "injected API outage")
		return
	}

	if matched := p.matchRule(r); matched != nil {
		reason := matched.Reason
		if reason == "" {
			reason = metav1.StatusReasonInternalError
		}
		msg := matched.Message
		if msg == "" {
			msg = "injected fault"
		}
		writeK8sStatus(w, matched.StatusCode, reason, msg)
		return
	}

	p.proxy.ServeHTTP(w, r)
}

func (p *faultProxy) matchRule(r *http.Request) *faultRule {
	p.rulesMu.Lock()
	defer p.rulesMu.Unlock()
	if len(p.rules) == 0 {
		return nil
	}

	var bodyStr string
	var bodyRead bool
	for _, rule := range p.rules {
		if rule.Remaining == 0 {
			continue
		}
		if rule.Method != "" && r.Method != rule.Method {
			continue
		}
		if rule.PathContains != "" && !strings.Contains(r.URL.RequestURI(), rule.PathContains) {
			continue
		}
		if rule.BodyContains != "" {
			if !bodyRead {
				bodyRead = true
				if r.Body != nil {
					data, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
					_ = r.Body.Close()
					r.Body = io.NopCloser(bytes.NewReader(data))
					bodyStr = string(data)
				}
			}
			if !strings.Contains(bodyStr, rule.BodyContains) {
				continue
			}
		}
		if rule.Remaining > 0 {
			rule.Remaining--
		}
		rule.Hits++
		return rule
	}
	return nil
}

func writeK8sStatus(w http.ResponseWriter, code int, reason metav1.StatusReason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(metav1.Status{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status:   metav1.StatusFailure,
		Message:  message,
		Reason:   reason,
		Code:     int32(code),
	})
}

// managerProcess manages a real compiled bin/manager subprocess for process-level E2E tests.
type managerProcess struct {
	t           *testing.T
	name        string
	cmd         *exec.Cmd
	logs        *syncBuffer
	probePort   int
	metricsPort int
	secure      bool
	done        chan error
	exitOnce    sync.Once
	exitErr     error
}

type managerStartOpts struct {
	Name          string
	Kubeconfig    string
	ExtraArgs     []string
	EnableMetrics bool
	SecureMetrics bool
}

func startManagerProcess(t *testing.T, opts managerStartOpts) *managerProcess {
	t.Helper()
	probePort := freePort(t)
	metricsPort := 0
	metricsAddr := "0"
	if opts.EnableMetrics {
		metricsPort = freePort(t)
		metricsAddr = fmt.Sprintf("127.0.0.1:%d", metricsPort)
	}

	args := make([]string, 0, 5+len(opts.ExtraArgs))
	args = append(args,
		fmt.Sprintf("--kubeconfig=%s", opts.Kubeconfig),
		fmt.Sprintf("--health-probe-bind-address=127.0.0.1:%d", probePort),
		fmt.Sprintf("--metrics-bind-address=%s", metricsAddr),
		fmt.Sprintf("--metrics-secure=%t", opts.SecureMetrics),
		"--zap-encoder=json",
	)
	args = append(args, opts.ExtraArgs...)

	logs := &syncBuffer{}
	cmd := exec.Command(e2eManagerBin, args...)
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start manager %s: %v", opts.Name, err)
	}

	mp := &managerProcess{
		t:           t,
		name:        opts.Name,
		cmd:         cmd,
		logs:        logs,
		probePort:   probePort,
		metricsPort: metricsPort,
		secure:      opts.SecureMetrics,
		done:        make(chan error, 1),
	}

	go func() {
		mp.done <- cmd.Wait()
		close(mp.done)
	}()

	t.Cleanup(func() {
		mp.Kill()
	})
	return mp
}

func (m *managerProcess) WaitReady(timeout time.Duration) {
	m.t.Helper()
	httpClient := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	healthURL := fmt.Sprintf("http://127.0.0.1:%d/healthz", m.probePort)
	readyURL := fmt.Sprintf("http://127.0.0.1:%d/readyz", m.probePort)

	for {
		select {
		case err, ok := <-m.done:
			if ok {
				m.exitOnce.Do(func() { m.exitErr = err })
			}
			m.t.Fatalf("manager %s exited prematurely before ready (err=%v)\nlogs:\n%s",
				m.name, m.exitErr, m.Logs())
		default:
		}

		if httpOK(httpClient, healthURL) && httpOK(httpClient, readyURL) {
			return
		}
		if time.Now().After(deadline) {
			m.t.Fatalf("manager %s did not become ready within %s\nlogs:\n%s",
				m.name, timeout, m.Logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func httpOK(c *http.Client, target string) bool {
	resp, err := c.Get(target)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (m *managerProcess) StopGraceful(timeout time.Duration) error {
	m.t.Helper()
	if m.cmd.Process == nil {
		return nil
	}
	_ = m.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err, ok := <-m.done:
		if ok {
			m.exitOnce.Do(func() { m.exitErr = err })
		}
		return m.exitErr
	case <-time.After(timeout):
		m.Kill()
		return fmt.Errorf("manager %s did not exit within %s after SIGTERM", m.name, timeout)
	}
}

func (m *managerProcess) Kill() {
	if m.cmd.Process == nil {
		return
	}
	select {
	case err, ok := <-m.done:
		if ok {
			m.exitOnce.Do(func() { m.exitErr = err })
		}
		return
	default:
	}
	_ = m.cmd.Process.Kill()
	if err, ok := <-m.done; ok {
		m.exitOnce.Do(func() { m.exitErr = err })
	}
}

func (m *managerProcess) Logs() string {
	return m.logs.String()
}

func (m *managerProcess) ScrapeMetrics() (string, error) {
	if m.metricsPort == 0 {
		return "", errors.New("metrics port disabled")
	}
	if m.secure {
		return "", errors.New("use VerifySecureMetricsTLS12AndAuthRejection for secure metrics")
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	resp, err := httpClient.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", m.metricsPort))
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metrics HTTP %d: %s", resp.StatusCode, string(body))
	}
	return string(body), nil
}

func (m *managerProcess) VerifySecureMetricsTLS12AndAuthRejection() error {
	if m.metricsPort == 0 || !m.secure {
		return errors.New("secure metrics not enabled")
	}
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test loopback self-signed cert
	}
	defer tr.CloseIdleConnections()
	httpClient := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	resp, err := httpClient.Get(fmt.Sprintf("https://127.0.0.1:%d/metrics", m.metricsPort))
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.TLS == nil {
		return errors.New("expected TLS connection state")
	}
	if resp.TLS.Version < tls.VersionTLS12 {
		return fmt.Errorf("TLS version %#x below TLS 1.2", resp.TLS.Version)
	}
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		return fmt.Errorf("expected unauthenticated secure metrics 401/403, got %d", resp.StatusCode)
	}
	return nil
}

// parsePromMetric finds a Prometheus text exposition sample matching metricName
// and all required label substrings (e.g. `operation="expire"`, `result="success"`).
func parsePromMetric(body, metricName string, labelMatchers ...string) (float64, bool) {
	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, metricName) {
			continue
		}
		suffix := line[len(metricName):]
		if suffix != "" && suffix[0] != '{' && suffix[0] != ' ' && suffix[0] != '\t' {
			continue
		}
		matched := true
		for _, m := range labelMatchers {
			if !strings.Contains(line, m) {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		return val, true
	}
	return 0, false
}

// countPromMetricLines counts exposed samples starting with metricName.
func countPromMetricLines(body, metricName string) int {
	count := 0
	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, metricName) {
			continue
		}
		suffix := line[len(metricName):]
		if suffix == "" || suffix[0] == '{' || suffix[0] == ' ' || suffix[0] == '\t' {
			count++
		}
	}
	return count
}

// hasEventReason queries events.k8s.io/v1 (and core/v1 fallback) events for a specific object.
// When ns is empty (metav1.NamespaceAll), it searches across all namespaces (useful for cluster-scoped objects).
func hasEventReason(ctx context.Context, cs kubernetes.Interface, ns, regardingKind, regardingName, reason string) (bool, error) {
	evList, err := cs.EventsV1().Events(ns).List(ctx, metav1.ListOptions{
		FieldSelector: "reason=" + reason,
	})
	if err == nil {
		for i := range evList.Items {
			ev := &evList.Items[i]
			if ev.Reason == reason &&
				(regardingKind == "" || ev.Regarding.Kind == regardingKind) &&
				(regardingName == "" || ev.Regarding.Name == regardingName) {
				return true, nil
			}
		}
	}
	coreList, coreErr := cs.CoreV1().Events(ns).List(ctx, metav1.ListOptions{
		FieldSelector: "reason=" + reason,
	})
	if coreErr != nil {
		if err != nil {
			return false, err
		}
		return false, coreErr
	}
	for i := range coreList.Items {
		ev := &coreList.Items[i]
		if ev.Reason == reason &&
			(regardingKind == "" || ev.InvolvedObject.Kind == regardingKind) &&
			(regardingName == "" || ev.InvolvedObject.Name == regardingName) {
			return true, nil
		}
	}
	return false, nil
}

func waitForEventReason(t *testing.T, cs kubernetes.Interface, ns, kind, name, reason string, timeout time.Duration) {
	t.Helper()
	eventually(t, timeout, 250*time.Millisecond, fmt.Sprintf("event %s on %s %s/%s", reason, kind, ns, name), func() error {
		ok, err := hasEventReason(context.Background(), cs, ns, kind, name, reason)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("event reason %q not yet recorded for %s %s/%s", reason, kind, ns, name)
		}
		return nil
	})
}

func patchObjectJSON(ctx context.Context, c client.Client, obj client.Object, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.Patch(ctx, obj, client.RawPatch(types.MergePatchType, raw))
}

func findCondition(conds []metav1.Condition, condType string) *metav1.Condition {
	for i := range conds {
		if conds[i].Type == condType {
			return &conds[i]
		}
	}
	return nil
}

// revertOrDeletePV removes voltrash protection on a retained PV so a dynamic
// provisioner can delete it, or deletes static test PVs directly.
func revertOrDeletePV(ctx context.Context, c client.Client, pv *corev1.PersistentVolume, deleteDirectly bool) error {
	if deleteDirectly {
		err := c.Delete(ctx, pv)
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	patch := map[string]any{
		"metadata": map[string]any{
			"labels": map[string]any{
				trash.LabelManaged: nil,
				trash.LabelTrash:   nil,
			},
			"annotations": map[string]any{
				trash.AnnotationOriginalReclaimPolicy: nil,
				trash.AnnotationTrashedAt:             nil,
				trash.AnnotationExpireAt:              nil,
				trash.AnnotationTrashedVolume:         nil,
				trash.AnnotationTrashedVolumeUID:      nil,
				trash.AnnotationNamespaceUID:          nil,
				trash.AnnotationClaimUID:              nil,
				trash.AnnotationPurging:               nil,
			},
		},
		"spec": map[string]any{
			"persistentVolumeReclaimPolicy": string(corev1.PersistentVolumeReclaimDelete),
		},
	}
	err := patchObjectJSON(ctx, c, pv, patch)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
