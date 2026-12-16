# Image URL to use all building/pushing image targets
IMG ?= ghcr.io/scclabs/voltrash:latest

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
CONTAINER_TOOL ?= docker

# DEFAULT_RETENTION sets the default trash retention used by `make run`.
DEFAULT_RETENTION ?= 168h

# Setting SHELL to bash allows bash commands to be executed by recipes.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate the CRD and RBAC from the markers.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd paths="./..." output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac
	mkdir -p $(CHART_DIR)/crds
	cp config/crd/bases/*.yaml $(CHART_DIR)/crds/

.PHONY: generate
generate: controller-gen ## Generate the DeepCopy methods.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter.
	"$(GOLANGCI_LINT)" run

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint configuration.
	"$(GOLANGCI_LINT)" config verify

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes.
	"$(GOLANGCI_LINT)" run --fix

.PHONY: test
test: manifests generate fmt vet setup-envtest ## Run the tests against envtest with the race detector.
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test -race ./... -coverprofile cover.out

E2E_TIMEOUT ?= 20m

.PHONY: test-e2e-process
test-e2e-process: manifests generate fmt vet setup-envtest ## Run real-binary process/fault-injection E2E tests against envtest.
	E2E_SKIP_CLUSTER=1 KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test -tags=e2e -race -v -count=1 -timeout $(E2E_TIMEOUT) -run '^TestE2EProcess' ./test/e2e/...

.PHONY: test-e2e-cluster
test-e2e-cluster: fmt vet ## Run live-cluster full-stack E2E tests against the configured Kubernetes context.
	go test -tags=e2e -race -v -count=1 -timeout $(E2E_TIMEOUT) -run '^TestE2ECluster' ./test/e2e/...

.PHONY: test-e2e
test-e2e: manifests generate fmt vet setup-envtest ## Run the full automated E2E suite (process fault-injection + live cluster).
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test -tags=e2e -race -v -count=1 -timeout $(E2E_TIMEOUT) ./test/e2e/...

.PHONY: build
build: manifests generate fmt vet ## Build the manager binary.
	go build -trimpath -ldflags="-s -w" -o bin/manager ./cmd

CLI_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
CLI_COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
CLI_DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

.PHONY: build-cli
build-cli: fmt vet ## Build the kubectl-voltrash CLI plugin binary.
	go build -trimpath -ldflags "-s -w -X main.version=$(CLI_VERSION) -X main.commit=$(CLI_COMMIT) -X main.date=$(CLI_DATE)" -o bin/kubectl-voltrash ./cmd/kubectl-voltrash

.PHONY: run
run: manifests generate fmt vet ## Run the operator from your host against the current kubeconfig context.
	go run ./cmd --default-retention "$(DEFAULT_RETENTION)"

PLATFORMS ?= linux/amd64,linux/arm64

.PHONY: docker-build
docker-build: ## Build the manager image (set PLATFORM=linux/amd64 to cross-build).
	$(CONTAINER_TOOL) build $(if $(PLATFORM),--platform $(PLATFORM)) -t ${IMG} .

.PHONY: docker-buildx
docker-buildx: ## Build and push multi-arch manager image via buildx.
	$(CONTAINER_TOOL) buildx build --platform=$(PLATFORMS) -t ${IMG} --push .

.PHONY: docker-push
docker-push: ## Push the manager image.
	$(CONTAINER_TOOL) push ${IMG}

##@ Helm

HELM ?= helm
CHART_DIR ?= charts/voltrash
CHART_VERSION ?= $(shell awk '/^version:/{print $$2; exit}' $(CHART_DIR)/Chart.yaml)
CHART_REPO ?= oci://ghcr.io/scclabs/charts

.PHONY: verify-rbac-parity
verify-rbac-parity: ## Verify Helm ClusterRole base rules match generated config/rbac/role.yaml.
	@diff -u \
		<(awk '/^rules:/{flag=1;next} flag' config/rbac/role.yaml) \
		<(awk '/^rules:/{flag=1;next} /{{- if/{exit} flag' $(CHART_DIR)/templates/clusterrole.yaml)

.PHONY: verify-generated
verify-generated: manifests generate fmt verify-rbac-parity ## Verify generated manifests, deepcopy, formatting, and RBAC parity are up to date.
	@git diff --exit-code api/ cmd/ internal/ config/crd/ config/rbac/ $(CHART_DIR)/crds/

.PHONY: helm-lint
helm-lint: ## Lint the Helm chart.
	$(HELM) lint $(CHART_DIR)

.PHONY: helm-template
helm-template: ## Render the Helm chart with its default values.
	$(HELM) template voltrash $(CHART_DIR) --namespace voltrash-system

.PHONY: helm-package
helm-package: ## Package the Helm chart into dist/.
	mkdir -p dist
	$(HELM) package $(CHART_DIR) --version $(CHART_VERSION) --app-version $(CHART_VERSION) --destination dist

.PHONY: helm-push
helm-push: ## Push the packaged Helm chart to the OCI registry.
	$(HELM) push dist/voltrash-$(CHART_VERSION).tgz $(CHART_REPO)

##@ Build dependencies

LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint

CONTROLLER_TOOLS_VERSION ?= v0.22.0
ENVTEST_VERSION ?= v0.25.2
ENVTEST_K8S_VERSION ?= 1.37
GOLANGCI_LINT_VERSION ?= v2.13.1

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
[ -f "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f "$(1)" || true ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(1)" "$(1)-$(3)" ;\
} ;\
ln -sf "$(1)-$(3)" "$(1)"
endef
