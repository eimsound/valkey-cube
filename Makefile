# Image URL to use all building/pushing image targets
IMG ?= ghcr.io/eimsound/valkey-cube:0.1.0-preview.1
TOOL_IMG ?= ghcr.io/eimsound/valkey-tool:0.1.0-preview.1
# YEAR defines the year value used for substituting the YEAR placeholder in the boilerplate header.
YEAR ?= $(shell date +%Y)

# CONTAINER_TOOL defines the container tool to be used for building images.
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

# Tools & local binary cache
LOCALBIN ?= $(shell pwd)/bin
DOTNET ?= dotnet
KUBECTL ?= kubectl
KUSTOMIZE ?= kustomize
CONTROLLER_GEN := $(LOCALBIN)/controller-gen
CONTROLLER_GEN_VERSION ?= 0.1.0-preview.1
ENVTEST ?= $(LOCALBIN)/setup-envtest
KIND ?= kind
KIND_CLUSTER ?= valkey-cube-test-e2e

.DEFAULT_GOAL := all
.PHONY: all
all: build

$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

.PHONY: controller-gen
controller-gen: | $(LOCALBIN)
	@# Removing the shim alone leaves the package registered in the local tool store.
	@installed=$$($(DOTNET) tool list --tool-path "$(LOCALBIN)" | awk '$$3 == "controller-gen" {print $$1, $$2}'); \
	if [[ ! -x "$(LOCALBIN)/controller-gen" || "$$installed" != "cubebuilder.controllertools.cli $(CONTROLLER_GEN_VERSION)" ]]; then \
		if [[ -n "$$installed" ]]; then \
			$(DOTNET) tool uninstall "$${installed%% *}" --tool-path "$(LOCALBIN)"; \
		fi; \
		$(DOTNET) tool install Cubebuilder.ControllerTools.Cli --version "$(CONTROLLER_GEN_VERSION)" --tool-path "$(LOCALBIN)"; \
	fi

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests generate: controller-gen
manifests: ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects and ApplyConfiguration types.
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd webhook applyconfiguration:headerFile="hack/boilerplate.cs.txt" paths="./..." output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac output:webhook:artifacts:config=config/webhook
	bash hack/sync-crds.sh

.PHONY: generate
generate: ## Generate DeepCopy code and Native AOT serialization metadata for API objects.
	if [ -f "hack/boilerplate.cs.txt" ]; then \
		$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.cs.txt",year=$(YEAR) paths="./Api/..."; \
	else \
		$(CONTROLLER_GEN) object paths="./Api/..."; \
	fi

.PHONY: fmt
fmt: ## Format C# source files using dotnet format.
	$(DOTNET) format ValkeyCube.slnx

.PHONY: lint
lint: generate ## Verify formatting and build with warnings treated as errors.
	$(DOTNET) format ValkeyCube.slnx --verify-no-changes
	$(DOTNET) build ValkeyCube.slnx -warnaserror

.PHONY: test
test: manifests generate ## Run unit tests.
	$(DOTNET) test ValkeyCube.slnx

.PHONY: test-e2e
test-e2e: manifests generate ## Run end-to-end tests against an isolated Kind cluster.
	@clusters="$$($(KIND) get clusters)"; \
	if ! grep -Fxq -- "$(KIND_CLUSTER)" <<< "$$clusters"; then \
		$(KIND) create cluster --name "$(KIND_CLUSTER)"; \
		trap '$(KIND) delete cluster --name "$(KIND_CLUSTER)"' EXIT; \
	fi; \
	CUBEBUILDER_E2E=true KUBECTL="$(KUBECTL)" KIND_CLUSTER="$(KIND_CLUSTER)" $(DOTNET) test ValkeyCube.slnx --filter "FullyQualifiedName~E2eTests"

##@ Build

.PHONY: build
build: manifests generate ## Build manager binary.
	$(DOTNET) build ValkeyCube.slnx

.PHONY: publish
publish: manifests generate ## Publish self-contained Native AOT manager binary.
	$(DOTNET) publish ValkeyCube.csproj -c Release -warnaserror -p:TrimmerSingleWarn=false -o bin/publish

.PHONY: publish-tool
publish-tool: ## Publish self-contained Native AOT valkey-tool binary.
	$(DOTNET) publish src/ValkeyCube.Tool/ValkeyCube.Tool.csproj -c Release -warnaserror -p:TrimmerSingleWarn=false -o bin/publish-tool

.PHONY: publish-all
publish-all: publish publish-tool ## Publish both Native AOT binaries with zero warnings.

.PHONY: run
# Use RUN_ARGS to pass arguments to the manager, e.g. RUN_ARGS="--webhook-port=-1".
run: manifests generate ## Run a controller from your host.
	$(DOTNET) run --project ValkeyCube.csproj -- $(RUN_ARGS)

.PHONY: docker-build
docker-build: manifests generate ## Build docker image with the manager.
	$(CONTAINER_TOOL) build $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) -t ${IMG} .

.PHONY: docker-build-tool
docker-build-tool: ## Build the backup and restore tool image.
	$(CONTAINER_TOOL) build $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) -f Dockerfile.tool -t ${TOOL_IMG} .

.PHONY: docker-build-all
docker-build-all: docker-build docker-build-tool ## Build both Native AOT images.

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

PLATFORMS ?= linux/arm64,linux/amd64
.PHONY: docker-buildx
docker-buildx: ## Build and push multi-architecture docker image for the manager.
	$(CONTAINER_TOOL) buildx create --name valkey-cube-builder; \
	trap '$(CONTAINER_TOOL) buildx rm valkey-cube-builder' EXIT; \
	$(CONTAINER_TOOL) buildx build --builder valkey-cube-builder --push --platform=$(PLATFORMS) $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) --tag ${IMG} .

.PHONY: build-installer
build-installer: manifests generate ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist && cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG} && cd ../.. && $(KUSTOMIZE) build config/default > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	@if compgen -G 'config/crd/bases/*.yaml' >/dev/null; then \
		$(KUSTOMIZE) build config/crd | $(KUBECTL) apply -f -; \
	else echo "No CRDs found; skipping."; fi

.PHONY: uninstall
uninstall: manifests ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	@if compgen -G 'config/crd/bases/*.yaml' >/dev/null; then \
		$(KUSTOMIZE) build config/crd | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -; \
	else echo "No CRDs found; skipping."; fi

.PHONY: deploy
deploy: manifests ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG}
	$(KUSTOMIZE) build config/default | $(KUBECTL) apply -f -

.PHONY: undeploy
undeploy: ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/default | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -
