IMG ?= opsflow/opsflow-ha-operator:v0.1.0
BUNDLE_TAR ?= dist/opsflow-ha-operator-v0.1.0-offline.tar
CONTAINER_TOOL ?= docker

LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
ENVTEST_K8S_VERSION = 1.31.0

.PHONY: all
all: build

.PHONY: tidy
tidy:
	go mod tidy

.PHONY: manifests
manifests: controller-gen
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd webhook paths="./..." output:crd:artifacts:config=config/crd/bases
	cp config/crd/bases/*.yaml charts/opsflow-ha-operator/crds/

.PHONY: generate
generate: controller-gen
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt:
	go fmt ./...

.PHONY: vet
vet:
	go vet ./...

.PHONY: test
test:
	go test -v ./... -coverprofile cover.out

.PHONY: test-envtest
test-envtest: envtest
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" go test -v ./... -coverprofile cover.out

.PHONY: build
build:
	mkdir -p bin
	CGO_ENABLED=0 go build -o bin/manager ./cmd/main.go

.PHONY: run
run:
	go run ./cmd/main.go

.PHONY: docker-build
docker-build:
	$(CONTAINER_TOOL) build -t ${IMG} .

.PHONY: image-save
image-save: docker-build
	mkdir -p $(dir $(BUNDLE_TAR))
	$(CONTAINER_TOOL) save -o $(BUNDLE_TAR) ${IMG}
	@echo "Offline image bundle saved to $(BUNDLE_TAR)"

.PHONY: helm-lint
helm-lint:
	helm lint charts/opsflow-ha-operator

.PHONY: deploy
deploy:
	kubectl apply -k config/default

.PHONY: undeploy
undeploy:
	kubectl delete -k config/default --ignore-not-found=true

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN)
$(CONTROLLER_GEN): $(LOCALBIN)
	test -s $(LOCALBIN)/controller-gen || GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.16.1

.PHONY: envtest
envtest: $(ENVTEST)
$(ENVTEST): $(LOCALBIN)
	test -s $(LOCALBIN)/setup-envtest || GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.19
