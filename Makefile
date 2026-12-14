SHELL := /bin/sh

ifneq ($(filter candidate oci linux source-security security sbom sign-archives verify-signature,$(MAKECMDGOALS)),)
ifneq ($(findstring i,$(filter-out --%,$(MFLAGS))),)
$(error release targets reject --ignore-errors)
endif
endif
BIN_DIR := bin
PROTOC_GEN_GO := $(BIN_DIR)/protoc-gen-go
PROTOC_GEN_GO_GRPC := $(BIN_DIR)/protoc-gen-go-grpc

.PHONY: all generate fmt test race build clean

ARCH ?= $(shell go env GOARCH)
HELM ?= helm

.PHONY: verify vet integration chart-test scale scale-full linux
all: test build

verify: vet test race build chart-test acceptance-tests
	@go mod verify
	@go mod tidy -diff
	@test -z "$$(gofmt -l api cmd internal pkg test)"

vet:
	@go vet ./...

integration:
	@test -x "$(KUBEBUILDER_ASSETS)/kube-apiserver" && test -x "$(KUBEBUILDER_ASSETS)/etcd" || { echo "Set KUBEBUILDER_ASSETS to the isolated envtest binary directory"; exit 1; }
	@HELM="$(HELM)" KUBEBUILDER_ASSETS="$(KUBEBUILDER_ASSETS)" go test -mod=readonly -tags=integration -count=1 -timeout=6m ./test/integration ./internal/cli ./internal/collector ./test/ha

chart-test:
	@HELM="$(HELM)" sh deploy/charts/3fsrf/tests/render.sh

scale:
	@go run ./test/scale -iterations 20 -soak 5s

scale-full:
	@go test -mod=readonly -timeout 5m ./test/scale -run '^$$' -bench '^BenchmarkFullMaintenanceReplay$$' -benchtime 1x -count=1

linux:
	@case "$(ARCH)" in amd64|arm64) ;; *) exit 2 ;; esac
	@mkdir -p dist/linux-$(ARCH)
	@CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -mod=readonly -trimpath -buildvcs=false -o dist/linux-$(ARCH)/3fsrfd ./cmd/controller
	@CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -mod=readonly -trimpath -buildvcs=false -o dist/linux-$(ARCH)/3fsrf-admin-gateway ./cmd/admin-gateway
	@CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -mod=readonly -trimpath -buildvcs=false -o dist/linux-$(ARCH)/3fsrf-collector ./cmd/3fsrf-collector
	@CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -mod=readonly -trimpath -buildvcs=false -o dist/linux-$(ARCH)/3fsrctl ./cmd/3fsrctl

generate:
	@mkdir -p $(BIN_DIR)
	@GOBIN="$(CURDIR)/$(BIN_DIR)" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	@GOBIN="$(CURDIR)/$(BIN_DIR)" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	@PATH="$(CURDIR)/$(BIN_DIR):$$PATH" protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative api/gateway/v1/gateway.proto
	@GOBIN="$(CURDIR)/$(BIN_DIR)" go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.20.0
	@PATH="$(CURDIR)/$(BIN_DIR):$$PATH" controller-gen object paths=./api/v1alpha1/... crd:allowDangerousTypes=true paths=./api/v1alpha1/... output:crd:artifacts:config=config/crd/bases

fmt:
	@gofmt -w $$(find api cmd internal pkg test -name '*.go' -type f)

test:
	@go test ./...

race:
	@go test -race ./...

build:
	@mkdir -p $(BIN_DIR)
	@go build -trimpath -o $(BIN_DIR)/3fsrfd ./cmd/controller
	@go build -trimpath -o $(BIN_DIR)/3fsrf-admin-gateway ./cmd/admin-gateway
	@go build -trimpath -o $(BIN_DIR)/3fsrf-collector ./cmd/3fsrf-collector
	@go build -trimpath -o $(BIN_DIR)/3fsrctl ./cmd/3fsrctl

clean:
	@rm -rf $(BIN_DIR) coverage.out

.PHONY: oci candidate clickhouse-integration
candidate:
	@python3 test/packaging/candidate.py

clickhouse-integration:
	@python3 test/clickhouse/run.py
	@python3 test/clickhouse/run.py --full

oci: linux
	@docker buildx build --network=none --platform=linux/$(ARCH) --provenance=false --output=type=oci,dest=dist/3fsrfd-$(ARCH).oci.tar -f deploy/Containerfile dist/linux-$(ARCH)
	@python3 test/packaging/verify_oci.py $(ARCH)

.PHONY: acceptance-tests soak security sbom verify-signature sign-archives source-security
acceptance-tests:
	@python3 -m unittest discover -s test/ha
	@python3 -m unittest discover -s test/packaging
	@python3 -m unittest discover -s deploy/fdb

soak:
	@go run ./test/scale -iterations 20 -soak 24h -max-rss-bytes 4294967296 -max-goroutine-growth 0

source-security:
	@python3 test/packaging/security.py source dist/source-checks

sbom:
	@python3 test/packaging/security.py sbom dist/sbom

security:
	@python3 test/packaging/security.py check dist/security

sign-archives:
	@python3 test/packaging/security.py sign dist/signed

verify-signature:
	@python3 test/packaging/security.py verify dist/signed

.PHONY: upgrade-matrix
upgrade-matrix:
	@PYTHONDONTWRITEBYTECODE=1 python3 test/upgrade/run.py
