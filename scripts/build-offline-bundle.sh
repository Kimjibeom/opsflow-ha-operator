#!/usr/bin/env bash
# ==============================================================================
# build-offline-bundle.sh — 인터넷 연결된 빌드 서버에서 실행
#
# 수행 작업:
#   1) go mod tidy && go vet ./... && go test -v ./...
#   2) 컨테이너 이미지 빌드 (docker 또는 nerdctl 자동 감지)
#   3) 폐쇄망 클러스터 반입용 오프라인 이미지 tar 번들 생성
# ==============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$HERE"

IMG="${IMG:-opsflow/opsflow-ha-operator:v0.1.0}"
OUT_TAR="${OUT_TAR:-$HERE/dist/opsflow-ha-operator-v0.1.0-offline.tar}"

if command -v docker >/dev/null 2>&1; then
  CONTAINER_TOOL="docker"
elif command -v nerdctl >/dev/null 2>&1; then
  CONTAINER_TOOL="nerdctl"
else
  echo "[ERROR] docker 또는 nerdctl 이 필요합니다." >&2
  exit 1
fi

if command -v go >/dev/null 2>&1; then
  echo "[1/3] Running Go dependencies tidy, vet, and unit/integration tests..."
  go mod tidy
  go vet ./...
  go test -v ./...
else
  echo "[1/3] Host 'go' binary not found — building and testing via multi-stage Dockerfile..."
fi

echo "[2/3] Building container image ${IMG} using ${CONTAINER_TOOL}..."
"$CONTAINER_TOOL" build -t "$IMG" .

echo "[3/3] Exporting offline image bundle to ${OUT_TAR}..."
mkdir -p "$(dirname "$OUT_TAR")"
"$CONTAINER_TOOL" save -o "$OUT_TAR" "$IMG"

echo "Done! Copy ${OUT_TAR} to all 3 cluster nodes and run ./scripts/deploy-local.sh"
