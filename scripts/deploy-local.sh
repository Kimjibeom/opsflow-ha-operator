#!/usr/bin/env bash
# ==============================================================================
# deploy-local.sh — 폐쇄망 멀티노드 HA 클러스터 배포 자동화 스크립트
#
# 사용법:
#   ./scripts/deploy-local.sh image-load [tar경로]  # 현재 노드의 containerd(k8s.io)에 오프라인 이미지 적재
#   ./scripts/deploy-local.sh install               # Operator Helm 배포 + 로컬 HA 정책 스택 적용
#   ./scripts/deploy-local.sh status                # 플랫폼 전체 토폴로지 및 개별 정책 상태 조회
#   ./scripts/deploy-local.sh uninstall             # 정책 및 Operator 제거
# ==============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="${NAMESPACE:-opsflow-system}"
RELEASE="${RELEASE:-opsflow-ha-operator}"
DEFAULT_TAR="$HERE/dist/opsflow-ha-operator-v0.1.0-offline.tar"
STACK_MANIFEST="${STACK_MANIFEST:-$HERE/deploy/local/ha-stack.yaml}"
if [ ! -f "$STACK_MANIFEST" ]; then
  fallback_manifest="$(find "$HERE/deploy/local" -maxdepth 1 -name '*.yaml' ! -name 'values-*.yaml' | head -n 1 || true)"
  if [ -n "$fallback_manifest" ]; then
    STACK_MANIFEST="$fallback_manifest"
  fi
fi
VALUES_OVERRIDE="$HERE/deploy/local/values-offline.yaml"

cmd="${1:-status}"

case "$cmd" in
  image-load)
    tar_path="${2:-$DEFAULT_TAR}"
    if [ ! -f "$tar_path" ]; then
      echo "[ERROR] 오프라인 이미지 파일을 찾을 수 없습니다: $tar_path" >&2
      echo "        빌드 환경에서 ./scripts/build-offline-bundle.sh 실행 후 tar 파일을 반입하세요." >&2
      exit 1
    fi
    if command -v ctr >/dev/null 2>&1; then
      sudo "$(command -v ctr)" -n k8s.io images import "$tar_path"
    elif command -v nerdctl >/dev/null 2>&1; then
      sudo "$(command -v nerdctl)" -n k8s.io load -i "$tar_path"
    else
      echo "[ERROR] ctr 또는 nerdctl 이 필요합니다." >&2
      exit 1
    fi
    echo "✓ containerd (k8s.io) 이미지 적재 완료: $tar_path"
    echo "  (주의: 모든 클러스터 노드에서 동일하게 적재해 주세요.)"
    ;;

  install|apply)
    echo "[1/3] Validating Helm chart..."
    helm lint "$HERE/charts/opsflow-ha-operator" -f "$VALUES_OVERRIDE"

    echo "[2/3] Deploying ${RELEASE} to namespace ${NAMESPACE}..."
    helm upgrade --install "$RELEASE" "$HERE/charts/opsflow-ha-operator" \
      --namespace "$NAMESPACE" \
      --create-namespace \
      -f "$VALUES_OVERRIDE"

    echo "[3/3] Applying Multi-Node HA WorkloadHealthPolicy & PlatformTopology stack..."
    kubectl apply -f "$STACK_MANIFEST"

    echo ""
    "$0" status
    ;;

  status)
    echo "=== [1] Operator Pods (${NAMESPACE}) ==="
    kubectl -n "$NAMESPACE" get pods -o wide || true
    echo ""
    echo "=== [2] PlatformTopology Summary ==="
    kubectl get platformtopology || true
    echo ""
    echo "=== [3] WorkloadHealthPolicies ==="
    kubectl -n "$NAMESPACE" get workloadhealthpolicies || true
    echo ""
    echo "=== [4] NotificationPolicies ==="
    kubectl -n "$NAMESPACE" get notificationpolicies || true
    ;;

  uninstall)
    kubectl delete -f "$STACK_MANIFEST" --ignore-not-found=true || true
    helm -n "$NAMESPACE" uninstall "$RELEASE" || true
    ;;

  *)
    echo "사용법: $0 {image-load [tar]|install|status|uninstall}" >&2
    exit 1
    ;;
esac
