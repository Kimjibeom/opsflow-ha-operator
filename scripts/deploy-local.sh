#!/usr/bin/env bash
# ==============================================================================
# deploy-local.sh — 폐쇄망 멀티노드 HA 클러스터 배포 자동화 스크립트
#
# 사용법:
#   ./scripts/deploy-local.sh init <global-values.yaml>  # global-values.yaml에서 VIP/포트 자동 추출 → deploy/local/stack.env 생성
#   ./scripts/deploy-local.sh image-load [tar경로]       # 현재 노드의 containerd(k8s.io)에 오프라인 이미지 적재
#   ./scripts/deploy-local.sh render                     # stack.env + ha-stack.yaml.tmpl 렌더링 결과 미리보기
#   ./scripts/deploy-local.sh install                    # Operator Helm 배포 + 로컬 HA 정책 스택 적용
#   ./scripts/deploy-local.sh status                     # 플랫폼 전체 토폴로지 및 개별 정책 상태 조회
#   ./scripts/deploy-local.sh uninstall                  # 정책 및 Operator 제거
# ==============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="${NAMESPACE:-opsflow-system}"
RELEASE="${RELEASE:-opsflow-ha-operator}"
DEFAULT_TAR="$HERE/dist/opsflow-ha-operator-v0.1.0-offline.tar"
VALUES_OVERRIDE="$HERE/deploy/local/values-offline.yaml"
STACK_ENV="${STACK_ENV:-$HERE/deploy/local/stack.env}"
STACK_TMPL="${STACK_TMPL:-$HERE/deploy/local/ha-stack.yaml.tmpl}"
STACK_MANIFEST="${STACK_MANIFEST:-$HERE/deploy/local/ha-stack.yaml}"

if [ ! -f "$STACK_MANIFEST" ]; then
  fallback_manifest="$(find "$HERE/deploy/local" -maxdepth 1 -name '*.yaml' ! -name 'values-*.yaml' | head -n 1 || true)"
  if [ -n "$fallback_manifest" ]; then
    STACK_MANIFEST="$fallback_manifest"
  fi
fi

# Extract a simple scalar value for a YAML key (first match, stripping quotes & inline comments).
read_yaml_scalar() {
  local file="$1"
  local key="$2"
  local default_val="${3:-}"
  local val
  val="$(awk -v k="$key" '
    $0 ~ "^[[:space:]]*" k ":[[:space:]]*" {
      sub("^[[:space:]]*" k ":[[:space:]]*", "")
      sub(/[[:space:]]+#.*$/, "")
      gsub(/^["'\'']|["'\'']$/, "")
      gsub(/^[[:space:]]+|[[:space:]]+$/, "")
      if (length($0) > 0) { print; exit }
    }
  ' "$file")"
  if [ -n "$val" ]; then
    printf '%s' "$val"
  else
    printf '%s' "$default_val"
  fi
}

render_stack() {
  if [ -f "$STACK_TMPL" ] && [ -f "$STACK_ENV" ]; then
    set -a
    # shellcheck disable=SC1090
    source "$STACK_ENV"
    set +a

    : "${PLATFORM_NAME:=hybrid-ha-platform}"
    : "${DB_PORT:=3316}"
    : "${NFS_PORT:=2049}"
    : "${AICC_GROUP:=shr}"
    : "${AICC_REDIS_PORT:=6389}"
    : "${REMEDIATION_ENABLED:=true}"

    local vars='${PLATFORM_NAME} ${DB_VIP} ${DB_PORT} ${NFS_VIP} ${NFS_PORT} ${INGRESS_VIP} ${PBX_VIP} ${AICC_GROUP} ${AICC_REDIS_PORT} ${WEBHOOK_URL} ${REMEDIATION_ENABLED}'
    if command -v envsubst >/dev/null 2>&1; then
      envsubst "$vars" < "$STACK_TMPL"
    else
      python3 -c '
import os, re, sys
text = open(sys.argv[1]).read()
keys = ["PLATFORM_NAME","DB_VIP","DB_PORT","NFS_VIP","NFS_PORT","INGRESS_VIP","PBX_VIP","AICC_GROUP","AICC_REDIS_PORT","WEBHOOK_URL","REMEDIATION_ENABLED"]
for k in keys:
    text = text.replace("${" + k + "}", os.environ.get(k, ""))
sys.stdout.write(text)
' "$STACK_TMPL"
    fi
  elif [ -f "$STACK_MANIFEST" ]; then
    cat "$STACK_MANIFEST"
  else
    echo "[ERROR] 적용할 스택 템플릿($STACK_TMPL) 또는 매니페스트($STACK_MANIFEST)를 찾을 수 없습니다." >&2
    exit 1
  fi
}

cmd="${1:-status}"

case "$cmd" in
  init)
    global_vals="${2:-/home/aicc/deploy-helm-ha/global-values.yaml}"
    if [ ! -f "$global_vals" ]; then
      echo "[ERROR] global-values.yaml 파일을 찾을 수 없습니다: $global_vals" >&2
      echo "        사용법: $0 init /path/to/global-values.yaml" >&2
      exit 1
    fi

    # Preserve existing PLATFORM_NAME / WEBHOOK_URL / REMEDIATION_ENABLED if stack.env already exists.
    existing_platform="aicc-ha-platform"
    existing_webhook="http://127.0.0.1:9093/api/v2/alerts"
    existing_remediation="true"
    if [ -f "$STACK_ENV" ]; then
      set -a
      # shellcheck disable=SC1090
      source "$STACK_ENV" || true
      set +a
      existing_platform="${PLATFORM_NAME:-$existing_platform}"
      existing_webhook="${WEBHOOK_URL:-$existing_webhook}"
      existing_remediation="${REMEDIATION_ENABLED:-$existing_remediation}"
    fi

    db_vip="$(read_yaml_scalar "$global_vals" "dbVip" "$(read_yaml_scalar "$global_vals" "dbHost" "10.10.60.16")")"
    db_port="$(read_yaml_scalar "$global_vals" "dbPort" "3316")"
    nfs_vip="$(read_yaml_scalar "$global_vals" "nfsVip" "$(read_yaml_scalar "$global_vals" "nfsServer" "10.10.60.17")")"
    ingress_vip="$(read_yaml_scalar "$global_vals" "ingressVip" "10.10.60.15")"
    pbx_vip="$(read_yaml_scalar "$global_vals" "targetHostIp" "10.10.60.18")"
    aicc_group="$(read_yaml_scalar "$global_vals" "group" "shr")"
    redis_port="$(read_yaml_scalar "$global_vals" "redisPort" "6389")"

    mkdir -p "$(dirname "$STACK_ENV")"
    cat > "$STACK_ENV" <<EOF
# ==============================================================================
# OpsFlow HA Operator — 현장 환경 설정 (자동 생성됨: ${global_vals})
# ==============================================================================
# 값 변경 후 적용: ./scripts/deploy-local.sh install
# ==============================================================================
PLATFORM_NAME=${existing_platform}
DB_VIP=${db_vip}
DB_PORT=${db_port}
NFS_VIP=${nfs_vip}
NFS_PORT=2049
INGRESS_VIP=${ingress_vip}
PBX_VIP=${pbx_vip}
AICC_GROUP=${aicc_group}
AICC_REDIS_PORT=${redis_port}
WEBHOOK_URL=${existing_webhook}
REMEDIATION_ENABLED=${existing_remediation}
EOF
    echo "✓ ${STACK_ENV} 생성 완료 (출처: ${global_vals})"
    echo ""
    grep -v '^#' "$STACK_ENV"
    ;;

  render)
    render_stack
    ;;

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
    if [ -f "$STACK_TMPL" ] && [ -f "$STACK_ENV" ]; then
      echo "      (source: ${STACK_ENV} + ${STACK_TMPL})"
    fi
    render_stack | kubectl apply -f -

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
    render_stack | kubectl delete -f - --ignore-not-found=true || true
    helm -n "$NAMESPACE" uninstall "$RELEASE" || true
    ;;

  *)
    echo "사용법: $0 {init <global-values.yaml>|image-load [tar]|render|install|status|uninstall}" >&2
    exit 1
    ;;
esac
