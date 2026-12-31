# 📘 OpsFlow HA Operator 운영·장애 대응 런북

실제 멀티노드 HA 클러스터에서 OpsFlow HA Operator를 운영·점검·업그레이드할 때 참고하는 실무 가이드입니다.

---

## 1. 일상 상태 점검

```bash
# 1) 플랫폼 전체 정상 비율 및 근본 원인 요약
kubectl get ptopo

# 2) 정책별 상태 · Active 노드 · 실측 RTO(ms) · 1시간 내 복구 횟수
kubectl -n opsflow-system get whp

# 3) 알림 정책 상태 및 발송 누적 건수
kubectl -n opsflow-system get npol

# 4) Operator 파드 및 현재 활성 리더(Leader Election) 확인
kubectl -n opsflow-system get pods -o wide
kubectl -n opsflow-system get lease opsflow-ha-operator.resilience.opsflow.io

# 5) 통합 상태 일괄 조회 (로컬 스크립트)
./scripts/deploy-local.sh status
```

---

## 2. 장애 상태(`PHASE`)별 대응 절차

### ① `Suppressed` (상위 의존성 장애로 억제됨)
- **의미**: `dependsOn`에 연결된 상위 인프라(DB, NFS, MetalLB 등)가 장애 상태여서 하위 정책의 자동 복구와 알림이 의도적으로 억제된 상태입니다.
- **대응**:
  1. `kubectl get ptopo`의 `ROOTCAUSES` 컬럼에서 **최상위 근본 원인**을 먼저 확인합니다.
  2. 상위 인프라를 복구하면 하위 `Suppressed` 정책들은 별도 조치 없이 자동으로 `Healthy`로 돌아옵니다.

### ② `CircuitOpen` (시간당 복구 한도 초과로 자동 복구 중단)
- **의미**: 1시간 내에 `maxAttemptsPerHour` 한도만큼 파드를 삭제·재시작했는데도 회복되지 않아 무한 재시작 루프를 막기 위해 자동 복구를 멈춘 상태입니다.
- **대응**:
  1. 먼저 **삭제 직전 자동 캡처된 증거 ConfigMap**으로 근본 원인(OOMKilled, DB 연결 실패, 설정 오류 등)을 확인합니다.
     ```bash
     kubectl -n opsflow-system get whp <정책명> -o jsonpath='{.status.lastEvidenceRef}{"\n"}'
     kubectl -n opsflow-system describe cm <evidence-configmap-name>
     ```
  2. 근본 원인을 수정해 워크로드가 정상 기동되면 상태가 자동으로 `Healthy`로 복귀합니다. (1시간 슬라이딩 윈도우가 지나면 복구 횟수도 자동 초기화됩니다.)

### ③ `Critical` — Active-Standby `Split-Brain` 또는 `NoActiveDetected`
- **의미**:
  - `Split-Brain`: 2개 이상의 파드가 동시에 Active(VIP 바인딩 또는 `PodReady=True`)를 보고하는 상태
  - `NoActiveDetected`: 모든 후보 파드 중 Active로 판별된 파드가 0개인 상태
- **대응**:
  1. 정책 상세 메시지와 대상 파드·노드 상태를 확인합니다.
     ```bash
     kubectl -n opsflow-system describe whp <정책명>
     kubectl -n <대상네임스페이스> get pods -o wide
     ```
  2. `protectActivePod: true`(기본값) 환경에서는 **Active 파드와 Active 미식별 시 정상 실행 중(`Running`)인 파드는 자동 삭제되지 않도록 보호**됩니다. 엔진 자체 HA(VIP/Keepalived/클러스터링) 상태를 점검해 단일 Active를 복구합니다.

### ④ `Critical` — `coLocatedWithPolicy` 동반 Ingress 장애
- **의미**: `ActiveStandby` 워크로드의 현재 Active 노드에 함께 배치된 Ingress(`hostPort: 443`) 파드가 다운되어 외부 1:1 NAT 트래픽이 단절된 상태입니다.
- **대응**:
  1. Active 노드의 Ingress 파드 로그·이벤트 및 해당 노드의 `Ready` 상태를 우선 점검합니다.
  2. 노드 자체 장애라면 Active 워크로드를 정상 노드로 절체해 외부 트래픽을 먼저 우회합니다.

---

## 3. 삭제 직전 장애 증거 (`evidence-*` ConfigMap) 관리

`DeleteUnhealthyPod` 실행 직전에 대상 파드의 상태·종료 사유(`OOMKilled`, `ExitCode`)·최근 이벤트·마지막 로그(재시작 이력이 있으면 `--previous` 로그 포함)가 `opsflow-system`의 `ConfigMap`으로 자동 저장됩니다.

```bash
# 저장된 전체 장애 증거 목록
kubectl -n opsflow-system get cm -l resilience.opsflow.io/evidence=true

# 특정 정책의 증거만 조회
kubectl -n opsflow-system get cm -l resilience.opsflow.io/policy=<정책명>

# 증거 내용 열람 (summary.txt, events.txt, logs-<container>.txt)
kubectl -n opsflow-system describe cm <evidence-configmap-name>
```

- 정책당 기본 최신 **5건**만 보관하고 오래된 항목은 자동 삭제됩니다. (`maxRetainedPerPolicy`로 조정 가능)
- Loki 등 외부 중앙 로그 스택을 사용 중이어서 ConfigMap 저장이 불필요하면 정책의 `spec.remediation.captureEvidence.enabled: false`로 끌 수 있습니다.

---

## 4. 정기 배포 · 유지보수 절차

### 전체 점검/배포 중 일시 정지 (권장)
정기 배포나 DB·NFS 점검 중 불필요한 자동 복구·알림을 원천 차단하려면 Operator 레플리카를 `0`으로 내린 뒤 작업합니다.

```bash
# 작업 시작 전 일시 정지
kubectl -n opsflow-system scale deploy/opsflow-ha-operator --replicas=0

# ... 정기 배포 및 점검 수행 ...

# 작업 완료 후 재개 및 정상 확인
kubectl -n opsflow-system scale deploy/opsflow-ha-operator --replicas=2
kubectl -n opsflow-system rollout status deploy/opsflow-ha-operator
kubectl get ptopo
```

### 관측 전용(Observe-Only) 모드 전환
운영 초기 검증 기간 동안 자동 파드 삭제 없이 감시·RTO 측정·알림만 사용하려면 `deploy/local/stack.env`에서 아래 값만 변경 후 적용합니다.

```env
REMEDIATION_ENABLED=false
```
```bash
./scripts/deploy-local.sh install
```

---

## 5. 폐쇄망 멀티노드 업그레이드

1. **빌드 환경**에서 새 오프라인 이미지 번들 생성:
   ```bash
   ./scripts/build-offline-bundle.sh
   # → dist/opsflow-ha-operator-v0.1.0-offline.tar
   ```
2. **모든 클러스터 노드**에 `tar` 배포 후 `containerd (k8s.io)` 적재:
   ```bash
   ./scripts/deploy-local.sh image-load dist/opsflow-ha-operator-v0.1.0-offline.tar
   ```
3. **CRD 업그레이드 + Helm 업그레이드 + 파드 롤링 재시작**:
   ```bash
   kubectl apply -f charts/opsflow-ha-operator/crds/
   helm upgrade --install opsflow-ha-operator ./charts/opsflow-ha-operator \
     -n opsflow-system -f deploy/local/values-offline.yaml
   kubectl -n opsflow-system rollout restart deploy/opsflow-ha-operator
   kubectl -n opsflow-system rollout status deploy/opsflow-ha-operator
   ```

---

## 6. 신규 워크로드 정책 추가 퀵 가이드

| 워크로드 유형 | `spec.mode` | 권장 `probe` | 주의 사항 |
| :--- | :--- | :--- | :--- |
| 외부 호스트 DB/NFS VIP | `ExternalEndpoint` | `TCP` (`minHealthyTargets: 1`) | K8s 바깥 VIP 감시, `remediation` 불필요 |
| 단일 인스턴스 (Redis, Postgres, Provisioner 등) | `Singleton` | `PodReady` 또는 `TCP` | 상위 인프라가 있으면 `dependsOn` 지정 |
| 일반 분산 Deployment / DaemonSet / Active-Active | `Distributed` | `PodReady` 또는 `Exec` | `labelSelector` 사용 시 Deployment·StatefulSet·DaemonSet 합산 지원 |
| Active-Standby (hostNetwork + VIP / Readiness 절체) | `ActiveStandby` | `PodReady` + `activeDetection` (`PodReady` / `VIPBinding` / `Exec`) | Standby가 `PodReady=False`인 구조 자동 지원, `protectActivePod: true` 유지 권장 |

신규 `WorkloadHealthPolicy`를 추가한 뒤 `PlatformTopology.spec.policies` 목록에도 동일 항목을 추가해야 `kubectl get ptopo` 통합 비율에 반영됩니다.
