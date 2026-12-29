<div align="center">

# 🛡️ OpsFlow HA Operator

**분산 파드 · `hostNetwork` Active-Standby · 외부 호스트 VIP 인프라를 하나로 묶어 감시하고,<br/>실측 RTO 추적 · 의존성 기반 복구 억제 · 안전 자가 치유를 수행하는 Kubernetes Operator**

[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![Kubebuilder](https://img.shields.io/badge/Kubebuilder-v4-326CE5?style=flat-square&logo=kubernetes&logoColor=white)](https://book.kubebuilder.io/)
[![Prometheus](https://img.shields.io/badge/Metrics-Prometheus-E6522C?style=flat-square&logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Air-Gapped](https://img.shields.io/badge/Deploy-Air--Gapped%20Ready-2EA44F?style=flat-square)](#5-빌드-및-배포-가이드)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue?style=flat-square)](LICENSE)

[핵심 가치](#-1-왜-만들었나요) · [아키텍처](#-2-아키텍처) · [실행 화면](#-3-한눈에-보는-운영-화면) · [CRD 설계](#-4-crd-및-메트릭) · [배포 가이드](#-5-빌드-및-배포-가이드)

</div>

---

## 🎯 1. 왜 만들었나요?

실제 온프레미스·하이브리드 HA 클러스터에는 **일반 분산 파드**뿐 아니라 **`hostNetwork` + VIP 기반 Active-Standby 워크로드**와 **외부 호스트 DB/NFS(Keepalived·DRBD)**가 함께 얽혀 있습니다. 기본 Kubernetes Probe만으로는 아래 운영 문제가 반복됩니다.

| 기존 운영 환경의 문제 | OpsFlow HA Operator의 해결 방식 |
| :--- | :--- |
| **DB/NFS 장애 시 하위 파드 연쇄 재시작 & 알림 폭탄** | `dependsOn` 크로스 네임스페이스 DAG로 하위 복구 자동 억제(`Suppressed`) + **근본 원인 알림 1건**만 발송 |
| **Active-Standby 절체 시점·RTO 추적 불가 & Split-Brain 위험** | `VIPBinding` / `PodReady` / `Exec`로 Active 자동 판별, **실측 RTO(ms)** 기록, 양쪽 Active/다운 시 즉시 `Critical` 경보 |
| **엔진 자체 HA(VIP·Readiness)와 Operator 간 충돌** | `ObserveOnly`(관측·RTO·알림 전용)와 `LabelPatch`(동적 Service 라벨 절체) 모드 분리 |
| **Active VIP 노드의 Ingress 장애를 단순 Degraded로 오판** | `coLocatedWithPolicy`로 Active 노드 동반 Ingress 장애 시 즉시 `Critical` 승격 |
| **무한 재시작 루프 · 기동 중 파드 오삭제 · `OnDelete` STS 오동작** | Cooldown, 시간당 서킷 브레이커(`CircuitOpen`), `startupProbe` 유예, Active 파드 보호, `OnDelete` StatefulSet 자동 가드 |

---

## 🏗️ 2. 아키텍처

Reconcile 루프가 네트워크 I/O로 블로킹되지 않도록 **비동기 백그라운드 Prober 워커 풀**과 **Controller-Runtime Reconciler**를 완전히 분리했습니다.

```mermaid
flowchart LR
    subgraph Targets["감시 대상 하이브리드 인프라"]
        direction TB
        T1["🗄️ Host Infra VIP<br/>(RDBMS / NFS)"]
        T2["⚡ Active-Standby<br/>(hostNetwork + VIP / PodReady)"]
        T3["🌐 Co-Located Ingress<br/>(hostPort: 443)"]
        T4["🧩 Distributed Web/API<br/>(Multi-Namespace)"]
    end

    subgraph Engine["OpsFlow HA Operator"]
        direction TB
        P["⚙️ Async Prober Pool<br/>(HTTP · TCP · Exec · PodReady · VIP)"]
        CH(("GenericEvent"))
        R["🧠 Policy Reconciler<br/>(DAG 억제 · RTO 실측 · Co-Location)"]
        G["🛡️ Blast-Radius Remediator<br/>(Cooldown · CircuitOpen · Active 보호)"]
        N["🔔 Dedup Notifier<br/>(Webhook · 사설 TLS · Slack)"]
        TOP["📊 PlatformTopology<br/>(전 계층 통합 상태 뷰)"]

        P --> CH --> R
        R --> G
        R --> N
        R -.->|"Status Watch"| TOP
    end

    T1 & T2 & T3 & T4 <-->|"Non-Blocking Probe"| P
    R -->|"Prometheus /metrics & K8s Events"| OBS["📈 Observability"]
```

---

## 💻 3. 한눈에 보는 운영 화면

`kubectl` 한 줄로 전체 플랫폼의 정상 비율과 **현재 발생 중인 근본 원인(Root Cause)**만 즉시 확인할 수 있습니다.

```bash
# 1) 플랫폼 전체 통합 요약 (하위 Suppressed 항목은 제외하고 진짜 근본 원인만 노출)
$ kubectl get ptopo
NAME                    PHASE      HEALTHY   ROOTCAUSES              AGE
hybrid-3node-platform   Critical   3/7       host-rdbms(Critical)    14d

# 2) 개별 워크로드 상태 · Active 위치 · 실측 RTO · 1시간 내 복구 횟수 조회
$ kubectl -n opsflow-system get whp
NAME                 MODE               PHASE        READY   TOTAL   ACTIVENODE   RTO(ms)   REMEDIATIONS(1h)   AGE
host-rdbms           ExternalEndpoint   Critical     0       1                    0         0                  14d
host-nfs             ExternalEndpoint   Healthy      1       1                    0         0                  14d
media-core-ha        ActiveStandby      Healthy      2       2       node-2       1840      0                  14d
session-control-ha   ActiveStandby      Suppressed   2       2       node-1       920       0                  14d
ingress-gateway      Distributed        Healthy      2       2                    0         0                  14d
backend-web-msa      Distributed        Suppressed   0       4                    0         0                  14d
```

<details>
<summary><b>📄 정책 선언 예시 보기 (Active-Standby + 의존성 억제 + 안전 가드)</b></summary>

```yaml
apiVersion: resilience.opsflow.io/v1alpha1
kind: WorkloadHealthPolicy
metadata:
  name: media-core-ha
  namespace: opsflow-system
spec:
  mode: ActiveStandby
  layer: VoiceControl-AS
  targetRef:
    namespace: realtime
    kind: StatefulSet
    labelSelector:
      matchLabels:
        app: media-core
  dependsOn:
    - name: host-rdbms
    - name: host-nfs
  probe:
    protocol: PodReady
    intervalSeconds: 5
    activeDetection:
      method: VIPBinding
      vipAddress: "192.0.2.18"
      containerName: media-engine
  failover:
    strategy: ObserveOnly          # 또는 LabelPatch (Service 라벨 자동 스위칭)
    detectSplitBrain: true
  remediation:
    enabled: true
    protectActivePod: true         # 통화/세션 중인 Active 파드 자동 삭제 차단
    respectStartupProbe: true      # 초기 기동 중 파드 복구 유예
    actions: [DeleteUnhealthyPod]
    cooldownSeconds: 300
    maxAttemptsPerHour: 2
```

</details>

---

## 📦 4. CRD 및 메트릭

### Custom Resource Definitions (`resilience.opsflow.io/v1alpha1`)

| CRD | Scope | 단축명 | 핵심 역할 |
| :--- | :---: | :---: | :--- |
| **`WorkloadHealthPolicy`** | Namespaced | `whp` | 컴포넌트별 프로브, Active-Standby 절체/RTO 측정, `dependsOn` 억제, 자가 복구 정책 |
| **`NotificationPolicy`** | Namespaced | `npol` | Webhook(Go 템플릿 · 사설 CA/`insecureSkipVerify`) & Slack 채널, 중복 억제, MTTR/RTO 복구 알림 |
| **`PlatformTopology`** | Cluster | `ptopo` | 5개 계층(`HostInfra` · `ClusterInfra` · `Ingress` · `VoiceControl-AS` · `WebAPI`) 통합 뷰 및 근본 원인 요약 |

### Prometheus 커스텀 메트릭 (`/metrics`)

| 메트릭 | 타입 | 주요 라벨 | 설명 |
| :--- | :---: | :--- | :--- |
| `opsflow_workload_health_status` | `Gauge` | `namespace, policy, mode, layer` | 정책 정상 여부 (`1` = Healthy, `0` = Unhealthy/Suppressed) |
| `opsflow_failover_total` | `Counter` | `namespace, policy, from_node, to_node` | Active-Standby 절체 누적 횟수 |
| `opsflow_failover_rto_seconds` | `Gauge` | `namespace, policy` | 최근 절체에서 측정된 실측 RTO(초) |
| `opsflow_remediation_total` | `Counter` | `namespace, policy, action, result` | 자가 복구 실행 통계 (`success`, `error`, `open`, `skipped_ondelete`) |

---

## 🚀 5. 빌드 및 배포 가이드

### ① 빌드 환경 — 테스트 및 오프라인 이미지 번들 생성

```bash
# 단위 테스트 및 5대 HA 시나리오 통합 테스트 실행
make tidy
make test            # 오프라인/일반 환경 즉시 실행
make test-envtest    # (선택) 실제 kube-apiserver/etcd envtest 실행

# 컨테이너 이미지 빌드 + 폐쇄망 반입용 tar 번들 생성
./scripts/build-offline-bundle.sh
# → dist/opsflow-ha-operator-v0.1.0-offline.tar
```

### ② 클러스터 배포 — 폐쇄망 3노드 HA 환경

```bash
# 1. 전 노드의 containerd(k8s.io)에 오프라인 이미지 적재
./scripts/deploy-local.sh image-load dist/opsflow-ha-operator-v0.1.0-offline.tar

# 2. Helm 차트 설치 (기본 imagePullPolicy: Never)
helm upgrade --install opsflow-ha-operator ./charts/opsflow-ha-operator \
  -n opsflow-system --create-namespace

# 3. 3노드 레퍼런스 샘플 적용
kubectl apply -f config/samples/3node-ha-example.yaml
```

> [!TIP]
> **현장 운영 보안 분리**: 사내 IP·도메인·실제 워크로드가 포함된 운영 매니페스트는 `.gitignore`로 제외된 `deploy/local/` 경로에 두고 `./scripts/deploy-local.sh install`로 적용하면, 오픈소스 저장소에 민감 정보가 절대 노출되지 않습니다.

---

## 📂 6. 프로젝트 구조

```text
opsflow-ha-operator/
├── api/v1alpha1/          # 3종 CRD 스키마, kubebuilder 마커, DeepCopy
├── cmd/main.go            # Controller Manager 및 비동기 Prober 부트스트랩
├── internal/
│   ├── prober/            # 비동기 워커 풀, HTTP/TCP/Exec/PodReady/VIP 판별기
│   ├── dependency/        # 크로스 네임스페이스 의존성 DAG 및 순환 참조 탐지
│   ├── remediation/       # Cooldown · Circuit Breaker · OnDelete · Active 보호 가드
│   ├── notifier/          # Webhook(Go 템플릿/사설 TLS) · Slack · 중복 억제 캐시
│   ├── metrics/           # Prometheus 커스텀 메트릭 4종
│   └── controller/        # 3종 Reconciler 및 5대 장애 시나리오 통합 테스트
├── charts/                # 폐쇄망 대응 Helm Chart (CRD · RBAC · ServiceMonitor 포함)
├── config/                # Kustomize CRD · RBAC · Manager · 범용 샘플 YAML
└── scripts/               # 오프라인 이미지 번들링 및 클러스터 배포 스크립트
```

---

## 🔧 7. 확장 방법

- **프로브 프로토콜 추가**: `api/v1alpha1/common_types.go`의 `ProbeProtocol` 확장 → `internal/prober/prober.go`에 프로브 핸들러 추가
- **자가 복구 액션 추가**: `RemediationActionType` enum 확장 → `internal/remediation/remediator.go`에 실행 로직 추가
- **알림 페이로드 커스터마이징**: 코드 수정 없이 `NotificationPolicy.spec.channels.webhook.bodyTemplate`에 Go 템플릿(`{{.PolicyName}}`, `{{.Phase}}`, `{{.FailoverRTOMs}}`, `{{.MTTRSeconds}}`, `{{.RootCause}}`) 지정
