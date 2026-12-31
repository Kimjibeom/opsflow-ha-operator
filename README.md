<div align="center">

# 🛡️ OpsFlow HA Operator

**분산 파드 · `hostNetwork` Active-Standby · 외부 호스트 VIP 인프라를 하나로 묶어 감시하고,<br/>실측 RTO 추적 · 의존성 기반 복구 억제 · 삭제 직전 장애 증거 캡처 · 안전 자가 치유를 수행하는 Kubernetes Operator**

[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![Kubebuilder](https://img.shields.io/badge/Kubebuilder-v4-326CE5?style=flat-square&logo=kubernetes&logoColor=white)](https://book.kubebuilder.io/)
[![Prometheus](https://img.shields.io/badge/Metrics-Prometheus-E6522C?style=flat-square&logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Air-Gapped](https://img.shields.io/badge/Deploy-Air--Gapped%20Ready-2EA44F?style=flat-square)](#5-빌드-및-배포-가이드)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue?style=flat-square)](LICENSE)

[목표 및 비교](#-1-목표-및-기존-도구와의-역할-비교) · [아키텍처](#-2-아키텍처-및-자동-복구-흐름) · [운영 화면](#-3-한눈에-보는-운영-화면) · [CRD 설계](#-4-crd-및-메트릭) · [배포 가이드](#-5-빌드-및-배포-가이드) · [운영 런북](docs/runbook.md)

</div>

---

## 🎯 1. 목표 및 기존 도구와의 역할 비교

실제 온프레미스·하이브리드 HA 클러스터에는 **일반 분산 파드**뿐 아니라 **`hostNetwork` + VIP 기반 Active-Standby 워크로드**와 외부 호스트 DB/NFS(Keepalived·DRBD)가 함께 얽혀 있습니다. 기본 Kubernetes Probe만으로는 아래 운영 문제가 반복됩니다.

| 기존 운영 환경의 문제 | OpsFlow HA Operator의 해결 방식 |
| :--- | :--- |
| **DB/NFS 장애 시 하위 파드 연쇄 재시작 & 알림 폭탄** | `dependsOn` 크로스 네임스페이스 DAG로 하위 복구 자동 억제(`Suppressed`) + **근본 원인 알림 1건**만 발송 |
| **Active-Standby 절체 시점·RTO 추적 불가 & Split-Brain 위험** | `VIPBinding` / `PodReady` / `Exec`로 Active 자동 판별, **실측 RTO(ms)**(프로브 주기 미만 빠른 절체 포함) 기록, 양쪽 Active/다운 시 즉시 `Critical` 경보 |
| **엔진 자체 HA(VIP·Readiness)와 Operator 간 충돌** | `ObserveOnly`(관측·RTO·알림 전용)와 `LabelPatch`(동적 Service 라벨 절체) 모드 분리 |
| **Active VIP 노드의 Ingress 장애를 단순 Degraded로 오판** | `coLocatedWithPolicy`로 Active 노드 동반 Ingress(`hostPort: 443`) 장애 시 즉시 `Critical` 승격 |
| **무한 재시작 루프 · 기동 중 파드 오삭제 · `OnDelete` STS 오동작** | Cooldown, 시간당 서킷 브레이커(`CircuitOpen`), `startupProbe` 유예, Active 파드 보호(미식별 시 Fail-Safe 포함), `OnDelete` StatefulSet 자동 가드 |
| **자동 복구로 파드 삭제 후 장애 로그·원인 유실** | `DeleteUnhealthyPod` 실행 **직전**에 로그(이전 크래시 로그 포함)·종료 사유(`OOMKilled` 등)·최근 K8s 이벤트를 `ConfigMap`으로 자동 캡처 및 알림 첨부 |

### Kubernetes 기본 복구 · Prometheus 스택과의 역할 차이

| 구분 | Kubernetes 기본 복구 (`livenessProbe` / ReplicaSet) | Prometheus + Grafana + Loki | **OpsFlow HA Operator** |
| :--- | :--- | :--- | :--- |
| **핵심 역할** | 개별 파드 1개 생존 유지 | 시계열 추이(7~30일) 분석 · 전체 로그 검색 · 대시보드 | **하이브리드 HA 판단 · 의존성 억제 · 안전 자가 복구** |
| **외부 VIP + K8s 통합 판별** | 불가 (클러스터 내부 파드만 인식) | Blackbox Exporter + PromQL 별도 조합 필요 | **기본 내장** (`PlatformTopology` 5계층 통합 뷰) |
| **직접 복구 조치 (Actuation)** | 단순 무한 재시작 (`CrashLoopBackOff`) | 불가 (관측·알림 전용) | **안전 가드 기반 제어 복구** + 삭제 직전 증거 캡처 |
| **상호 보완 관계** | 파드 재생성 실행 엔진 | 장기 성능·로그 분석 (**Operator의 `/metrics` 수집 연동**) | 응급 판단·자동 복구·RTO 메트릭 공급원 |

---

## 🏗️ 2. 아키텍처 및 자동 복구 흐름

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
        G["🛡️ Blast-Radius Remediator<br/>(5중 가드 · 삭제 직전 증거 캡처)"]
        N["🔔 Dedup Notifier<br/>(Webhook · 사설 TLS · Slack)"]
        TOP["📊 PlatformTopology<br/>(전 계층 통합 상태 뷰)"]

        P --> CH --> R
        R --> G
        R --> N
        R -.->|"Status Watch"| TOP
    end

    T1 & T2 & T3 & T4 <-->|"Non-Blocking Probe"| P
    G -->|"Pre-Deletion Snapshot"| CM["🗂️ Evidence ConfigMap"]
    R -->|"Prometheus /metrics & K8s Events"| OBS["📈 Observability"]
```

### 자동 복구 5단계 파이프라인

1. **비동기 장애 감지**: `intervalSeconds` 주기로 `PodReady`, `TCP`, `HTTP`, `Exec`, `VIPBinding`(`ip` → `/usr/sbin/ip` → `/sbin/ip` → `ifconfig` 자동 폴백) 프로브를 수행합니다.
2. **상위 의존성 억제 (`dependsOn` DAG)**: 상위 DB/NFS 등이 이미 장애 상태라면 하위 정책을 `Suppressed`로 전환하고 **복구와 알림을 모두 억제**합니다.
3. **5중 폭발 반경 안전 가드 (`Remediator`)**:
   - **Cooldown**: 직전 복구 후 `cooldownSeconds`(기본 180초) 동안 대기
   - **서킷 브레이커 (`maxAttemptsPerHour`)**: 1시간 슬라이딩 윈도우 한도 초과 시 `CircuitOpen` 전환 후 자동 복구 중단
   - **기동/종료 유예 (`respectStartupProbe`)**: `Pending`, `startupProbe` 미통과, 종료 중인 파드 제외
   - **Active 파드 보호 (`protectActivePod`)**: `ActiveStandby`의 Active 파드 삭제 차단 + **Active 미식별(`activePodName == ""`) 시에도 정상 실행 중(`Running`) 파드 삭제 차단 Fail-Safe**
   - **`OnDelete` StatefulSet 가드**: `RolloutRestart` 시 `OnDelete` 전략 StatefulSet은 자동 폴백/스킵
4. **삭제 직전 장애 증거 자동 캡처 (`captureEvidence`)**:
   - `DeleteUnhealthyPod` 실행 직전(최대 4초 Best-Effort 타임아웃)에 **컨테이너 로그(`tailLines`, 재시작 이력 시 `--previous` 포함) · 종료 사유(`OOMKilled`, `ExitCode`) · 최근 K8s 이벤트**를 `evidence-<정책명>-<시각>` ConfigMap에 저장합니다.
   - 정책당 최신 `maxRetainedPerPolicy`(기본 5건)만 유지하고 오래된 항목은 자동 정리하며, `status.lastEvidenceRef` · `EvidenceCaptured` 이벤트 · Webhook/Slack 알림 페이로드에 함께 기록합니다.
5. **단계별 에스컬레이션 & 회복 추적**:
   - `actions` 순서대로 `DeleteUnhealthyPod`(1회당 비정상 파드 1개만 삭제) → `RolloutRestart` → `RunRemediationJob`을 수행하고, 회복 시 `MTTR(초)` 및 절체 `RTO(ms)`를 기록합니다.

---

## 💻 3. 한눈에 보는 운영 화면

`kubectl` 한 줄로 전체 플랫폼의 정상 비율, 근본 원인(Root Cause), Active 위치, 삭제 직전 장애 증거까지 즉시 확인할 수 있습니다.

```bash
# 1) 플랫폼 전체 통합 요약 (하위 Suppressed 항목은 제외하고 진짜 근본 원인만 노출)
$ kubectl get ptopo
NAME                    PHASE      HEALTHY   ROOTCAUSES              AGE
hybrid-ha-platform      Critical   3/7       host-rdbms(Critical)    14d

# 2) 개별 워크로드 상태 · Active 위치 · 실측 RTO · 1시간 내 복구 횟수 조회
$ kubectl -n opsflow-system get whp
NAME                 MODE               PHASE        READY   TOTAL   ACTIVENODE   RTO(ms)   REMEDIATIONS(1h)   AGE
host-rdbms           ExternalEndpoint   Critical     0       1                    0         0                  14d
host-nfs             ExternalEndpoint   Healthy      1       1                    0         0                  14d
media-core-ha        ActiveStandby      Healthy      2       2       node-2       1840      0                  14d
session-control-ha   ActiveStandby      Suppressed   2       2       node-1       920       0                  14d
ingress-gateway      Distributed        Healthy      2       2                    0         0                  14d
backend-web-msa      Distributed        Suppressed   0       4                    0         0                  14d

# 3) 자동 복구 직전 캡처된 장애 증거 조회 (로그 · 종료 사유 · K8s 이벤트)
$ kubectl -n opsflow-system get cm -l resilience.opsflow.io/evidence=true
$ kubectl -n opsflow-system describe cm <evidence-configmap-name>

# 4) 정기 배포·점검 시 일시 정지 / 재개
$ kubectl -n opsflow-system scale deploy/opsflow-ha-operator --replicas=0
$ kubectl -n opsflow-system scale deploy/opsflow-ha-operator --replicas=2
```

<details>
<summary><b>📄 정책 선언 예시 보기 (Active-Standby + 의존성 억제 + 안전 가드 + 증거 캡처)</b></summary>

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
    captureEvidence:               # 생략 시 기본 활성화 (Loki 등 외부 로그 스택 사용 시 enabled: false 가능)
      enabled: true
      tailLines: 80
      maxRetainedPerPolicy: 5
```

</details>

---

## 📦 4. CRD 및 메트릭

### Custom Resource Definitions (`resilience.opsflow.io/v1alpha1`)

| CRD | Scope | 단축명 | 핵심 역할 |
| :--- | :---: | :---: | :--- |
| **`WorkloadHealthPolicy`** | Namespaced | `whp` | 컴포넌트별 프로브, Active-Standby 절체/RTO 측정, `dependsOn` 억제, 자가 복구·증거 캡처 정책 |
| **`NotificationPolicy`** | Namespaced | `npol` | Webhook(Go 템플릿 · 사설 CA/`insecureSkipVerify`) & Slack 채널, 중복 억제, MTTR/RTO/증거 알림 |
| **`PlatformTopology`** | Cluster | `ptopo` | 5개 계층(`HostInfra` · `ClusterInfra` · `Ingress` · `VoiceControl-AS` · `WebAPI`) 통합 뷰 및 근본 원인 요약 |

### Prometheus 커스텀 메트릭 (`/metrics`)

정책 삭제나 `mode`/`layer` 변경 시 이전 라벨 시계열은 자동으로 정리됩니다.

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

### ② 클러스터 배포 — 폐쇄망 멀티노드 HA 환경

```bash
# 1. 전 노드의 containerd(k8s.io)에 오프라인 이미지 적재
./scripts/deploy-local.sh image-load dist/opsflow-ha-operator-v0.1.0-offline.tar

# 2. Helm 차트 설치 (기본 imagePullPolicy: Never)
helm upgrade --install opsflow-ha-operator ./charts/opsflow-ha-operator \
  -n opsflow-system --create-namespace

# 3. 멀티노드 레퍼런스 샘플 적용
kubectl apply -f config/samples/multinode-ha-example.yaml
```

> [!TIP]
> **현장 운영 보안 분리 & 간편 설정**: 사내 IP·도메인·실제 워크로드가 포함된 운영 설정은 `.gitignore`로 제외된 `deploy/local/` 경로에 둡니다. `config/samples/stack.env.example`을 참고해 `deploy/local/stack.env`(VIP·포트·Webhook URL 등)만 수정하고 `./scripts/deploy-local.sh install`을 실행하면, 매니페스트 본문을 건드리지 않고 바로 적용됩니다.

---

## 📂 6. 프로젝트 구조

```text
opsflow-ha-operator/
├── api/v1alpha1/          # 3종 CRD 스키마, kubebuilder 마커, DeepCopy
├── cmd/main.go            # Controller Manager 및 비동기 Prober/LogFetcher 부트스트랩
├── internal/
│   ├── prober/            # 비동기 워커 풀, HTTP/TCP/Exec/PodReady/VIP 판별기
│   ├── dependency/        # 크로스 네임스페이스 의존성 DAG 및 순환 참조 탐지
│   ├── remediation/       # Cooldown · Circuit Breaker · OnDelete · Active 보호 · 삭제 직전 증거 캡처
│   ├── notifier/          # Webhook(Go 템플릿/사설 TLS) · Slack · 중복 억제 캐시
│   ├── metrics/           # Prometheus 커스텀 메트릭 4종 및 Stale 시계열 정리
│   └── controller/        # 3종 Reconciler 및 5대 장애 시나리오 통합 테스트
├── charts/                # 폐쇄망 대응 Helm Chart (CRD · RBAC · ServiceMonitor 포함)
├── config/                # Kustomize CRD · RBAC · Manager · 범용 샘플 YAML
├── docs/                  # 운영·장애 대응 런북 (runbook.md)
└── scripts/               # 오프라인 이미지 번들링 및 클러스터 배포 스크립트
```

---

## 🔧 7. 확장 방법

- **프로브 프로토콜 추가**: `api/v1alpha1/common_types.go`의 `ProbeProtocol` 확장 → `internal/prober/prober.go`에 프로브 핸들러 추가
- **자가 복구 액션 추가**: `RemediationActionType` enum 확장 → `internal/remediation/remediator.go`에 실행 로직 추가
- **알림 페이로드 커스터마이징**: 코드 수정 없이 `NotificationPolicy.spec.channels.webhook.bodyTemplate`에 Go 템플릿(`{{.PolicyName}}`, `{{.Phase}}`, `{{.FailoverRTOMs}}`, `{{.MTTRSeconds}}`, `{{.RootCause}}`, `{{.EvidenceRef}}`, `{{.EvidenceSummary}}`) 지정
