# infersvc

`infersvc` 是面向 Kubernetes 集群的分布式大模型推理与服务编排 Operator（API 组 `infer.scclabs.dev/v1alpha1`）。它基于 Gateway API / `llm-d`（Gateway API Inference Extension）与 `LeaderWorkerSet` 编排推理工作负载，向上对接 `ModelHub`（`modelhub.scclabs.dev/v1alpha1`）与 `Workspace`（`workspace.scclabs.dev/v1alpha1`）。

本文件是唯一的文档来源：架构、安装、CRD 字段、编排机制、运维与开发流程都在这里。

## 目录

- [1. 概览](#1-概览)
- [2. 架构](#2-架构)
- [3. 安装与升级](#3-安装与升级)
  - [3.1 前置条件](#31-前置条件)
  - [3.2 Helm 安装](#32-helm-安装)
  - [3.3 Chart 与 Manager 参数](#33-chart-与-manager-参数)
  - [3.4 本地开发部署](#34-本地开发部署)
- [4. CRD 参考](#4-crd-参考)
  - [4.1 InferenceService](#41-inferenceservice)
  - [4.2 LoRABinding](#42-lorabinding)
  - [4.3 RolloutChannel](#43-rolloutchannel)
  - [4.4 ModelRoute](#44-modelroute)
  - [4.5 TokenRateLimitPolicy](#45-tokenratelimitpolicy)
  - [4.6 伴生资源代管](#46-伴生资源代管)
- [5. 编排与调度机制](#5-编排与调度机制)
  - [5.1 拓扑编译](#51-拓扑编译)
  - [5.2 ModelHub 与直接 PVC 挂载](#52-modelhub-与直接-pvc-挂载)
  - [5.3 InstanceType 机型引用](#53-instancetype-机型引用)
  - [5.4 llm-d InferencePool 与 EPP](#54-llm-d-inferencepool-与-epp)
  - [5.5 EPP 指标映射与引擎版本兼容性](#55-epp-指标映射与引擎版本兼容性)
  - [5.6 计费段落](#56-计费段落)
- [6. 观测与运维](#6-观测与运维)
- [7. 开发](#7-开发)

---

## 1. 概览

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceService` | `isvc` | Namespace | 推理模型池：编译为 `Deployment` / `LeaderWorkerSet`、`Service`、`InferencePool` + `EPP`、`KEDA ScaledObject` 与可选伴生资源 |
| `LoRABinding` | `lora` | Namespace | 将 `ModelHub` 中的 LoRA 适配器热挂载到 `SharedMultiLoRA` 基座 `InferenceService`，更新 Base LoRA ConfigMap 并注册 EPP |
| `RolloutChannel` | `rchan` | Namespace | 协调 RL 在线采样（`TrainTask` 与 `RLRollout` `InferenceService`）的排空、权重同步状态与 KV 刷新 |
| `ModelRoute` | `mroute` | Namespace | 暴露逻辑模型名，编译为 Gateway API `HTTPRoute`（支持多后端权重与 Fallback） |
| `TokenRateLimitPolicy` | `trlp` | Namespace | 声明按用户/等级的 RPM/TPM/并发流限速与 EPP 优先级映射，编译为策略 `ConfigMap` |

## 2. 架构

```text
InferenceService ──► InferenceServiceReconciler
                       ├─ 工作负载: Deployment（单机 / Canary / Prefill+Decode）或 LeaderWorkerSet（多机）
                       ├─ 服务与路由: ClusterIP Service + InferencePool + EPP (Deployment/Service/Role/RB)
                       ├─ 弹性伸缩: KEDA ScaledObject（配置 spec.autoscaling 时）
                       └─ 伴生 CR（可选）: ModelRoute / TokenRateLimitPolicy / LoRABinding

LoRABinding ───────► LoRABindingReconciler ──► Base LoRA ConfigMap + EPP 适配器注册（可选 ValidatingWebhook）
RolloutChannel ────► RolloutChannelReconciler ──► 协调 TrainTask 与 RLRollout InferenceService 同步状态
ModelRoute ────────► ModelRouteReconciler ──► Gateway API HTTPRoute
TokenRateLimitPolicy ──► TokenRateLimitPolicyReconciler ──► 策略 ConfigMap
```

`pkg/inferpack` 为纯函数编译器，无 I/O，负责把 CRD 规格编译为上述 Kubernetes 对象；`internal/controller` 负责资源读取、OwnerReference 管理与状态回写。

## 3. 安装与升级

### 3.1 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.28+ | — |
| Gateway API | `gateway.networking.k8s.io/v1`（`HTTPRoute`） | `ModelRoute` 无法渲染 `HTTPRoute` |
| Gateway API Inference Extension | `inference.networking.k8s.io/v1`（`InferencePool`） | `InferenceService` 跳过 `InferencePool` 或报告渲染错误 |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `MultiNode` 拓扑无法创建 `LWS` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 配置 `spec.autoscaling` 时需要 |
| ModelHub | 可选，`modelhub.scclabs.dev/v1alpha1`（`ModelArtifact` / `ModelCache`） | 可改用 `modelRef.pvcName` 直接挂载 PVC |
| Workspace | 可选，`workspace.scclabs.dev/v1alpha1`（`InstanceType`） | 配置 `spec.instanceTypeRef` 时需要；未安装时进入 `Degraded` |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 用于签发 `LoRABinding` ValidatingWebhook 证书 |

### 3.2 Helm 安装

Chart 位于 `charts/infersvc`，发布到 `oci://ghcr.io/scclabs/charts/infersvc`：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace
```

如需启用 `LoRABinding` 准入校验 Webhook（需集群已安装 `cert-manager`）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set webhook.enabled=true
```

验证安装：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
kubectl get isvc,lora,rchan,mroute,trlp -A
```

### 3.3 Chart 与 Manager 参数

| Chart 参数 | 默认 | 说明 |
| --- | --- | --- |
| `image.repository` / `tag` | `ghcr.io/scclabs/infersvc` / Chart `appVersion` | 镜像地址与标签 |
| `replicas` | `1` | 控制器副本数 |
| `leaderElection` | `false` | 多副本部署建议开启 |
| `extraArgs` | `[]` | 追加到 manager 容器的启动参数 |
| `crds.install` / `crds.keep` | `true` / `true` | 安装与卸载时保留 CRD |
| `webhook.enabled` | `false` | 启用 `LoRABinding` ValidatingWebhook（`failurePolicy: Ignore`） |
| `rbac.create` | `true` | 创建 ClusterRole / ClusterRoleBinding |
| `serviceAccount.create` / `name` | `true` / `""` | ServiceAccount 配置 |
| `resources` | 50m/128Mi 请求，500m/512Mi 限制 | 资源配额 |
| `imagePullSecrets` / `nodeSelector` / `tolerations` / `affinity` / `podAnnotations` / `podLabels` | 空 | Pod 调度与元数据 |

Manager CLI 参数（`cmd/main.go`）：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | Metrics 监听地址，`0` 表示关闭 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` |
| `--leader-elect` | `false` | 启用 Leader 选举（ID: `infer.scclabs.dev`） |
| `--enable-http2` | `false` | 为 Metrics 服务启用 HTTP/2 |
| `--enable-webhooks` | `false` | 启用 `LoRABinding` 准入 Webhook（端口 9443） |

### 3.4 本地开发部署

```bash
make install          # 安装 CRD 到当前 kubeconfig 集群
make run              # 本机运行 manager
make uninstall        # 卸载 CRD
```

## 4. CRD 参考

样例清单位于 `config/samples/`（`test/samples` 会在 envtest 中逐个校验）。

### 4.1 InferenceService

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: InferenceService
metadata:
  name: qwen3-32b-shared-base
  namespace: infer-shared
spec:
  displayName: "Qwen3-32B 共享基座推理池"
  desiredState: Running                  # Running | Stopped
  poolMode: SharedMultiLoRA              # DedicatedTenant | PublicMaaS | SharedMultiLoRA | RLRollout
  billingMode: OnDemand                  # OnDemand | Spot
  pricePerReplicaHour: "16.00"
  queueName: ondemand                    # 可选：Kueue LocalQueue（写入 Pod 标签 kueue.x-k8s.io/queue-name）
  instanceTypeRef: h800-2x               # 可选：引用集群级 workspace InstanceType
  modelRef:
    namespace: modelhub-public
    name: qwen3-32b-instruct-bf16        # 或使用 pvcName 直接挂载 PVC
  engine:
    type: vllm                           # vllm | sglang | triton
    image: cr.example.com/public/vllm-openai:v0.9.2
    maxModelLen: 32768
    gpuMemoryUtilization: "0.90"
  topology:
    mode: Auto                           # Auto | SingleNode | MultiNode | Disaggregated
    replicas: 2
    tensorParallelSize: 2
    pipelineParallelSize: 1
    resourcesPerWorker:
      gpus: 2
      gpuModel: H800-80G
      cpu: "16"
      memory: 160Gi
      shmRatio: "0.5"
  scheduling:
    nodeSelector:
      topology.kubernetes.io/zone: zone-a
  routingAndCache:
    kvCacheRoutingMode: Heuristic        # Heuristic | PreciseEvents
    enforceTenantCacheSalt: true
    cpuOffloadGiB: 32
    eppImage: ""                         # 缺省 registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0
  multiLoRA:
    enabled: true
    maxActiveLoRAsPerReplica: 16
    maxCPULoRAsPerReplica: 64
    maxLoRARank: 64
  autoscaling:
    minReplicas: 1
    maxReplicas: 8
    scaleUpQueueDepthThreshold: 12
    scaleUpKVCacheThresholdPercent: 82
    stabilizationWindowSeconds: 180
```

`status` 关键字段：`phase`（`Pending` / `WarmingCache` / `Starting` / `Ready` / `Updating` / `Degraded` / `Stopped`）、`activeModelDigest`、`instanceType`、`boundModelCache`、`inferencePoolName`、`eppServiceEndpoint`、`readyReplicas`、`desiredReplicas`、`activeLoRABindings`、`currentRevision`、`canaryRevision`、`segments[]`、`billingTotals`（被 64 段上限裁剪掉的历史合计）、`conditions[]`。

### 4.2 LoRABinding

将 `ModelHub` 中的 LoRA 适配器挂载至 `SharedMultiLoRA` 基座池：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: LoRABinding
metadata:
  name: acme-finance-copilot-v1
  namespace: forge-acme
spec:
  exposedModelName: "acme/finance-copilot:v1.2"
  adapterArtifactRef:
    namespace: forge-acme
    name: finance-qwen3-lora-r32
  targetBaseServiceRef:
    namespace: infer-shared
    name: qwen3-32b-shared-base
```

`LoRABinding` 控制器负责校验目标基座与 Rank、更新基座的 LoRA ConfigMap（删除时自动重算并清理）并维护 `status.phase`（`Pending` / `WarmingCache` / `Loading` / `Active` / `Unloading` / `Failed`）、`loadedReplicas`、`registeredInEPP`。

启用 `--enable-webhooks` 时，`LoRABindingValidator` 在 `CREATE`/`UPDATE` 时校验：
1. `adapterArtifactRef.spec.loraSpec.rank <= targetBaseServiceRef.spec.multiLoRA.maxLoRARank`；
2. 若两侧均非空，校验 `adapterArtifactRef.spec.baseModelRef.ociDigest` 与目标基座 `status.activeModelDigest` 一致。

### 4.3 RolloutChannel

协调上游 `TrainTask` 与 `poolMode: RLRollout` `InferenceService` 的在线权重同步：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: RolloutChannel
metadata:
  name: grpo-finance-rollout-chan
  namespace: forge-acme
spec:
  trainTaskRef:
    namespace: forge-acme
    name: grpo-finance-run04
  rolloutServiceRef:
    name: qwen3-32b-rl-rollout-pool
  targetPolicyVersion: "step-1200"
  transport:
    protocol: nccl-rdma                  # nccl-rdma | nixl-rdma
    drainTimeoutSeconds: 30
    abortInFlightOnTimeout: true
    flushEPPAndEngineKVCache: true
```

`status.phase`：`Idle` / `Draining` / `SyncingWeights` / `FlushingCache` / `Serving` / `Faulted`。

### 4.4 ModelRoute

编译为 Gateway API `HTTPRoute`：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: ModelRoute
metadata:
  name: public-qwen3-32b
  namespace: infer-public
spec:
  modelName: "Qwen/Qwen3-32B"
  visibility: Public                     # Public | TenantPrivate
  gatewayRef:
    name: infersvc-ai-gateway
    namespace: infer-system
  pricing:
    inputPricePerMillion: "2.00"
    cachedInputPricePerMillion: "0.40"
    outputPricePerMillion: "8.00"
  backends:
    - serviceRef:
        name: qwen3-32b-prod-v1
      weight: 90
    - serviceRef:
        name: qwen3-32b-canary-v2
      weight: 10
  fallbackServiceRef:
    name: qwen3-32b-shared-backup
```

### 4.5 TokenRateLimitPolicy

校验 Tiers 唯一性并编译为策略 `ConfigMap`（供网关消费）：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: TokenRateLimitPolicy
metadata:
  name: global-maas-tier-policy
  namespace: infer-public
spec:
  targetGatewayRef:
    name: infersvc-ai-gateway
  defaultTier: free
  enforceStreamIncludeUsage: true
  enableAbortedStreamFallbackMetering: true
  tiers:
    - name: enterprise
      eppPriorityLevel: 100
      fairnessWeight: 10
      limitsPerUser:
        requestsPerMinute: 600
        tokensPerMinute: 1000000
        maxConcurrentStreams: 32
        maxOutputTokensPerRequest: 16384
    - name: free
      eppPriorityLevel: 10
      fairnessWeight: 1
      limitsPerUser:
        requestsPerMinute: 15
        tokensPerMinute: 20000
        maxConcurrentStreams: 2
        maxOutputTokensPerRequest: 4096
```

### 4.6 伴生资源代管

在 `InferenceService.spec` 中声明 `routing`、`rateLimit`、`loras` 时，控制器直接创建并以控制器 `OwnerReference` 持有对应伴生 CR（带标签 `infer.scclabs.dev/companion=<Kind>` 与 `app.kubernetes.io/managed-by=infersvc`）：

| 声明字段 | 生成对象 | 命名规则 |
| --- | --- | --- |
| `spec.routing`（`enabled` 缺省 `true`） | `ModelRoute` | `<InferenceService>` |
| `spec.rateLimit`（`enabled` 缺省 `true`） | `TokenRateLimitPolicy` | `<InferenceService>-ratelimit` |
| `spec.loras[]` | `LoRABinding`（逐项） | `<InferenceService>-lora-<name/exposedModelName/artifactName>` |

移除配置或设 `enabled: false` 时仅清理控制器托管的对象，不删除用户手工创建的同名 CR；对带有旧版 `kubeport.scclabs.dev/*` 标签的伴生对象，控制器在首次调谐时自动接管并清理旧标签。

## 5. 编排与调度机制

### 5.1 拓扑编译

| `topology.mode` | 编译产物 | 说明 |
| --- | --- | --- |
| `SingleNode` | `Deployment`（支持 Canary 第二副本组） | 适用于单机可容纳的模型 |
| `MultiNode` | `LeaderWorkerSet`（`leaderworkerset.x-k8s.io/v1`） | Leader 与 Worker 成组调度，支持 `rdmaHCA`、`rdmaMode` 与 `hostNetwork` |
| `Disaggregated` | `Deployment`（`<name>-prefill` + `<name>-decode`） | 独立配置 `prefillPool` 与 `decodePool`，支持 `nixl-rdma` / `mooncake-rdma` |
| `Auto` | 自动推导 | 根据并行度与资源配置选择 `SingleNode` 或 `MultiNode` |

引擎容器端口默认为 `8000`（`DefaultServingPort`），并自动注入 Readiness 与 Startup 探针。

#### MultiNode 的并行语义（仅 vLLM）

`MultiNode` 使用 vLLM 的 **Ray** 多机模式（vLLM 的多机 TP×PP 只支持 Ray；mp 多机路径仅覆盖跨节点 DP），把一组 LeaderWorkerSet Pod 组成**同一个**分布式推理任务，而不是多个互不相识的副本：

- Leader 容器以 `command: ["/bin/sh","-c"]` 启动，脚本依次执行：`ray start --head --port=6379` → 轮询 `ray status` 直到 Active 节点数达到 `LWS_GROUP_SIZE` → `exec vllm serve ... --distributed-executor-backend=ray`（用户 `engine.extraArgs` 追加在最后）
- Worker 容器只执行 `ray start --address=$(LWS_LEADER_ADDRESS):6379 --block`，不启动 vLLM 进程、不带 HTTP 探针

`LWS_GROUP_SIZE`、`LWS_LEADER_ADDRESS` 由 LeaderWorkerSet 的 Pod 变更 Webhook 注入到容器 env，再由 kubelet 在容器 `command`/`args` 中展开 `$(VAR)`。因此 `$(LWS_LEADER_ADDRESS)` 在模板里保持字面量，不随单个 Pod 变化。脚本内部的 shell 变量写作 `${LWS_GROUP_SIZE}`，命令替换使用反引号，避免与 kubelet 的 `$(VAR)` 展开冲突。

**伴生对象命名**：MultiNode 的 `LeaderWorkerSet` 名为 `<name>-lws`，用户侧的 serving `Service` 仍为 `<name>`（`http://<name>.<ns>:8000` 的契约不能改）。两者必须不同名：LeaderWorkerSet 会以自己的名字创建 headless Service 来发布 `<lws>-<idx>.<lws>.<ns>` 的 Pod DNS，`LWS_LEADER_ADDRESS` 通过它解析；若 LWS 与 serving Service 同名，headless Service 会因该名字已被其他控制器持有而被拒绝，组内 Pod 名无法解析，多机组网不可用。升级时控制器会删除旧版本遗留的、由本服务拥有的同名 LeaderWorkerSet（其他控制器拥有的同名对象不碰），避免旧组继续占用 GPU；`EPP`、`InferencePool` 等其他伴生对象名称不变。

并行度语义：

- `topology.tensorParallelSize` 是**单节点内**的 TP；
- `topology.pipelineParallelSize` 是**跨节点**的 PP，决定组大小（`groupSize = max(pipelineParallelSize, 2)`）；
- vLLM 的 world size 为 `tensorParallelSize × pipelineParallelSize`，它必须能被组大小 `groupSize` 整除。要让每节点 GPU 全部参与，应满足 `tensorParallelSize × pipelineParallelSize = groupSize × resourcesPerWorker.gpus`。由于 `groupSize = max(pipelineParallelSize, 2)`，正确用法是让 `pipelineParallelSize` 等于节点数（≥ 2），此时 `tensorParallelSize` 就是单节点 GPU 数；否则 vLLM 会直接拒绝启动，或部分 GPU 闲置。

例如 2 个节点、每节点 8 卡：`tensorParallelSize: 8`、`pipelineParallelSize: 2`、`resourcesPerWorker.gpus: 8`。写成 `tensorParallelSize: 2, pipelineParallelSize: 1` 而每节点 8 卡是配置错误，组内会有 12 张卡不参与推理。

仅 vLLM 实现该模式；SGLang 与 Triton 的 `MultiNode` 仍按单机参数渲染，等待各自的多机协议接入。

**镜像要求**：`MultiNode` 使用 Ray，引擎镜像必须自带 `ray` 命令。官方 `vllm/vllm-openai` 镜像自带 Ray（v0.9.2 内为 Ray 2.47.1），因此不再有版本下限；`config/samples/` 的多机样例使用 `vllm/vllm-openai:v0.9.2`。组内节点通过 headless Service 的 Pod DNS（`LWS_LEADER_ADDRESS`）在 `6379` 端口互联。

### 5.2 ModelHub 与直接 PVC 挂载

- 配置 `modelRef.name` 时，控制器读取 `ModelArtifact` 与对应就绪的 `ModelCache`（`status.mountSpec`），将只读 CAS 卷与 `subPath` 挂载到引擎容器（默认 `/models`）。若缓存尚未就绪，`status.phase` 置为 `WarmingCache`。
- 配置 `modelRef.pvcName` 时，直接挂载指定 PVC，无需安装 ModelHub CRD。
- 若 `modelRef.name` 解析不到 `ModelArtifact` 且未配置 `pvcName`（ModelHub API 未安装，或引用的对象不存在），控制器不渲染工作负载、不计段：`CacheReady=False / ModelSourceUnavailable`、`phase=Degraded`，`message` 区分这两种原因。

### 5.3 InstanceType 机型引用

`spec.instanceTypeRef` 读取 `workspace.scclabs.dev/v1alpha1` 的集群级 `InstanceType`，**仅在内存中展开**（不回写用户 `spec`），并记录在 `status.instanceType`。解析按 workspace 0.14.2 的 schema（`spec.cpu` 为 int-or-string、`spec.gpuModel`、`spec.rdma` 对象、`spec.tolerations` 列表）进行：
- 填充 `topology.resourcesPerWorker`（以及未显式声明资源的 `prefillPool` / `decodePool`）：`cpu` 接受整数或 Quantity 字符串并**原样继承**（`"64"` → `"64"`，`"2250m"` 保持原样），`memory`、`gpu`、`gpuModel` 随之继承；
- `spec.rdma` 为对象时视为启用；`rdma.resources["rdma/hca"]` 声明了数量则按其值填 `rdmaHCA`，未声明时按 1 补齐（已显式设置 `rdmaHCA` 的 worker 不被覆盖）；
- `rdma.mode` 填 `rdmaMode`，`rdma.annotations` 填 `rdmaAnnotations`（未设置时以 flavor 为准，显式值优先）。渲染按 mode 决定 Pod 网络：`HostNetwork`（缺省值）设 `hostNetwork: true` 与 `dnsPolicy: ClusterFirstWithHostNet`；`Multus` 不设 `hostNetwork`、保持默认 DNS，并把 `rdmaAnnotations` 合并进 Pod 模板注解（与用户显式 Pod 注解冲突时用户优先）；`IB` 不设 `hostNetwork`，只注入 `rdma/hca` 资源；
- 将 `nodeSelector` 与 `tolerations` 列表全部合并到 `spec.scheduling`：显式声明的条目优先，其余追加，重复项（同 key/operator/value/effect）去重；`tolerationSeconds` 一并继承，未声明时保持永久容忍；
- `nvidia.com/gpu.product` **只从产品名形态的 `gpuModel` 推导**（NFD 保留厂商大小写，如 `NVIDIA-GeForce-RTX-4090`、`Tesla-T4`）。workspace 的 slug（如 `rtx-4090`）不是节点标签值，不参与推导；节点选择以 flavor 或用户显式声明的 `nodeSelector` 为准；
- 向后兼容旧字段：`gpuModel` 缺失时读 `gpuType`，`tolerations` 缺失时读单数 `toleration`，`rdma` 仍接受布尔值；
- 机型缺失或 Workspace API 未安装时，进入 `phase: Degraded`（`InstanceTypeReady=False / InstanceTypeUnavailable`），不渲染工作负载。

### 5.4 llm-d InferencePool 与 EPP

每个非停止的 `InferenceService` 渲染：
- 流量标签 `infer.scclabs.dev/serving: "true"`（由 `serving`、`prefill`、`decode` Pod 携带，`canary` 与 `epp` 不携带）；
- ClusterIP `Service` 与 `InferencePool`（`inference.networking.k8s.io/v1`，名称 `ipool-<name>`）；
- Endpoint Picker（`EPP`）`Deployment`、`Service`（gRPC `:9002` / 健康检查 `:9003`）、只读 `Role` 与 `RoleBinding`，默认镜像 `registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0`（可通过 `routingAndCache.eppImage` 覆盖）。

### 5.5 EPP 指标映射与引擎版本兼容性

EPP v1.5.0 的 vLLM 默认指标映射包含 `vllm:num_requests_waiting`、`vllm:num_requests_running`、`vllm:kv_cache_usage_perc`、`vllm:lora_requests_info` 与 `vllm:cache_config_info`。其中 `vllm:kv_cache_usage_perc` 自 **vLLM v0.9.2** 起才提供；更早的引擎（如 v0.8.5、v0.9.0）只暴露 `vllm:gpu_cache_usage_perc`，EPP 会在每个抓取周期记录：

```text
"msg":"extract failed","endpoint":"<pod-ip>","extractor":"core-metrics-extractor","error":"metric family \"vllm:kv_cache_usage_perc\" not found"
```

影响：

- **路由不受影响**：`vllm:num_requests_*` 等指标仍能正常提取，InferencePool 与副本选择照常工作；
- **KV cache 利用率取不到**：依赖该指标的调度信号（如缓存感知打分）缺失，只能按其余信号决策；
- **日志噪声**：每个抓取周期都会产生 `extract failed`，容易掩盖真正的问题。

因此样例（`config/samples/`）统一使用 `vllm/vllm-openai:v0.9.2`。Docker Hub 的 `vllm/vllm-openai` 仓库不使用 `-cudaXX.Y` 后缀（CUDA 运行时随镜像内置），升级时按上游实际存在的 tag 填写即可。若必须使用旧引擎，需要自行把 EPP 映射改为 `vllm:gpu_cache_usage_perc`（例如通过 `routingAndCache.eppImage` 指定带自定义配置的 EPP 镜像）；本版本算子不会根据 `engine.image` 自动切换映射。

| 引擎版本 | 暴露的缓存指标 | EPP v1.5.0 默认映射 |
| --- | --- | --- |
| < v0.9.2 | `vllm:gpu_cache_usage_perc` | `kv_cache_usage_perc` 缺失，持续 `extract failed` |
| >= v0.9.2 | `vllm:gpu_cache_usage_perc` 与 `vllm:kv_cache_usage_perc` | 正常提取 |

### 5.6 计费段落

`pkg/inferpack/segments.go` 根据计费 Pod 数与 `spec.pricePerReplicaHour` 维护 `status.segments[]`（最多保留 64 段）：Pod 数或单价变更时自动闭合上一时段并开启新时段；计费 Pod 数为 0 时闭合活跃段。活跃段（无 `endTime`）不参与裁剪。

`status.segments[]` 只是近期视图，不是权威账本：对账以 metering 的 `ResourceUsage` 为准（UTC 窗口冻结、不截断）。超过 64 段被裁剪的部分不会丢失，而是以 `status.billingTotals` 累计保留：`droppedSegments` 为被裁剪段数，`replicaSeconds` 为这些段的 `(endTime-startTime)×replicaCount` 之和（整秒截断）。控制器对每次裁剪的增量做累加而非覆盖，重复调谐同一已裁剪窗口不会重复计入。`billingTotals` 只记时长，不记金额：`pricePerReplicaHour` 是可变的十进制字符串，跨单价求和属于定点十进制运算，由计费侧完成。

计费 Pod 数是本命名空间内 `infer.scclabs.dev/service=<name>` 且 `infer.scclabs.dev/role` 为 `serving`/`prefill`/`decode`/`canary`、处于 `Running` 或 `Pending` 的 Pod 数量；不包含 `role=epp`，也不按 revision 过滤（滚动期间旧 Pod 仍计费）。计费基数不使用 `desiredReplicas` 兜底：期望的 Pod 尚未创建时不计费。`desiredState: Stopped` 时闭合全部活跃段。`status.desiredReplicas` 仍用于阶段判定与展示。

## 6. 观测与运维

常用检查命令：

```bash
kubectl get isvc,lora,rchan,mroute,trlp -A
kubectl get isvc <name> -o jsonpath='{.status}' | jq .
kubectl get inferencepools.inference.networking.k8s.io -A
kubectl get httproutes.gateway.networking.k8s.io -A
```

常见状态排查：

| 现象 | 排查方向 |
| --- | --- |
| `phase=Degraded` 且 `InstanceTypeReady=False` | 检查 `spec.instanceTypeRef` 是否存在，或集群是否安装了 `workspace.scclabs.dev/v1alpha1` |
| `phase=WarmingCache` | 检查对应 `ModelHub` `ModelCache` 是否已 `Ready` |
| `CompanionsReady=False` | 检查 `spec.routing`/`rateLimit`/`loras` 目标网关或制品配置 |
| `LoRABinding` 创建被 Webhook 拒绝 | 检查 `loraSpec.rank` 是否超出基座 `maxLoRARank`，或 `baseModelRef.ociDigest` 与基座 `activeModelDigest` 不一致 |

## 7. 开发

### 7.1 目录结构

```text
cmd/main.go                    Manager 入口（5 个控制器、可选 Webhook 与健康检查）
api/v1alpha1/*_types.go        5 个 CRD Schema 与 common_types.go
internal/controller/           控制器调谐器、伴生资源同步、InstanceType 解析、LoRABinding Webhook 与 envtest
pkg/inferpack/                 无 I/O 编译器（拓扑、llm-d/EPP、探针、Gateway、KEDA、计费段、InstanceType）
config/                        Kustomize CRD、RBAC、Webhook 与 samples/ 清单
charts/infersvc/               Helm Chart（CRD 通过 hack/sync-helm-crd.sh 自动同步）
test/samples/                  envtest 样例校验测试
```

### 7.2 规则

- 严禁手工编辑生成物：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/infersvc/templates/crd.yaml`。
- 修改 `*_types.go` 或 RBAC/Webhook 注解后，运行 `make manifests generate`（会自动同步 Chart CRD）。
- 遵循 Kubernetes 日志规范：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

### 7.3 校验与发布

```bash
make manifests generate fmt vet
make lint
make test                      # 单元测试与 envtest（离线可直接 go test ./...）
make helm-lint helm-template
```

推送 `v<major>.<minor>.<patch>` tag 触发 `.github/workflows/release.yml` 构建并推送多架构镜像 `ghcr.io/scclabs/infersvc:<version>` 及 OCI Helm Chart `oci://ghcr.io/scclabs/charts/infersvc:<version>`。

## 许可

Apache License 2.0
