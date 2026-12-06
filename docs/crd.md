# CRD 参考

API 组为 `infer.scclabs.dev/v1alpha1`。完整样例清单位于 [`config/samples/`](../config/samples/)（`test/samples` 会在 envtest 中逐个校验）。

## InferenceService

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

`status` 关键字段：
- `phase`：`Pending` / `WarmingCache` / `Starting` / `Ready` / `Updating` / `Degraded` / `Stopped`
- `activeModelDigest`、`instanceType`、`boundModelCache`
- `inferencePoolName`、`eppServiceEndpoint`
- `readyReplicas`、`desiredReplicas`、`activeLoRABindings`
- `currentRevision`、`canaryRevision`
- `segments[]`、`billingTotals`（被 64 段上限裁剪掉的历史合计）、`conditions[]`

## LoRABinding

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

`LoRABinding` 控制器负责校验目标基座、Rank、Base Digest 与 `exposedModelName` 唯一性，仅将校验通过且非删除中的绑定写入基座 `adapters.json` ConfigMap（删除或失效时自动重算并清理），并维护 `status.phase`（`Pending` / `WarmingCache` / `Loading` / `Active` / `Unloading` / `Failed`）、`loadedReplicas`、`registeredInEPP`。

控制器与（当启用 `--enable-webhooks` 时的）`LoRABindingValidator` 均会执行以下校验：
1. 跨命名空间引用（`targetBaseServiceRef` 或 `adapterArtifactRef`）需由目标对象注解或 `ReferenceGrant` 显式授权；
2. `adapterArtifactRef.spec.loraSpec.rank <= targetBaseServiceRef.spec.multiLoRA.maxLoRARank`；
3. 若两侧均非空，`adapterArtifactRef.spec.baseModelRef.ociDigest` 与目标基座 `status.activeModelDigest` 一致；
4. 同一基座上 `exposedModelName` 不得与已有 `Active` 绑定冲突（由控制器调谐校验）。

## RolloutChannel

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

## ModelRoute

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

## TokenRateLimitPolicy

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

## 跨命名空间策略

默认情况下，跨命名空间引用（`InferenceService.spec.modelRef`、`LoRABinding.spec.{targetBaseServiceRef,adapterArtifactRef}`、`RolloutChannel.spec.{rolloutServiceRef,trainTaskRef}`、`ModelRoute.spec.{backends,fallbackServiceRef}`、`TokenRateLimitPolicy.spec.targetGatewayRef`）采用**默认拒绝（fail-closed）**策略，需通过以下任一方式在**目标侧**显式授权：

1. 在目标 `InferenceService`、`ModelArtifact` 或 `Gateway` 上配置注解：
   - `infer.scclabs.dev/allow-cross-namespace: "true"`（允许所有命名空间引用）；或
   - `infer.scclabs.dev/allowed-namespaces: "forge-acme,infer-shared"`（逗号分隔的允许源命名空间列表，支持 `"*"`）。
2. 在目标命名空间创建 Gateway API `ReferenceGrant`（`gateway.networking.k8s.io/v1beta1` 或 `v1`），显式放行来源命名空间与 Kind（跨命名空间 `trainTaskRef` 目标 `to` 为 `group: trainjob.scclabs.dev, kind: TrainTask`）。
3. 对于共享 Gateway（`TokenRateLimitPolicy.spec.targetGatewayRef`），若目标 `Gateway` 的 `spec.listeners[].allowedRoutes.namespaces` 为 `All` 或标签 `Selector` 匹配策略所属命名空间，同样视为已授权。

## 伴生资源代管

在 `InferenceService.spec` 中声明 `routing`、`rateLimit`、`loras` 时，控制器直接创建并以控制器 `OwnerReference` 持有对应伴生 CR（带标签 `infer.scclabs.dev/companion=<Kind>` 与 `app.kubernetes.io/managed-by=infersvc`）：

| 声明字段 | 生成对象 | 命名规则 |
| --- | --- | --- |
| `spec.routing`（`enabled` 缺省 `true`） | `ModelRoute` | `<InferenceService>` |
| `spec.rateLimit`（`enabled` 缺省 `true`） | `TokenRateLimitPolicy` | `<InferenceService>-ratelimit` |
| `spec.loras[]` | `LoRABinding`（逐项） | `<InferenceService>-lora-<name/exposedModelName/artifactName>` |

移除配置或设 `enabled: false` 时仅清理控制器托管的对象，不删除用户手工创建的同名 CR；对带有旧版 `kubeport.scclabs.dev/*` 标签的伴生对象，控制器在首次调谐时自动接管并清理旧标签。
