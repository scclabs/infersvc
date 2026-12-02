# ADR 0001：分层冻结 v1alpha1

- 状态：Accepted
- 日期：2026-12-02
- 关联：#13（负责人决定见 issue 评论，采用推荐的选项 2）

## 背景

- M0 最后一项"跨项目契约评审，冻结 `v1alpha1`"未完成（`docs/roadmap.md`）。
- 近期仍在改 API：#6 增加 `spec.instanceTypeRef` 与显式 `spec.scheduling`；#7 改为从 `ModelCache.status.mountSpec` 绑定 PVC。下游（ModelHub、TrainJob、metering）无法依赖一个仍在变化的契约。
- 各 CRD 实现程度不一。`InferenceService` 与 `LoRABinding` 已有控制器并被消费；`ModelRoute`、`TokenRateLimitPolicy`、`RolloutChannel` 有控制器，但部分字段声明后没有任何读取方（见第 2.3 节与第 2.4 节）。

## 决定

1. 采用分层冻结。
   - **冻结**：`InferenceService` 中已被控制器读取的字段（第 2.1 节）；`LoRABinding` 中已被读取的字段（第 2.2 节）。
   - **experimental**：`ModelRoute`、`TokenRateLimitPolicy`、`RolloutChannel` 三个 CRD 的全部字段，以及 `InferenceService` 中仅作为其伴生投影的 `spec.routing`、`spec.rateLimit` 字段块（第 2.3 节）。
   - **未冻结**：已声明但没有读取方的字段（第 2.4 节）。这些字段不承诺稳定，实现后再决定是否纳入冻结。
2. 兼容规则（适用于冻结字段，同样写入 `docs/operator-and-crd.md`）：
   - 允许：新增可选字段；给枚举新增值（消费方需容忍未知值）。
   - 禁止：删除字段、改字段名、把可选字段改为必填、修改默认值、收紧校验、改变已有值的语义。
   - 缺陷修复若改变了可观察行为，必须在 PR 中说明并经负责人确认。
3. experimental 字段可在 `v1alpha1` 内变更，但每次变更要在 PR 描述中注明。
4. 实验字段转为冻结，须在对应里程碑验收后，以新 ADR（如 0002）追加冻结清单。本 ADR 不改写。
5. 冻结清单以本 ADR 为准。改动 `api/v1alpha1/*_types.go` 时，若涉及冻结字段，须同步核对本清单。

## 备选方案

- **A：立即冻结全部字段。** 未选。M2 至 M4 的字段仍有变化：`RolloutChannel` 的 `transport.drainTimeoutSeconds`、`transport.abortInFlightOnTimeout` 没有任何读取方（`rolloutchannel_controller.go` 中无命中）；`TokenRateLimitPolicy` 的 `enableAbortedStreamFallbackMetering` 没有消费者。全部冻结等于为未验证的设计背书，之后只能升 `v1alpha2`。
- **C：不冻结，只约定兼容规则。** 未选。下游没有明确的稳定承诺，也无法判断何时算违约。兼容规则本身已采纳（见决定第 2 条），作为分层冻结的一部分。

## 后果

- 下游可以依赖 `InferenceService` 与 `LoRABinding` 中已被读取的字段，并知道哪些字段仍可变。
- 维护成本：冻结清单需随 types 改动同步。当前为人工核对，后续可考虑加脚本校验。
- 三个 experimental CRD 仍可能破坏性变更，依赖方需自行承担风险。
- 本 ADR 不修正已发现的文档漂移，见第 4 节，另开 issue 处理。

---

## 2. 冻结范围

判定标准：字段在 `pkg/inferpack` 或 `internal/controller`（非测试代码）中被读取。路径按 `api/v1alpha1` 类型逐字段核对，括号内为默认值或必填性（取自 kubebuilder 标记）。

### 2.1 `InferenceService`（已冻结）

**spec**

- `spec.desiredState`（默认 `Running`；枚举 `Running|Stopped`）。读取：`pkg/inferpack/topology.go`、`autoscaling.go`。
- `spec.poolMode`（默认 `DedicatedTenant`；枚举含 `RLRollout`，其中 `RLRollout` 依赖 experimental 的 `RolloutChannel`）。读取：`lorabinding_controller.go`。
- `spec.pricePerReplicaHour`（字符串）。读取：`segments.go` 与 `updateServiceStatus`。
- `spec.queueName`。读取：`topology.go`（Kueue 标签）。
- `spec.instanceType`。读取：`topology.go`（标签）。
- `spec.instanceTypeRef`。读取：`pkg/inferpack/instancetype.go`。
- `spec.modelRef.namespace`、`spec.modelRef.name`、`spec.modelRef.pvcName`、`spec.modelRef.subPath`、`spec.modelRef.mountPath`。读取：`inferenceservice_controller.go:resolveModelMount`。
- `spec.engine.type`（默认 `vllm`；枚举 `vllm|sglang|triton`）、`spec.engine.image`（必填，minLength 1）、`spec.engine.maxModelLen`、`spec.engine.gpuMemoryUtilization`、`spec.engine.extraArgs`、`spec.engine.env`、`spec.engine.imagePullSecrets`。读取：`topology.go`。
- `spec.topology.mode`（默认 `Auto`；枚举 `Auto|SingleNode|MultiNode|Disaggregated`）、`spec.topology.replicas`（默认 1）、`spec.topology.tensorParallelSize`（默认 1）、`spec.topology.pipelineParallelSize`（默认 1）、`spec.topology.expertParallel`、`spec.topology.kvTransferBackend`、`spec.topology.resourcesPerWorker.{gpus,gpuModel,rdmaHCA,cpu,memory,shmRatio}`（`gpus` 默认 1，`cpu` 默认 `"8"`，`memory` 默认 `"32Gi"`）。读取：`topology.go`、`instancetype.go`。
- `spec.topology.prefillPool.{replicas,tensorParallelSize,pipelineParallelSize,resourcesPerWorker}` 与 `spec.topology.decodePool.{...}`（结构同上）。读取：`topology.go`。
- `spec.routingAndCache.kvCacheRoutingMode`（默认 `Heuristic`；枚举 `Heuristic|PreciseEvents`）、`spec.routingAndCache.enforceTenantCacheSalt`、`spec.routingAndCache.cpuOffloadGiB`、`spec.routingAndCache.eppImage`。读取：`topology.go:170-174`、`topology.go:427`。
- `spec.multiLoRA.enabled`、`spec.multiLoRA.maxActiveLoRAsPerReplica`、`spec.multiLoRA.maxCPULoRAsPerReplica`、`spec.multiLoRA.maxLoRARank`。读取：`lorabinding_controller.go`、`topology.go`。
- `spec.autoscaling.minReplicas`、`spec.autoscaling.maxReplicas`（必填，minimum 1）、`spec.autoscaling.scaleUpQueueDepthThreshold`、`spec.autoscaling.scaleUpKVCacheThresholdPercent`、`spec.autoscaling.stabilizationWindowSeconds`、`spec.autoscaling.cronSchedules[].{name,startHourUTC,endHourUTC,minReplicas,maxReplicas,daysOfWeek}`。读取：`pkg/inferpack/autoscaling.go`（`daysOfWeek` 见第 48 行）。
- `spec.rollout.strategy`（默认 `RollingUpdate`；枚举 `RollingUpdate|Canary|ManualBatch`）、`spec.rollout.canaryWeight`、`spec.rollout.maxSurge`、`spec.rollout.maxUnavailable`、`spec.rollout.action`。读取：`topology.go`、`inferenceservice_controller.go`。注意：`action` 仅 `rollback` 有代码路径，注释中的 `promote` 没有读取方，**不在冻结语义范围内**。
- `spec.extraPorts[].{name,port,protocol}`。读取：`llmd.go`、`topology.go`。
- `spec.volumes[].{name,claimName,mountPath,subPath,readOnly}`。读取：`topology.go`。
- `spec.loras[].{name,artifactName,artifactNamespace,exposedModelName}`（`artifactName`、`exposedModelName` 必填）。读取：`companions.go`。
- `spec.scheduling.nodeSelector`、`spec.scheduling.tolerations`。读取：`topology.go`、`instancetype.go`。

**status**（冻结字段名与类型；取值语义受第 3 节契约点约束）

- `status.phase`、`status.message`、`status.observedGeneration`、`status.activeModelDigest`、`status.instanceType`、`status.boundModelCache`、`status.inferencePoolName`、`status.eppServiceEndpoint`、`status.readyReplicas`、`status.desiredReplicas`、`status.activeLoRABindings`、`status.currentRevision`、`status.canaryRevision`、`status.segments[].{replicaCount,pricePerReplicaHour,startTime,endTime}`、`status.conditions[]`。
- `status.phase` 实际写入的值：`Ready`、`Starting`、`Stopped`、`WarmingCache`、`Degraded`。`Pending`、`Updating` 已声明但未写入。
- Condition 的 `type` 字符串未在本 ADR 中冻结。

### 2.2 `LoRABinding`（已冻结）

**spec**

- `spec.exposedModelName`（必填，minLength 1）。读取：`lorabinding_controller.go`。
- `spec.adapterArtifactRef.{namespace,name}`。读取：`validateArtifactRankAndBase`。
- `spec.targetBaseServiceRef.{namespace,name}`。读取：`lorabinding_controller.go`。

**status**

- `status.phase`（写入值：`Active`、`Failed`；`Pending`、`WarmingCache`、`Loading`、`Unloading` 已声明未写入）、`status.message`、`status.observedGeneration`、`status.conditions[]`。

### 2.3 experimental（不承诺稳定）

- **`ModelRoute`**：`spec.modelName`、`spec.visibility`、`spec.gatewayRef`、`spec.pricing.*`、`spec.backends[].{serviceRef,weight}`、`spec.fallbackServiceRef`；`status.*`。
- **`TokenRateLimitPolicy`**：`spec.targetGatewayRef`、`spec.defaultTier`、`spec.enforceStreamIncludeUsage`、`spec.enableAbortedStreamFallbackMetering`（**无读取方**）、`spec.tiers[].{name,eppPriorityLevel,fairnessWeight,limitsPerUser.*}`；`status.*`。
- **`RolloutChannel`**：`spec.trainTaskRef`、`spec.rolloutServiceRef`、`spec.transport.protocol`、`spec.transport.flushEPPAndEngineKVCache`、`spec.targetPolicyVersion`；`status.phase`、`status.activePolicyVersion`、`status.totalSyncCount`。
  - `spec.transport.drainTimeoutSeconds`、`spec.transport.abortInFlightOnTimeout`：**无读取方**。
  - `status.lastSyncDurationMilliseconds`：**未写入**。
- **`InferenceService` 伴生投影块**：`spec.routing.*`、`spec.rateLimit.*`。它们的语义由 `ModelRoute`、`TokenRateLimitPolicy` 决定，随其状态一并列为 experimental。`spec.routing.pricing.*` 同时属于计量契约，见第 3 节。

### 2.4 未冻结（已声明，无读取方）

- `spec.displayName`
- `spec.billingMode`（默认 `OnDemand`）
- `spec.routingAndCache.targetTTFTMilliseconds`、`spec.routingAndCache.targetTPOTMilliseconds`
- `status.loadedReplicas`、`status.registeredInEPP`（`LoRABinding`）：`registeredInEPP` 在 Active 时硬编码为 `true`；`loadedReplicas` 复制的是基座 `readyReplicas`，并非真实加载数。语义未就绪，不冻结。

---

## 3. 跨项目契约点

以下每一项都注明代码出处。无法从代码或仓库确认的，标注"待与对方项目确认"。

### 3.1 ModelHub：`ModelArtifact` / `ModelCache` / `status.mountSpec`

- **API 组**：`modelhub.scclabs.dev/v1alpha1`（`internal/controller/helpers.go:33-34`）。RBAC 仅 get/list/watch（`inferenceservice_controller.go:62`）。
- **`ModelArtifact`**：`InferenceService` 读取 `spec.ociDigest`，写入 `status.activeModelDigest`（`inferenceservice_controller.go:resolveModelMount`，约第 344 行）。`LoRABinding` 读取 `spec.loraSpec.rank` 做 maxLoRARank 校验（`validateArtifactRankAndBase`）。
- **`ModelCache`**：列表查询 `ModelCacheList`，按 `spec.artifactRef.name` 匹配（`resolveModelMount`）。读取 `status.phase == "Ready"` 与 `status.mountSpec.{claimName,subPath}`。`claimName` 缺失时回退到 `spec.sharedFilesystem.pvcName`（`resolveModelMount`；测试见 `internal/controller/modelmount_test.go`）。
- **待与 ModelHub 确认**：
  - `status.mountSpec` 的字段形状（`claimName`、`subPath`）及回退到 `spec.sharedFilesystem.pvcName` 是否为 ModelHub 的正式契约。仓库内没有 ModelHub 的 CRD 定义，形状仅由测试夹具确定。
  - `ModelCache` 的 `phase` 取值 `Ready` 是否为 ModelHub 定义。
- **代码未实现（以代码为准，见第 4 节漂移项）**：`ModelArtifact.spec.artifactType`、`spec.baseModelRef.ociDigest` 未被读取；`ModelCache` 无自动创建逻辑。

### 3.2 TrainJob：`RolloutChannel` 引用与 `segments` 语义

- **命名不一致**：issue 与文档称 `TrainJob`，但 `README.md` 写的是 `trainjob.scclabs.dev/v1alpha1` 的 `TrainTask`，`RolloutChannel` 字段为 `spec.trainTaskRef`（`api/v1alpha1/rolloutchannel_types.go:54`）。代码不 import 该 API，`rolloutchannel_controller.go:83` 只把引用放进日志/事件上下文。
- **待与 TrainJob 确认**：资源组与 Kind（TrainJob 还是 TrainTask）；`trainTaskRef` 的字段语义。
- **`segments` 结构**：`BillingSegment{replicaCount, pricePerReplicaHour(字符串), startTime, endTime}`（`api/v1alpha1/common_types.go:101`）。
- **`segments` 维护逻辑**：`pkg/inferpack/segments.go:SyncBillingSegments`。
  - 注释称 "append-only ledger"，但 `maxBillingSegments = 64`（`segments.go:28`、`trimSegments`）会截断旧段。**待与 TrainJob 确认**：截断是否可接受，还是需要完整账本。
- **计费起点**：`updateServiceStatus`（`inferenceservice_controller.go:253` 起）在 `readyReplicas == 0 && desiredReplicas > 0` 时，以 `desiredReplicas` 计费，即计费起点可能早于 Ready。`docs/architecture.md` D11 写的是"Ready 时刻起算"，两者不一致。**待确认**：以哪一个为准。
- **价格字段名**：代码为 `pricePerReplicaHour`；`docs/architecture.md` D11 写的是 `pricePerHour`。以代码为准，文档需修正。

### 3.3 metering：字段对齐

- `AGENTS.md` 写明计费字段对齐 `metering.scclabs.dev`。仓库内没有 metering 的导入、CRD 或客户端。
- 目前唯一与计量相关的字段：
  - `ModelRoute.spec.pricing.{inputPricePerMillion,cachedInputPricePerMillion,outputPricePerMillion}`：字符串，仅透传（`pkg/inferpack/companions.go:101`），无消费方。
  - `TokenRateLimitPolicy.spec.enableAbortedStreamFallbackMetering`：声明但无读取方。
  - `InferenceService.spec.pricePerReplicaHour` 与 `status.segments[]`：见 3.2。
- **待与 metering 确认**：金额单位（"CNY / 百万 token"）、十进制字符串格式、`cachedInputPricePerMillion` 的命中判定，以及字段名。

---

## 4. 文档与代码漂移（不在本 ADR 修正，另开 issue）

- `docs/operator-and-crd.md` 第 2 节写有 `ValidatingWebhook` 的三项校验。仓库中没有任何 webhook 代码。`LoRABinding` 仅校验 rank（`validateArtifactRankAndBase`），且仅在能读到 `ModelArtifact` 时生效。`artifactType` 与 `baseModelRef.ociDigest` 未校验。
- `docs/architecture.md` D4 写有"自动创建 `ModelCache`"。代码中没有任何创建逻辑。
- `docs/architecture.md` D12 的 tier 名称（`Critical`/`Standard`/`BatchBackground`）与代码及 `operator-and-crd.md` 的 tier 名称（`enterprise`/`pro`/`free`）不一致；`x-infersvc-fairness-class` 头在代码中无命中。
- `docs/architecture.md` D11 的计费起点与字段名，见 3.2。

---

## 附：验证范围

- 本 PR 只改文档，未改代码与生成文件。
- 字段清单的依据是 grep 与阅读代码，并未运行测试。
- "无读取方"的结论来自对非测试代码的 grep。它能证明没有显式读取，但不能排除间接消费（如通过整体拷贝 struct）。这类字段在本 ADR 中均标为未冻结或 experimental，不影响冻结承诺的正确性。
