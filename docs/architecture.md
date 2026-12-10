# 架构与编排机制

## 控制器总览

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

`pkg/inferpack` 为纯函数编译器，无 I/O，负责把 CRD 规格编译为上述 Kubernetes 对象；`internal/controller` 负责资源读取、跨命名空间策略校验、OwnerReference 管理与状态回写。

为支撑万级以上规模集群，管理器采用多层性能优化：
- **缓存裁剪与索引**：通过 `DefaultTransform` 剥离 `managedFields` 与 `last-applied-configuration`，对 `Pod`/`Deployment`/`Service`/`ConfigMap` 启用 `app.kubernetes.io/managed-by=infersvc` 过滤，使用 `FieldIndexer`（O(1) 索引）与定向 Predicate 消除全量扫描；
- **O(1) 内存 Pod 计费计数表**：通过 `PodCounter` 监听 Pod Informer 增量维护每个服务的计费 Pod 数，消除热路径直连 APIServer `List`；
- **共享多池 EPP 模式**：支持 `eppMode: Shared` 复用集群级 HA 共享 EPP，万级服务下消除数万个每服务独立 EPP Pod 与 RBAC 对象；
- **一致性哈希水平分片**：支持 `--shard-id` / `--total-shards` 多活水平扩展；
- **指标防泄漏**：对象删除时自动清理对应 Prometheus 时间序列。

## 安全隔离与工作负载加固

- **跨命名空间默认拒绝**：所有跨命名空间 `ModelRef`、`ModelRoute` 后端、`LoRABinding`、`RolloutChannel` 与 `TokenRateLimitPolicy` 引用必须由目标对象注解（`infer.scclabs.dev/allow-cross-namespace` / `allowed-namespaces`）或 Gateway API `ReferenceGrant` 显式授权。
- **Pod 安全加固**：推理引擎 Pod 默认禁用 `automountServiceAccountToken`、启用 `RuntimeDefault` seccomp 与 `allowPrivilegeEscalation: false`（`capabilities.drop: ["ALL"]`），并禁止用户环境变量覆盖操作员强制注入的 `VLLM_CACHE_SALT`；EPP Pod 额外启用 `runAsNonRoot: true` 与 `readOnlyRootFilesystem: true`。
- **启动参数、挂载与 SSRF 校验**：`MultiNode` Ray 启动脚本对所有 `vllm serve` 参数执行 POSIX 单引号安全转义并拒绝 `$(...)`/控制字符；控制器与全量 Admission Webhooks 拒绝 `subPath` `..` 路径穿越、系统目录挂载、非法 `gpuMemoryUtilization`、非法 `storageUri` 及 SSRF 风险的 `prometheusAddress`（禁止环回与 `169.254.169.254` 元数据地址）；`model-fetcher` 凭据采用只读 `0400` 卷挂载（`/var/run/model-credentials`）并支持镜像前缀白名单。

## 拓扑编译

| `topology.mode` | 编译产物 | 说明 |
| --- | --- | --- |
| `SingleNode` | `Deployment`（支持 Canary 第二副本组） | 适用于单机可容纳的模型 |
| `MultiNode` | `LeaderWorkerSet`（`leaderworkerset.x-k8s.io/v1`） | Leader 与 Worker 成组调度，支持 `rdmaHCA`、`rdmaMode` 与 `hostNetwork` |
| `Disaggregated` | `Deployment`（`<name>-prefill` + `<name>-decode`） | 独立配置 `prefillPool` 与 `decodePool`，支持 `nixl-rdma` / `mooncake-rdma` |
| `Auto` | 自动推导 | 根据并行度与资源配置选择 `SingleNode` 或 `MultiNode` |

引擎容器端口默认为 `8000`（`DefaultServingPort`），并自动注入 Readiness 与 Startup 探针。

### MultiNode 的并行语义（仅 vLLM）

`MultiNode` 使用 vLLM 的 **Ray** 多机模式（vLLM 的多机 TP×PP 只支持 Ray；mp 多机路径仅覆盖跨节点 DP），把一组 LeaderWorkerSet Pod 组成**同一个**分布式推理任务，而不是多个互不相识的副本：

- Leader 容器以 `command: ["/bin/sh","-c"]` 启动，脚本依次执行：`ray start --head --port=6379` → 轮询 `ray status` 直到 Active 节点数达到 `LWS_GROUP_SIZE` → `exec vllm serve ... --distributed-executor-backend=ray`（用户 `engine.extraArgs` 追加在最后）
- Worker 容器只执行 `ray start --address=$(LWS_LEADER_ADDRESS):6379 --block`，不启动 vLLM 进程、不带 HTTP 探针

`LWS_GROUP_SIZE`、`LWS_LEADER_ADDRESS` 由 LeaderWorkerSet 的 Pod 变更 Webhook 注入到容器 env，再由 kubelet 在容器 `command`/`args` 中展开 `$(VAR)`。因此 `$(LWS_LEADER_ADDRESS)` 在模板里保持字面量，不随单个 Pod 变化。脚本内部的 shell 变量写作 `${LWS_GROUP_SIZE}`，命令替换使用反引号，避免与 kubelet 的 `$(VAR)` 展开冲突。

**伴生对象命名**：MultiNode 的 `LeaderWorkerSet` 名为 `<name>-lws`，用户侧的 serving `Service` 仍为 `<name>`（`http://<name>.<ns>:8000` 的契约不变）。两者必须不同名：LeaderWorkerSet 会以自己的名字创建 headless Service 来发布 `<lws>-<idx>.<lws>.<ns>` 的 Pod DNS，`LWS_LEADER_ADDRESS` 通过它解析；若 LWS 与 serving Service 同名，headless Service 会因该名字已被其他控制器持有而被拒绝，组内 Pod 名无法解析，多机组网不可用。升级时控制器会删除旧版本遗留的、由本服务拥有的同名 LeaderWorkerSet（其他控制器拥有的同名对象不碰），避免旧组继续占用 GPU；`EPP`、`InferencePool` 等其他伴生对象名称不变。

并行度语义：

- `topology.tensorParallelSize` 是**单节点内**的 TP；
- `topology.pipelineParallelSize` 是**跨节点**的 PP，决定组大小（`groupSize = max(pipelineParallelSize, 2)`）；
- vLLM 的 world size 为 `tensorParallelSize × pipelineParallelSize`，它必须能被组大小 `groupSize` 整除。要让每节点 GPU 全部参与，应满足 `tensorParallelSize × pipelineParallelSize = groupSize × resourcesPerWorker.gpus`。由于 `groupSize = max(pipelineParallelSize, 2)`，正确用法是让 `pipelineParallelSize` 等于节点数（≥ 2），此时 `tensorParallelSize` 就是单节点 GPU 数；否则 vLLM 会直接拒绝启动，或部分 GPU 闲置。

例如 2 个节点、每节点 8 卡：`tensorParallelSize: 8`、`pipelineParallelSize: 2`、`resourcesPerWorker.gpus: 8`。写成 `tensorParallelSize: 2, pipelineParallelSize: 1` 而每节点 8 卡属于配置错误，组内会有 12 张卡不参与推理。

仅 vLLM 实现该模式；SGLang 与 Triton 的 `MultiNode` 仍按单机参数渲染，等待各自的多机协议接入。

**镜像要求**：`MultiNode` 使用 Ray，引擎镜像必须自带 `ray` 命令。官方 `vllm/vllm-openai` 镜像自带 Ray（v0.9.2 内为 Ray 2.47.1）；[`config/samples/`](../config/samples/) 的多机样例使用 `vllm/vllm-openai:v0.9.2`。组内节点通过 headless Service 的 Pod DNS（`LWS_LEADER_ADDRESS`）在 `6379` 端口互联。

## ModelHub 与直接 PVC 挂载

- 配置 `modelRef.name` 时，控制器读取 `ModelArtifact` 与对应就绪的 `ModelCache`（`status.mountSpec`），将只读 CAS 卷与 `subPath` 挂载到引擎容器（默认 `/models`）。若缓存尚未就绪，`status.phase` 置为 `WarmingCache`。
- 配置 `modelRef.pvcName` 时，直接挂载指定 PVC，无需安装 ModelHub CRD。
- 若 `modelRef.name` 解析不到 `ModelArtifact` 且未配置 `pvcName`（ModelHub API 未安装，或引用的对象不存在），控制器不渲染工作负载、不计段：`CacheReady=False / ModelSourceUnavailable`、`phase=Degraded`，`message` 区分这两种原因。

## InstanceType 机型引用

`spec.instanceTypeRef` 读取 `workspace.scclabs.dev/v1alpha1` 的集群级 `InstanceType`，**仅在内存中展开**（不回写用户 `spec`），并记录在 `status.instanceType`。解析按 workspace 0.14.2 的 schema（`spec.cpu` 为 int-or-string、`spec.gpuModel`、`spec.rdma` 对象、`spec.tolerations` 列表）进行：

- 填充 `topology.resourcesPerWorker`（以及未显式声明资源的 `prefillPool` / `decodePool`）：`cpu` 接受整数或 Quantity 字符串并**原样继承**（`"64"` → `"64"`，`"2250m"` 保持原样），`memory`、`gpu`、`gpuModel` 随之继承；
- `spec.rdma` 为对象时视为启用；`rdma.resources["rdma/hca"]` 声明了数量则按其值填 `rdmaHCA`，未声明时按 1 补齐（已显式设置 `rdmaHCA` 的 worker 不被覆盖）；
- `rdma.mode` 填 `rdmaMode`，`rdma.annotations` 填 `rdmaAnnotations`（未设置时以 flavor 为准，显式值优先）。渲染按 mode 决定 Pod 网络：`HostNetwork`（缺省值）设 `hostNetwork: true` 与 `dnsPolicy: ClusterFirstWithHostNet`；`Multus` 不设 `hostNetwork`、保持默认 DNS，并把 `rdmaAnnotations` 合并进 Pod 模板注解（与用户显式 Pod 注解冲突时用户优先）；`IB` 不设 `hostNetwork`，只注入 `rdma/hca` 资源；
- 将 `nodeSelector` 与 `tolerations` 列表全部合并到 `spec.scheduling`：显式声明的条目优先，其余追加，重复项（同 key/operator/value/effect）去重；`tolerationSeconds` 一并继承，未声明时保持永久容忍；
- `nvidia.com/gpu.product` **只从产品名形态的 `gpuModel` 推导**（NFD 保留厂商大小写，如 `NVIDIA-GeForce-RTX-4090`、`Tesla-T4`）。workspace 的 slug（如 `rtx-4090`）不是节点标签值，不参与推导；节点选择以 flavor 或用户显式声明的 `nodeSelector` 为准；
- 向后兼容旧字段：`gpuModel` 缺失时读 `gpuType`，`tolerations` 缺失时读单数 `toleration`，`rdma` 仍接受布尔值；
- 机型缺失或 Workspace API 未安装时，进入 `phase: Degraded`（`InstanceTypeReady=False / InstanceTypeUnavailable`），不渲染工作负载。

## llm-d InferencePool 与 EPP

每个非停止的 `InferenceService` 渲染：
- 流量标签 `infer.scclabs.dev/serving: "true"`（由 `serving`、`prefill`、`decode` Pod 携带，`canary` 与 `epp` 不携带）；
- ClusterIP `Service` 与 `InferencePool`（`inference.networking.k8s.io/v1`，名称 `ipool-<name>`）；
- Endpoint Picker（`EPP`）`Deployment`、`Service`（gRPC `:9002` / 健康检查 `:9003`）、只读 `Role` 与 `RoleBinding`，默认镜像 `registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0`（可通过 `routingAndCache.eppImage` 覆盖）。

## EPP 指标映射与引擎版本兼容性

EPP v1.5.0 的 vLLM 默认指标映射包含 `vllm:num_requests_waiting`、`vllm:num_requests_running`、`vllm:kv_cache_usage_perc`、`vllm:lora_requests_info` 与 `vllm:cache_config_info`。其中 `vllm:kv_cache_usage_perc` 自 **vLLM v0.9.2** 起才提供；更早的引擎（如 v0.8.5、v0.9.0）只暴露 `vllm:gpu_cache_usage_perc`，EPP 会在每个抓取周期记录：

```text
"msg":"extract failed","endpoint":"<pod-ip>","extractor":"core-metrics-extractor","error":"metric family \"vllm:kv_cache_usage_perc\" not found"
```

影响：
- **路由不受影响**：`vllm:num_requests_*` 等指标仍能正常提取，InferencePool 与副本选择照常工作；
- **KV cache 利用率取不到**：依赖该指标的调度信号（如缓存感知打分）缺失，只能按其余信号决策；
- **日志噪声**：每个抓取周期都会产生 `extract failed`，容易掩盖真正的问题。

因此样例（[`config/samples/`](../config/samples/)）统一使用 `vllm/vllm-openai:v0.9.2`。Docker Hub 的 `vllm/vllm-openai` 仓库不使用 `-cudaXX.Y` 后缀（CUDA 运行时随镜像内置），升级时按上游实际存在的 tag 填写即可。若必须使用旧引擎，需要自行把 EPP 映射改为 `vllm:gpu_cache_usage_perc`（例如通过 `routingAndCache.eppImage` 指定带自定义配置的 EPP 镜像）；算子不会根据 `engine.image` 自动切换映射。

| 引擎版本 | 暴露的缓存指标 | EPP v1.5.0 默认映射 |
| --- | --- | --- |
| < v0.9.2 | `vllm:gpu_cache_usage_perc` | `kv_cache_usage_perc` 缺失，持续 `extract failed` |
| >= v0.9.2 | `vllm:gpu_cache_usage_perc` 与 `vllm:kv_cache_usage_perc` | 正常提取 |

## 计费段落

`pkg/inferpack/segments.go` 根据计费 Pod 数与 `spec.pricePerReplicaHour` 维护 `status.segments[]`（最多保留 64 段）：Pod 数或单价变更时自动闭合上一时段并开启新时段；计费 Pod 数为 0 时闭合活跃段。活跃段（无 `endTime`）不参与裁剪。

`status.segments[]` 只是近期视图，不是权威账本：对账以 metering 的 `ResourceUsage` 为准（UTC 窗口冻结、不截断）。超过 64 段被裁剪的部分不会丢失，而是以 `status.billingTotals` 累计保留：`droppedSegments` 为被裁剪段数，`replicaSeconds` 为这些段的 `(endTime-startTime)×replicaCount` 之和（整秒截断）。控制器对每次裁剪的增量做累加而非覆盖，重复调谐同一已裁剪窗口不会重复计入。`billingTotals` 只记时长，不记金额：`pricePerReplicaHour` 是可变的十进制字符串，跨单价求和属于定点十进制运算，由计费侧完成。

计费 Pod 数是本命名空间内 `infer.scclabs.dev/service=<name>` 且 `infer.scclabs.dev/role` 为 `serving`/`prefill`/`decode`/`canary`、处于 `Running` 或 `Pending` 的 Pod 数量；不包含 `role=epp`，也不按 revision 过滤（滚动期间旧 Pod 仍计费）。计费基数不使用 `desiredReplicas` 兜底：期望的 Pod 尚未创建时不计费。`desiredState: Stopped` 时闭合全部活跃段。`status.desiredReplicas` 仍用于阶段判定与展示。
