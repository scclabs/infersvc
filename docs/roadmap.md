# 演进路线图

每个里程碑均以「自动化单测 / `envtest` 通过 + 在搭载真实 GPU 与 `llm-d` 的开发集群完成压测与对账验收」作为关闭条件。

**当前阶段：M1 收尾**（代码已发布到 `v0.2.0`；2026-12-02 按代码核对）。

核对口径：`[x]` 表示仓库内有对应代码或设计文档证据（文件或符号见条目括号内）；`[ ]` 表示未完成。部分实现的条目保留 `[ ]` 并在条目后注明现状。"仅渲染"指控制器/渲染函数生成了对象，但尚未在集群验证运行时行为；"待验证"指仓库内无法给出证据的结论。

---

## M0 架构规划与 CRD 规范设计（已完成，设计阶段）

- [x] 确立「单层 Envoy AI Gateway + CNCF `llm-d` (GAIE) 南向调度」一体化底座架构（`docs/architecture.md` §2、D1–D6）
- [x] 完成面向「租户自选部署 + 训推/RL 联动」与「公共 MaaS + 按用户 Token 计量限速」的双模融合拓扑设计（`docs/architecture.md` §2「双模业务场景融合拓扑」）
- [x] 定义五大核心 CRD（`InferenceService`、`LoRABinding`、`RolloutChannel`、`ModelRoute`、`TokenRateLimitPolicy`）完整字段与状态机（`api/v1alpha1/*_types.go` 五个文件均存在；注：`RolloutChannel` 的状态机字段已定义，但控制器行为尚未实现，见 M4）
- [x] 制定双阶段 TPM 限速、流式断流兜底计费、租户 KV Cache Salt 隔离以及 RL 原子权重刷新栅栏协议（设计文档：`docs/gateway-metering-and-ratelimit.md` §2、`docs/architecture.md` D5/D6、`docs/llmd-and-rl-synergy.md`；注：这是设计产物，对应实现分别见 M2、M4，尚未实现）
- [ ] 完成与 `ModelHub`、`TrainJob`、`metering` 的跨项目契约评审，冻结 `v1alpha1` API 定义（#13）—— 仓库内无契约评审记录，待验证；未冻结

---

## M1 核心底座打通：`InferenceService` 单机编排、`llm-d` Baseline 与 `ModelHub` 挂载（当前阶段）

目标：跑通「在 `ModelHub` 选择就绪模型 → 创建 `InferenceService` → 自动等待 `ModelCache` 预热就绪 → 自动拉起 vLLM + `InferencePool` + `EPP` → 对比普通 Service 轮询验证 Prefix/Load 感知路由收益 + 独占实例按段落计费」。

- [x] 使用 Kubebuilder v4 初始化 Go 工程（`github.com/scclabs/infersvc`，API Group `infer.scclabs.dev/v1alpha1`）与 Helm Chart（`charts/infersvc`）（证据：`PROJECT` 的 `go.kubebuilder.io/v4` layout、`go.mod` module 路径、`charts/infersvc/Chart.yaml` 版本 `0.2.0`）
- [ ] 实现 `InferenceServiceReconciler`（`SingleNode` 模式）（`internal/controller/inferenceservice_controller.go` 的 `Reconcile`；SingleNode 渲染见 `pkg/inferpack/topology.go` 的 `RenderDeployments`）：
  - [ ] 对接 `ModelHub` API：自动校验 `ModelArtifact`、请求并等待 `ModelCache` Ready（预热期不占 GPU 卡、不计费）
    - 部分实现：`resolveModelMount`（`inferenceservice_controller.go`）已读取 `ModelArtifact`、列出 `ModelCache`，并在 phase 非 Ready 时返回 `WarmingCache`。
    - 未实现「请求」：`ModelCache` 由 ModelHub 侧创建，本算子 RBAC 仅有 `get;list;watch`（`inferenceservice_controller.go` 的 `+kubebuilder:rbac` 标记），不创建 `ModelCache`。
    - 与目标不符（待验证运行时行为）：`Reconcile` 在 `cacheReady == false` 时仍调用 `reconcileWorkloads` 渲染 Deployment；`updateServiceStatus` 在 `readyReplicas == 0` 时以 `desiredReplicas` 记账，预热期并不会停止计费。需单独开 issue 处理。
  - [ ] 自动编译生成 `Deployment`（含 `/dev/shm`、`startupProbe`、只读 CAS `subPath` 挂载）、GAIE `InferencePool` 与 `llm-d` `EPP`
    - 部分实现：`/dev/shm` 挂载（`pkg/inferpack/topology.go`，`DefaultShmVolumeName`）、只读 `subPath` 模型挂载（同文件，`ReadOnly: true` + `SubPath`）、`InferencePool`（`pkg/inferpack/llmd.go`，`inference.networking.k8s.io/v1`）、EPP Deployment（`RenderEPPDeployment`，`epp:v1.5.0`，kebab-case `--` 参数）及其 ServiceAccount/Role/RoleBinding（`RenderEPPRole` 等，只读）均已渲染。
    - 未实现：vLLM 容器未渲染 `startupProbe`（全仓库无 `StartupProbe` 渲染；仅有 manager 自身的 liveness/readiness）。
  - [x] 实现 `Running` ↔ `Stopped` 生命周期及与 `TrainJob` 对齐的 `status.segments[]` 实例计费段记录（`DesiredStateRunning/Stopped`，`api/v1alpha1/inferenceservice_types.go`；`SyncBillingSegments`，`pkg/inferpack/segments.go`；写入 `status.segments`，`updateServiceStatus`）。注：与 `TrainJob` 的对齐字段待验证，仓库内无 `TrainJob` 代码。
- [ ] 集群基准压测：使用 `guidellm` 对比验证 `llm-d` EPP 路由相比原生 Service 轮询在长短混合流量下的 P95 TTFT 收益（#12）—— 仓库内无压测脚本或结果，未完成。

---

## M2 北向网关收口：用户级 Token 限速与防漏账流式计量闭环

目标：跑通「配置 `ModelRoute` 与 `TokenRateLimitPolicy` → 多用户持 API Key 并发流式请求 → RPM/TPM/并发流精准拦截 → 模拟客户端中途恶意断流仍准确生成补偿账单写入 Kafka/ClickHouse」。

- [ ] 实现 `ModelRouteReconciler` 与 `TokenRateLimitPolicyReconciler`，对接 Envoy AI Gateway 控制面配置下发
  - 部分实现：`ModelRouteReconciler` 通过 `RenderHTTPRoute` 生成 `HTTPRoute` 并 SSA 下发（`internal/controller/modelroute_controller.go`，`pkg/inferpack/gateway.go`）。
  - 部分实现：`TokenRateLimitPolicyReconciler` 仅将策略渲染为 `ConfigMap`（`RenderRateLimitConfigMap`，`pkg/inferpack/gateway.go`）并下发，未见对接 Envoy AI Gateway 限速或 Redis 的代码。
- [ ] 实现 `cmd/infersvc-meter`（网关 `ext-proc` / Streaming Log 处理器）与 Redis Lua 原子双阶段令牌桶（#15）—— 未实现：`cmd/` 下仅有 `main.go`（manager），仓库内无 `infersvc-meter`、无 Redis/Lua 代码。
  - [ ] 自动改写注入 `stream_options.include_usage=true` 与 `max_tokens` 上限钳制 —— 未实现
  - [ ] 注入用户等级优先级 Header 打通 `llm-d` EPP Flow Control 公平队列，并注入租户 `cache_salt` —— 部分：`cache_salt` 以 `VLLM_CACHE_SALT` 环境变量在引擎侧渲染（`pkg/inferpack/topology.go`，`EnforceTenantCacheSalt`）；优先级 Header 与网关侧注入未实现
  - [ ] 正常流读取权威 `usage`（含 `cached_prompt_tokens` 与 `reasoning_tokens`）+ 异常断流本地高速 Tokenizer 补偿计数 —— 未实现
  - [ ] 异步批量写入 Kafka 并提供 ClickHouse 幂等落库表结构与对账校验脚本 —— 未实现（仓库内无 Kafka/ClickHouse 代码）

---

## M3 动态 Multi-LoRA 共享池、精确 KV Events 路由与 KEDA 弹性闭环

目标：跑通「租户 SFT 微调导出 LoRA → 创建 `LoRABinding` 15 秒内零新增 GPU 上线并享受 EPP LoRA 亲和路由 → 开启 ZMQ 精确 KV Block 索引与 CPU 二级卸载 → KEDA 基于 EPP 队列深度自动扩缩容」。

- [ ] 实现 `LoRABindingReconciler` 与 ValidatingWebhook（强校验基座 Digest 与 `maxLoRARank`）（#16）
  - 部分实现：`LoRABindingReconciler`（`internal/controller/lorabinding_controller.go`）校验目标服务为 `SharedMultiLoRA`、校验 rank 与基座（`validateArtifactRankAndBase`），并同步 LoRA `ConfigMap`（`syncLoRAConfigMap`）。这些是控制器内的校验，不是 admission webhook。
  - 未实现：ValidatingWebhook（仓库内无 `SetupWebhookWithManager` 或 webhook 标记）。
  - [ ] 管理运行中基座副本的热加载/卸载与扩容新 Pod 自动同步注册，联动更新 EPP LoRA 路由权重 —— 部分：vLLM 参数 `--enable-lora`、`--max-loras` 等已渲染（`pkg/inferpack/topology.go`）；`RegisteredInEPP` 在控制器中被无条件置为 `true`（`lorabinding_controller.go`），热加载与 EPP 权重更新未验证（待验证）。
- [ ] 在 `InferenceService` 中打通 vLLM → EPP 的 ZMQ `BlockStored` 精确 KV 缓存事件流与主机内存二级 KV Offloading（#17）
  - 部分实现：vLLM 侧 `--kv-events-config={"enable_kv_cache_events":true}` 与 `--cpu-offload-gb` 在 `kvCacheRoutingMode: PreciseEvents` 时渲染（`pkg/inferpack/topology.go`，约第 170–174 行）。
  - 未实现：EPP 侧 ZMQ 事件消费与精确索引（仓库内无相关代码，依赖上游 EPP 镜像，待验证）。
- [x] 实现 `KEDA ScaledObject` 自动渲染（基于 EPP 等待队列与 KV 占用率指标），支持低频租户模型 `minReplicas: 0` 冷备唤醒（`pkg/inferpack/autoscaling.go` 的 `RenderScaledObject`，触发器 `epp_queue_depth` 与 `vllm_kv_cache_usage`，`minReplicaCount` 由 `minReplicas` 渲染）。注：渲染已实现；冷备唤醒与指标生效需集群验证（待验证）。

---

## M4 高阶分布式拓扑（多机 LWS / PD 分离）与 RL 在线采样热同步通道

目标：跑通跨节点超大规模模型编排，以及与 `TrainJob` 强化学习任务的秒级在线权重热更新闭环。

- [x] 扩展 `InferenceService` 拓扑编译器支持 `MultiNode`（生成 `LeaderWorkerSet`，自动注入 `hostNetwork` + `rdma/hca` RoCE 配置）与 `Disaggregated`（Prefill/Decode 分离池 + NIXL RDMA 传输）（仅渲染，待集群验证）
  - 证据：`RenderLeaderWorkerSet`（`pkg/inferpack/topology.go`，`leaderworkerset.x-k8s.io`，`hostNetwork`、`rdmaResourceKey = rdma/hca`）；`renderDisaggregatedDeployments`（prefill/decode 池）；`KVTransferBackend` 注入传输后端环境变量（`nixl-rdma` 等）；`TestMultiNodeAutoAndDisaggregatedTopologies`（`pkg/inferpack/inferpack_test.go`）。
- [ ] 实现 `RolloutChannelReconciler` 与 `cmd/infersvc-rl-coord` 协调器（#18）—— 未完成：`RolloutChannelReconciler`（`internal/controller/rolloutchannel_controller.go`）当前为桩，仅校验目标服务为 `RLRollout`、按 `targetPolicyVersion` 递增计数，并写入一个 `ConfigMap`；`infersvc-rl-coord` 不存在（`cmd/` 下仅 `main.go`）。
  - [ ] 完整实现 `Draining` → `SyncingWeights`（NCCL/RDMA 显存直传）→ `FlushingCache`（同步清空 vLLM 与 EPP 全局 KV 索引）→ `Serving`（`policyVersion` 栅栏校验）四步原子状态机 —— 未实现：`RolloutChannelDraining/SyncingWeights/FlushingCache` 常量已定义（`api/v1alpha1/rolloutchannel_types.go`），但控制器从不进入这三个阶段。
- [ ] 与 `TrainJob` GRPO 训练任务端到端联调：验证多轮采样 Prefix Cache 加速比，并确认连续 1000 次在线权重刷新零 Off-policy 缓存污染、单次同步停顿 `< 3s`（依赖 #18）—— 未开始，未验证。
