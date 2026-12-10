# infersvc 常见功能建议与实施方案

## 1. 背景与现状评估

`infersvc` 当前已具备较为完整的大模型推理编排基础能力，包括：
- 5 个核心 CRD（`InferenceService`、`LoRABinding`、`RolloutChannel`、`ModelRoute`、`TokenRateLimitPolicy`）及无 I/O 纯函数编译器 `pkg/inferpack`；
- `SingleNode` / `MultiNode`（vLLM Ray + `LeaderWorkerSet`） / `Disaggregated` 多拓扑编排；
- `ModelHub` 缓存挂载、集群级 `InstanceType` 内存展开、llm-d `InferencePool` + `EPP` 渲染；
- 伴生资源代管（`spec.routing` / `rateLimit` / `loras`）、跨命名空间默认拒绝策略、Pod 安全加固、KEDA 弹性伸缩与分段计费（`segments[]` + `billingTotals`）。

通过对现有 CRD 定义（`api/v1alpha1/`）、编译器（`pkg/inferpack/`）、控制器（`internal/controller/`）与 Helm Chart（`charts/infersvc/`）的梳理，项目在**生产高可用保障、可观测性、网关与 EPP 深度打通、发布闭环、成本优化（缩容至零）以及多引擎/RL 协议闭环**方面仍存在若干业界常见的高价值能力缺口。本文档围绕这些功能给出分优先级的实施方案与演进路线。

---

## 2. 建议功能全景与优先级矩阵

| 编号 | 功能模块 | 优先级 | 核心价值 | 主要涉及目录 |
| --- | --- | --- | --- | --- |
| F1 | PDB 与优雅下线（Graceful Shutdown / PreStop） | **P0** | 防止节点维护/滚动更新中断长流式推理请求 | `api/v1alpha1`, `pkg/inferpack`, `internal/controller` |
| F2 | 探针增强（LivenessProbe、可配置参数、Triton 补齐） | **P0** | GPU Hang/死锁自愈、超大模型冷启动适配与引擎一致 | `api/v1alpha1`, `pkg/inferpack/probes.go` |
| F3 | 高级调度约束（Affinity / TopologySpread / PriorityClass） | **P0** | 跨区高可用、GPU 节点反亲和、在线推理抢占离线训练 | `api/v1alpha1`, `pkg/inferpack/topology.go` |
| F4 | K8s Events、Operator 业务指标与 ServiceMonitor | **P0** | 提升排障效率与平台级监控告警能力 | `internal/controller`, `internal/metrics`, `charts/infersvc` |
| F5 | KEDA Prometheus 可配置化与 CronSchedule 定时重调谐 | **P1** | 解除监控地址硬编码、修复定时扩缩容跨窗口不生效问题 | `cmd/main.go`, `pkg/inferpack/autoscaling.go`, `internal/controller` |
| F6 | ModelRoute 对接 InferencePool 与路由高级特性 | **P1** | 打通网关到 EPP 智能路由，支持超时/重试/CORS/SLO | `api/v1alpha1`, `pkg/inferpack/gateway.go`, `pkg/inferpack/llmd.go` |
| F7 | 全量 Admission Webhooks（Validating + Mutating） | **P1** | `kubectl apply` 阶段即时拦截非法配置并补全默认值 | `internal/controller`, `cmd/main.go`, `charts/infersvc` |
| F8 | Canary 渐进式发布流量闭环 | **P1** | 让现有 Canary 策略真正承载灰度流量并支持安全晋级/回滚 | `pkg/inferpack`, `internal/controller` |
| F9 | NetworkPolicy 自动隔离 | **P1** | 限制推理端口与 Ray/NCCL 内部端口访问面，完善多租户隔离 | `api/v1alpha1`, `pkg/inferpack`, `internal/controller` |
| F10 | Scale-to-Zero（缩容至零）与冷启动唤醒 | **P2** | 显著降低低频/开发测试推理服务的 GPU 闲置成本 | `api/v1alpha1`, `pkg/inferpack/autoscaling.go`, 网关/Activator |
| F11 | 多引擎与 Disaggregated 能力完善 | **P2** | 补齐 SGLang MultiNode、P/D 独立扩缩容与协调代理 | `api/v1alpha1`, `pkg/inferpack/topology.go` |
| F12 | RolloutChannel 真实控制面状态机落地 | **P2** | 打通 RL 在线采样排空、权重同步与 KV Flush 全流程 | `internal/controller/rolloutchannel_controller.go` |
| F13 | 通用模型源扩展（对象存储 / HF URI）与 Spot 容错 | **P2** | 降低无 ModelHub 环境的接入成本，提升 Spot 实例可用性 | `api/v1alpha1`, `pkg/inferpack`, `internal/controller` |

---

## 3. 分模块详细实施方案

### 3.1 生产高可用与工作负载韧性（P0）

#### F1. PodDisruptionBudget（PDB）与优雅下线（Graceful Shutdown）

- **现状与痛点**：
  - 当前未渲染 `PodDisruptionBudget`，集群节点 Drain / 自动缩容可能同时驱逐同一推理服务的全部副本；
  - 推理容器未设置 `terminationGracePeriodSeconds` 与 `lifecycle.preStop`，默认 30 秒终止窗口不足以完成长文本流式生成，且在 EndpointSlice / EPP 摘除前连接即被 RST。
- **目标设计**：
  - 在 `InferenceServiceSpec` 增加可选 `disruptionBudget`（或 `availability`）与 `engine.gracefulShutdown` 字段：
    ```yaml
    spec:
      availability:
        pdb:
          enabled: true
          minAvailable: 1          # 与 maxUnavailable 二选一，支持整数或百分比
        terminationGracePeriodSeconds: 120
        preStopSleepSeconds: 15
    ```
  - 当副本数 `> 1` 且 `pdb.enabled` 为真时，为 `SingleNode`、`Disaggregated`（Prefill/Decode 分别创建）及 `EPP` 渲染 `policy/v1` `PodDisruptionBudget`（由控制器以 OwnerReference 持有）。
  - 在引擎容器注入 `lifecycle.preStop.exec`（如 `["/bin/sh", "-c", "sleep 15"]`，或支持无 shell 镜像的内置 sleep/HTTP 钩子），并设置 Pod `terminationGracePeriodSeconds`（默认 `120`）。
- **代码落点**：
  - `api/v1alpha1/inferenceservice_types.go`：新增 `AvailabilitySpec` 与 `PDBSpec`；
  - `pkg/inferpack/pdb.go`（新建）：纯函数 `RenderPodDisruptionBudgets(svc)`；
  - `pkg/inferpack/topology.go`：在 PodSpec / Container 中注入终止宽限期与 `preStop`；
  - `internal/controller/inferenceservice_controller.go`：补充 `policy/v1` RBAC 标记并调谐/清理 PDB。
- **验收标准**：
  - 多副本服务生成带正确 `selector` 和 OwnerReference 的 PDB；`DesiredState: Stopped` 或关闭开关时自动删除 PDB；
  - 滚动更新期间持续发起流式推理请求，零连接重置。

#### F2. 探针增强（LivenessProbe、可配置参数与 Triton 补齐）

- **现状与痛点**：
  - `pkg/inferpack/probes.go` 仅渲染了固定参数的 `ReadinessProbe` 与 `StartupProbe`，缺少 `LivenessProbe`（GPU hang / NCCL 死锁时 Pod 长期僵死无法自愈）；
  - `EngineTriton` 直接返回 `nil, nil`，未配置健康检查；
  - 超大模型（如 671B MoE）或慢速存储场景下无法调整 `startupFailureThreshold`（当前固定 2000s）。
- **目标设计**：
  - 为 `EngineTriton` 补齐原生路径：Readiness/Startup 使用 `/v2/health/ready`，Liveness 使用 `/v2/health/live`；
  - 在 `InferEngineSpec` 中增加可选 `probes` 配置块（`startup`、`readiness`、`liveness` 的 `enabled`、`path`、`periodSeconds`、`timeoutSeconds`、`failureThreshold`）；
  - `LivenessProbe` 默认保守配置（例如 `periodSeconds: 30`、`timeoutSeconds: 10`、`failureThreshold: 6`），避免推理高负载时误杀。
- **代码落点**：
  - `api/v1alpha1/inferenceservice_types.go`、`pkg/inferpack/probes.go`、`pkg/inferpack/probes_test.go`。
- **验收标准**：
  - vLLM、SGLang、Triton 三类引擎均渲染正确的三类探针；用户覆盖字段生效且通过边界校验（非负数）。

#### F3. 高级调度约束（Affinity / TopologySpreadConstraints / PriorityClass / RuntimeClass）

- **现状与痛点**：
  - `InferSchedulingSpec` 仅支持 `nodeSelector` 与 `tolerations`，无法表达跨可用区打散（`topologySpreadConstraints`）、同服务副本反亲和（`podAntiAffinity`）、在线服务高优先级抢占（`priorityClassName`）及 GPU 容器运行时（`runtimeClassName`）。
- **目标设计**：
  - 扩展 `InferSchedulingSpec`：
    ```yaml
    spec:
      scheduling:
        nodeSelector: {}
        tolerations: []
        affinity: {}                      # corev1.Affinity
        topologySpreadConstraints: []     # []corev1.TopologySpreadConstraint
        priorityClassName: "infer-high"
        runtimeClassName: "nvidia"
        spreadAcrossZones: true           # 便捷开关：自动生成按 topology.kubernetes.io/zone 打散的约束
    ```
  - 保持 `instanceTypeRef` 只读内存展开原则：若 `InstanceType` 未来扩展亲和性规则，采用与 `tolerations` 一致的显式优先合并策略。
- **代码落点**：
  - `api/v1alpha1/inferenceservice_types.go`、`pkg/inferpack/topology.go`、`pkg/inferpack/instancetype.go`。
- **验收标准**：
  - 渲染出的 `Deployment` 与 `LeaderWorkerSet` 模板正确携带上述调度字段，且不污染用户原始 `spec`。

---

### 3.2 可观测性与运维体验（P0 / P1）

#### F4. Kubernetes Events、Operator 业务指标与 ServiceMonitor

- **现状与痛点**：
  - 控制器未使用 `EventRecorder`，运维人员执行 `kubectl describe isvc/lora/mroute` 时看不到关键事件时间线；
  - 缺少 `infersvc_*` Prometheus 业务指标，难以在 Grafana 中全局观测推理服务健康度、冷启动时长、LoRA 绑定规模与错误分布；
  - Helm Chart 未提供 `ServiceMonitor` / `PodMonitor` 模板，接入 Prometheus Operator 需手工配置。
- **目标设计**：
  - **Events**：在 5 个 Reconciler 中注入 `record.EventRecorder`，对以下关键节点发射结构化事件（遵循首字母大写、结尾无句号规范）：
    - `ModelCacheWarming` / `ModelCacheReady` / `ModelSourceUnavailable`
    - `InstanceTypeUnavailable` / `CrossNamespaceDenied` / `InvalidSpec`
    - `CanaryStarted` / `CanaryPromoted` / `CanaryRolledBack`
    - `LoRAAdapterLoaded` / `LoRAAdapterConflict`
  - **Operator Metrics**（`internal/metrics/metrics.go`，注册到 controller-runtime `metrics.Registry`）：
    - `infersvc_services_total{namespace,phase,pool_mode,engine}`（Gauge）
    - `infersvc_service_ready_replicas{namespace,name}` / `desired_replicas`（Gauge）
    - `infersvc_lora_bindings_total{namespace,phase}`（Gauge）
    - `infersvc_cold_start_duration_seconds{namespace,engine,topology}`（Histogram）
    - `infersvc_reconcile_errors_total{controller,reason}`（Counter）
  - **Chart 监控模板**：在 `charts/infersvc/templates/` 新增可选 `servicemonitor.yaml`（`monitoring.serviceMonitor.enabled: false`）与引擎/EPP 指标抓取配置模板（或按注解自动发现）。
- **代码落点**：
  - `internal/metrics/`（新建）、`cmd/main.go`、`internal/controller/*_controller.go`、`charts/infersvc/values.yaml` & `templates/servicemonitor.yaml`。
- **验收标准**：
  - 异常与正常状态切换均能通过 `kubectl describe` 看到对应 Event；`/metrics` 暴露上述指标；`make helm-lint helm-template` 启用 `serviceMonitor` 后渲染合法 YAML。

#### F5. KEDA Prometheus 可配置化与 CronSchedule 定时重调谐

- **现状与痛点**：
  - `pkg/inferpack/autoscaling.go` 硬编码了 `serverAddress: "http://prometheus-operated.monitoring.svc:9090"`，在不同监控栈（VictoriaMetrics、Thanos、自定义 namespace）中直接失效；
  - `ScaleUpKVCacheThresholdPercent` 的 PromQL 写死为 `vllm:gpu_cache_usage_perc`，未适配 vLLM >= 0.9.2 的 `vllm:kv_cache_usage_perc` 及 SGLang 指标；
  - `CronSchedules` 仅在 Reconcile 时求值，到达 `StartHourUTC` / `EndHourUTC` 边界时若 CR 无变更，控制器不会主动触发重调谐更新 `ScaledObject`。
- **目标设计**：
  - 在 Manager 启动参数（`--prometheus-address`）与 Helm `values.yaml` 中配置集群默认 Prometheus 地址，同时允许在 `AutoscalingSpec.PrometheusAddress` 覆盖；
  - 根据 `engine.type` 提供默认指标模板（并允许通过 `AutoscalingSpec.CustomMetricQueries` 覆盖）；
  - 新增纯函数 `inferpack.NextCronTransition(spec, now) (time.Duration, bool)`，在 `InferenceServiceReconciler` 返回 `ctrl.Result{RequeueAfter: d}` 确保跨时间窗口自动切换扩缩容上下限。
- **代码落点**：
  - `cmd/main.go`、`pkg/inferpack/autoscaling.go`、`internal/controller/inferenceservice_controller.go`、`charts/infersvc/`。
- **验收标准**：
  - 单元测试覆盖跨午夜窗口、指定星期、多 Cron 叠加的 `NextCronTransition` 计算；自定义 Prometheus 地址正确渲染进 `ScaledObject`。

---

### 3.3 网关路由、SLO 与安全治理（P1）

#### F6. ModelRoute 深度对接 InferencePool 与高级路由特性

- **现状与痛点**：
  - `pkg/inferpack/gateway.go` 中 `RenderHTTPRoute` 的 `backendRefs` 当前直接指向 Kubernetes `Service`（端口 8000），而非 `InferencePool`（`group: inference.networking.k8s.io, kind: InferencePool`），导致通过 `ModelRoute` 进入的流量**绕过了 EPP 的 KV Cache 感知路由**；
  - `RoutingAndCacheSpec` 已声明 `TargetTTFTMilliseconds` 与 `TargetTPOTMilliseconds`，但未渲染对应的 GAIE `InferenceObjective` 对象；
  - 缺少大模型场景必需的 `HTTPRoute` 超时配置（长流式响应易被网关默认 15s~60s 超时切断）、`hostnames`、CORS 与重试配置。
- **目标设计**：
  - `RouteBackend` 增加 `backendKind`（`InferencePool` | `Service`，默认 `InferencePool`，通过 `inferpack.InferencePoolName(ref.Name)` 生成带 `group: inference.networking.k8s.io, kind: InferencePool` 的 `backendRef`，保持对旧版 Service 模式的兼容）；
  - `ModelRouteSpec` 增加：
    - `hostnames []string`
    - `timeouts`（`request` / `backendRequest`，默认如 `300s` 以适配长推理流）
    - `matchMode`（支持 Header `x-infersvc-model` 或自定义 PathPrefix）
    - `cors`（可选 CORS filter）
  - 当 `InferenceService` 配置了 `targetTTFTMilliseconds` / `targetTPOTMilliseconds` 或 `TokenRateLimitPolicy` 声明了优先级时，渲染 `inference.networking.x-k8s.io/v1alpha2` `InferenceObjective`（若集群安装了该 CRD，未安装时优雅降级不阻塞主流程）。
- **代码落点**：
  - `api/v1alpha1/modelroute_types.go`、`pkg/inferpack/gateway.go`、`pkg/inferpack/llmd.go`、`internal/controller/modelroute_controller.go`。
- **验收标准**：
  - 默认渲染的 `HTTPRoute` 指向 `InferencePool` 且带超时配置；envtest 验证与 Gateway API / GAIE CRD schema 兼容。

#### F7. 全量 Admission Webhooks（Validating + Mutating）

- **现状与痛点**：
  - 目前仅 `LoRABinding` 有 ValidatingWebhook；其余 4 个 CRD 的语义错误（如 `MultiNode` 下 `TP * PP` 与 `gpus` 不整除、`gpuMemoryUtilization` 越界、`ModelRoute` 权重全为 0、`TokenRateLimitPolicy` 的 `defaultTier` 不在 `tiers` 中）需等到异步 Reconcile 才会体现在 `status.phase=Degraded`，对 CI/CD 与平台 API 调用不友好。
- **目标设计**：
  - 复用 `pkg/inferpack` 已有校验函数，为 `InferenceService`、`ModelRoute`、`TokenRateLimitPolicy`、`RolloutChannel` 注册 ValidatingWebhook；
  - 为 `InferenceService` 注册 Mutating（Defaulting）Webhook，集中处理跨字段默认值补全，同时保持 `spec.instanceTypeRef` 只读展开红线（**绝不在 MutatingWebhook 中把 InstanceType 写回 `spec`**）；
  - 同步更新 `charts/infersvc/templates/webhook.yaml` 与 `cmd/main.go`。
- **代码落点**：
  - `internal/controller/*_webhook.go`、`cmd/main.go`、`charts/infersvc/templates/webhook.yaml`。
- **验收标准**：
  - 非法 CR 在 `kubectl apply` 阶段即被同步拒绝并返回清晰错误原因；所有既有 `config/samples/` 通过 Webhook 校验。

#### F9. NetworkPolicy 自动生成（多租户网络隔离）

- **现状与痛点**：
  - 推理引擎端口（8000）及多机 Ray GCS/NCCL 端口目前无网络层访问控制，同集群任意 Pod 均可直连引擎绕过网关限流与鉴权。
- **目标设计**：
  - 在 `InferenceServiceSpec` 或全局 Manager 配置中提供 `networkPolicy.enabled` 选项；
  - 渲染 `networking.k8s.io/v1` `NetworkPolicy`：
    - Ingress 仅允许：① 所属 Gateway Namespace 与本服务 EPP Pod 访问 `8000`；② 同服务 `LeaderWorkerSet` 组内 Pod 互访 Ray/NCCL/NIXL 端口；③ 监控命名空间抓取 `/metrics`。
- **代码落点**：
  - `pkg/inferpack/networkpolicy.go`（新建）、`internal/controller/inferenceservice_controller.go`。
- **验收标准**：
  - 开启后自动创建带 OwnerReference 的 `NetworkPolicy`，关闭后自动清理；不影响 EPP 指标抓取与多机 Ray 组网。

---

### 3.4 发布、弹性与成本优化（P1 / P2）

#### F8. Canary 渐进式发布流量闭环

- **现状与痛点**：
  - 当前 `RolloutStrategy: Canary` 仅渲染 `<name>-canary` Deployment，且因其不带 `infer.scclabs.dev/serving=true` 标签，主 `Service` 和 `InferencePool` 都不会向其转发流量，导致 `canaryWeight` 实际上仅影响副本数而非流量比例；`Action: promote` 亦未实现自动晋级逻辑。
- **目标设计**：
  - 渲染独立的 `<name>-canary` Service（及可选独立 `ipool-<name>-canary` InferencePool），选择器指向 `role=canary`；
  - 当 `InferenceService` 开启伴生 `spec.routing` 时，由 `pkg/inferpack/companions.go` 自动将伴生 `ModelRoute` 的 `backends` 编排为：`[{主服务, 100 - canaryWeight}, {canary服务, canaryWeight}]`；
  - 在 `status` 中记录 `canaryReadyReplicas`，当 `canaryReadyReplicas == 0` 时自动保护不切流（避免黑洞）；
  - 明确 `Action: promote` / `rollback` 的状态机行为，并记录对应 K8s Event。
- **代码落点**：
  - `pkg/inferpack/llmd.go`、`pkg/inferpack/companions.go`、`internal/controller/inferenceservice_controller.go`。
- **验收标准**：
  - 设置 `strategy: Canary, canaryWeight: 20` 后，伴生 `ModelRoute` 与 `HTTPRoute` 自动生成 `80/20` 权重分流；`rollback` 后权重恢复 `100/0` 并清理 canary 工作负载与 Service。

#### F10. Scale-to-Zero（缩容至零）与冷启动唤醒

- **现状与痛点**：
  - `AutoscalingSpec.MinReplicas` 支持 `0`，但缩容至 0 后 Prometheus 无指标且没有请求缓冲代理，新请求会直接返回 503，无法自动拉起。
- **目标设计**：
  - **两阶段实现**：
    1. **空闲自动休眠（Idle-to-Zero）**：在 `AutoscalingSpec` 中增加 `idleTimeoutSeconds`；控制器通过 Prometheus（或网关指标）观测连续空闲时长，超时后自动将工作负载缩容至 0，并将 `status.phase` 置为 `ScaledToZero`（闭合计费活跃段，停止计费）。
    2. **请求唤醒（Activator / KEDA HTTP Add-on）**：当 `minReplicas == 0` 时，渲染 `HTTPScaledObject`（对接 KEDA HTTP Add-on）或将 `ModelRoute` 在 `readyReplicas == 0` 时临时指向平台 Activator Service，由 Activator 暂存首包请求并触发扩容，待 Pod Ready 后转发。
- **代码落点**：
  - `api/v1alpha1/inferenceservice_types.go`、`pkg/inferpack/autoscaling.go`、`internal/controller/inferenceservice_controller.go`。
- **验收标准**：
  - 低频服务在空闲超时后自动缩容至 0 并闭合计费段；新请求到达后在 cold-start 超时内自动拉起并返回正常响应。

---

### 3.5 多引擎与高级拓扑演进（P2）

#### F11. SGLang MultiNode 与 Disaggregated 独立扩缩容

- **现状与痛点**：
  - `pkg/inferpack/topology.go` 中 `MultiNode` 仅实现了 vLLM Ray，SGLang 和 Triton 仍按单机渲染；
  - `Disaggregated` 模式下 Prefill 与 Decode 共用单一 `AutoscalingSpec`，无法针对 Prefill（计算密集、按输入长度/TTFT 扩容）和 Decode（显存带宽密集、按并发/KV Cache 扩容）分别伸缩。
- **目标设计**：
  - **SGLang MultiNode**：基于 `LeaderWorkerSet` 注入的 `LWS_LEADER_ADDRESS`、`LWS_GROUP_SIZE`、`LWS_WORKER_INDEX`，渲染 SGLang 原生分布式启动参数：`--dist-init-addr $(LWS_LEADER_ADDRESS):20000 --nnodes $(LWS_GROUP_SIZE) --node-rank $(LWS_WORKER_INDEX)`；
  - **Disaggregated 独立扩缩容**：在 `InferDisaggRoleSpec` 中增加可选 `autoscaling *AutoscalingSpec`，分别为 `<name>-prefill` 和 `<name>-decode` 渲染独立的 KEDA `ScaledObject`，并预留 llm-d P/D Routing Sidecar 注入点。
- **代码落点**：
  - `api/v1alpha1/inferenceservice_types.go`、`pkg/inferpack/topology.go`、`pkg/inferpack/autoscaling.go`。
- **验收标准**：
  - SGLang MultiNode 渲染出正确的 leader/worker 启动命令与端口；Disaggregated 可独立为 prefill/decode 生成两个 `ScaledObject`。

#### F12. RolloutChannel 真实控制面状态机落地

- **现状与痛点**：
  - `internal/controller/rolloutchannel_controller.go` 目前仅做引用校验并将元信息写入 `<name>-rollout` ConfigMap，`Draining`、`SyncingWeights`、`FlushingCache` 等已定义的 `RolloutChannelPhase` 尚未真正执行。
- **目标设计**：
  - 在 `RolloutChannelReconciler` 中实现可重入的有限状态机：`Idle -> Draining -> SyncingWeights -> FlushingCache -> Serving`（异常入 `Faulted`）；
  - 通过明确的控制接口（HTTP/gRPC 客户端，抽象为可 Mock 的 `RolloutCoordinator` 接口以便单元测试与 envtest 验证）依次触发：
    1. 通知 EPP 暂停向目标 `RLRollout` 池派发新请求并等待在途请求在 `drainTimeoutSeconds` 内排空；
    2. 触发/等待权重同步完成（NCCL/NIXL 同步屏障）；
    3. 按 `flushEPPAndEngineKVCache` 调用引擎 KV Cache 清理接口（如 vLLM `/reset_prefix_cache`）与 EPP 缓存状态重置；
    4. 恢复流量并记录 `lastSyncDurationMilliseconds` 与 `totalSyncCount`。
- **代码落点**：
  - `internal/controller/rolloutchannel_controller.go`、`internal/rollout/`（新建协调器接口与默认实现）。
- **验收标准**：
  - 完整覆盖状态机各阶段迁移、超时中断（`abortInFlightOnTimeout`）及故障恢复的单元测试与 envtest 用例。

#### F13. 通用模型源扩展（对象存储 / HF URI）与 Spot 实例容错

- **现状与痛点**：
  - 目前仅支持 `ModelHub` 或预创建 `PVC`，在未部署 `ModelHub` 的独立集群中上手成本较高；
  - `BillingMode: Spot` 目前仅作为元数据/计费字段，未针对云厂商 Spot 抢占信号做优雅排空或自动回退。
- **目标设计**：
  - **模型源扩展**：在 `ModelRef` 中增加可选 `storageUri`（如 `s3://...`、`hf://...`）与 `credentialsSecretRef`，未配置 `name`/`pvcName` 时自动注入轻量 `model-fetcher` InitContainer 将权重拉取到 `emptyDir`（或临时卷），并严格沿用现有容器安全上下文与路径防穿越校验；
  - **Spot 容错**：支持在 `InferenceService` 上配置抢占容忍与与 `ModelRoute` 联动的 `fallbackServiceRef` 自动健康切换（结合 PDB 与 Graceful Shutdown 降低抢占抖动）。
- **代码落点**：
  - `api/v1alpha1/common_types.go`、`pkg/inferpack/topology.go`、`pkg/inferpack/security.go`。

---

## 4. 分阶段实施路线图

### Phase 1：生产基线加固（预计 2~3 周）
- **范围**：F1（PDB 与优雅下线）、F2（探针增强与 Triton 补齐）、F3（高级调度约束）、F4（K8s Events、Operator 业务指标与 ServiceMonitor）。
- **目标**：补齐生产环境上线最基础的 SLA 保障与可观测性短板，无破坏性 API 变更。

### Phase 2：路由闭环、安全与发布治理（预计 3~4 周）
- **范围**：F5（KEDA Prometheus 可配置与 Cron 重调谐）、F6（ModelRoute 对接 InferencePool + 高级路由 + InferenceObjective）、F7（全量 Admission Webhooks）、F8（Canary 流量闭环）、F9（NetworkPolicy）。
- **目标**：真正打通 Gateway API -> InferencePool -> EPP 的智能路由链路，实现配置左移校验与完整的灰度发布闭环。

### Phase 3：成本优化与高级推理特性（预计 4~6 周）
- **范围**：F10（Scale-to-Zero）、F11（SGLang MultiNode & Disaggregated 独立扩缩容）、F12（RolloutChannel 真实状态机）、F13（通用模型源与 Spot 容错）。
- **目标**：补齐大规模多引擎集群的成本优化能力与 RL 在线采样完整闭环。

---

## 5. 实施约束与质量校验规范

所有功能的开发与合入须严格遵守 [`AGENTS.md`](../AGENTS.md) 中的开发红线：
1. **禁止手工修改生成物**：凡涉及 `api/v1alpha1/*_types.go` 或 `+kubebuilder:rbac` / `+kubebuilder:webhook` 标记变更，必须运行 `make manifests generate` 同步 CRD、RBAC、DeepCopy 与 Helm Chart CRD。
2. **保持上游契约一致**：多机拓扑对齐 `LeaderWorkerSet`，路由与 SLO 对齐 Gateway API / GAIE（`InferencePool`、`InferenceObjective`），计费段与 `billingTotals` 保持与 `metering` 对齐。
3. **无 I/O 编译器边界**：所有新资源的渲染逻辑优先沉淀为 `pkg/inferpack` 下的纯函数并配套表格驱动单元测试；I/O、状态回写与跨命名空间授权留在 `internal/controller`。
4. **向后兼容与安全默认**：新增 CRD 字段均设为 `+optional` 并提供安全默认值；伴生资源统一带控制器 `OwnerReference`；`instanceTypeRef` 严禁回写用户 `spec`。
5. **标准校验流水线**：每个 PR 合入前必须通过：
   ```bash
   make manifests generate fmt vet
   make lint
   make test
   make helm-lint helm-template
   ```
