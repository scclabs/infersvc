# infersvc 架构解耦、简化、一致性、万倍性能规模优化与零缺陷安全实施方案

## 1. 目标与工程边界声明

本文档面向 `infersvc` 下一代生产级架构演进，围绕六大核心目标给出基于代码现状审计的可落地实施方案：
1. **最大限度解耦外部项目**：消除对内部私有平台组件（`ModelHub`、`Workspace`、`KubePort`、`TrainJob`、`Metering`）的硬编码耦合，收敛为标准 Kubernetes / Gateway API 契约与可插拔扩展点。
2. **设计与实现简化 & 清理历史包袱**：移除过渡期兼容代码、死枚举、低效兜底逻辑与重复控制面对象。
3. **实现、文档与接口严格一致**：建立单一事实源（Single Source of Truth）与自动化漂移门禁，彻底消除代码、CRD、Helm Chart 与 `docs/` 的不一致。
4. **性能、资源消耗与支撑规模的“万倍级”量化优化路径**：诚实区分 Kubernetes 分布式系统的物理边界与算法/架构可优化空间，通过**共享 EPP（资源降 1,000×~3,000×）+ 全缓存 O(1) 索引查表（读延迟降 10,000×）+ 幂等指纹门控零写放大（稳态写 QPS 降 100×~1,000×）+ 水平分片多活（规模扩 100×~1,000×）**的组合拳，实现端到端数量级跃升。
5. **零安全漏洞与零权限泄露**：修复已审计出的 SSRF、镜像注入窃密、Webhook Fail-Open、过宽集群级 RBAC 等隐患，落地纵深防御。
6. **零 Bug 工程保障体系**：修复已发现的 5 处潜在缺陷，建立 `-race`、Fuzzing、Property-Based Testing、混沌与升级回归测试闭环。

---

## 2. 外部项目解耦方案

### 2.1 当前外部耦合审计矩阵

| 外部项目 / API 组 | 当前耦合代码位置 | 耦合程度 | 处置策略 |
| --- | --- | --- | --- |
| `kubeport.scclabs.dev/*` | `internal/controller/companions.go:35-41, 100-142` | 历史强耦合 | **彻底移除**（历史迁移窗口结束后清理） |
| `modelhub.scclabs.dev/v1alpha1` | `inferenceservice_controller.go:670-755`, `lorabinding_controller.go`, `lorabinding_webhook.go` | 深耦合私有 schema | **抽象为可插拔 `ModelSourceResolver` 接口**，核心仅依赖标准 `PVC` / `CSI` / `StorageURI` |
| `workspace.scclabs.dev/v1alpha1` | `pkg/inferpack/instancetype.go`, `internal/controller/instancetype.go`, `common_types.go:25-29` | 深耦合私有 schema + 旧字段兼容 | **抽象为可插拔 `FlavorResolver` 接口**，移除 `workspace.scclabs.dev/project` 等旧标签硬编码，改由通用 `propagateLabelPrefixes` 配置 |
| `trainjob.scclabs.dev` | `internal/controller/security.go:43`, `rolloutchannel_controller.go:79` | 硬编码 GVK | 泛化为通用 `TypedObjectReference`（用户/集成方指定 `apiGroup/kind`），算子不硬编码上游训练框架 |
| `metering.scclabs.dev` | `api/v1alpha1/common_types.go:165-184`, `pkg/inferpack/segments.go`, `inferenceservice_controller.go:515-545` | 状态层耦合（导致热路径直连 APIServer List Pods） | **解耦计费账本**：算子仅输出标准 `app.kubernetes.io/{name,component}` 标签与 Prometheus 指标；将 `segments[]` 降级为可选插件开关（`--enable-billing-segments=false`）或完全交由外部 Metering 消费 Pod Informer |
| `kueue.x-k8s.io/*` | `pkg/inferpack/topology.go:879, 915` | 轻度标签透传 | 改为通用 `--propagate-label-prefixes` / `--propagate-annotation-prefixes` 白名单配置，不硬编码特定调度器 |
| `leaderworkerset.x-k8s.io` / `gateway.networking.k8s.io` / `inference.networking.k8s.io` | `pkg/inferpack/{topology,gateway,llmd}.go` | 上游标准契约 | **保留作为标准契约**，但均保持 CRD 缺失时优雅降级 |

### 2.2 核心解耦架构设计

1. **抽象 `internal/ports`（端口与适配器模式）**：
   - `ModelSourceResolver`：内置 `DirectPVCResolver`、`StorageURIResolver`；`ModelHubResolver` 作为独立可选 adapter（通过 `--enable-modelhub-adapter` 开关加载，关闭时不申请 `modelhub.scclabs.dev` RBAC、不注册相关 watch）。
   - `FlavorResolver`：内置 `NoopFlavorResolver`；`WorkspaceInstanceTypeResolver` 作为可选 adapter（`--enable-workspace-adapter`），未启用时不依赖 `workspace.scclabs.dev`。
2. **通用标签/注解透传机制**：
   - 用 Manager 配置 `--propagate-label-prefixes=kueue.x-k8s.io/` 替代代码里写死的 `workspace.scclabs.dev/` 与 `kueue.x-k8s.io/`，让 `infersvc` 在任意独立 Kubernetes 集群零外部依赖独立运行。
3. **Helm Chart 最小权限模块化**：
   - 在 `charts/infersvc/values.yaml` 中新增 `integrations.{modelhub,workspace,keda,lws,gateway}.enabled`，仅按启用的集成生成对应 `ClusterRole` 规则，彻底解除冗余外部 API 依赖。

---

## 3. 设计与实现简化及历史遗留清理

### 3.1 历史遗留清理清单

| 清理项 | 位置 | 问题 | 清理方案 |
| --- | --- | --- | --- |
| 旧版 LWS 同名清理 | `inferenceservice_controller.go:459-468, 489-513` (`deleteLegacyLeaderWorkerSet`) | 每次 MultiNode Reconcile 绕过缓存直连 APIServer `Get` 一次 | 发布 v0.4.0 迁出窗口后彻底删除，改为一次性升级脚本 |
| 旧版 `kubeport.scclabs.dev/*` 伴生接管 | `internal/controller/companions.go:35-41, 100-142` (`adoptLegacyCompanion`) | 每次伴生对象调谐前执行额外检查逻辑与代码复杂度 | 提供独立迁移命令后从主控制器移除 |
| `InstanceType` 旧版字段兼容 | `pkg/inferpack/instancetype.go:87, 158, 257` (`gpuType`, 布尔 `rdma`, 单数 `toleration`) | 三套解析分支增加维护成本 | 收敛为单一标准 schema（`gpuModel`, 对象 `rdma`, 列表 `tolerations`） |
| 废弃标签 `workspace.scclabs.dev/project` | `api/v1alpha1/common_types.go:27` | 与 `workspace.scclabs.dev/name` 重复 | 移出核心代码，交由通用前缀透传 |
| 死枚举 `RolloutManualBatch` 与 `ServicePhasePending` | `api/v1alpha1/inferenceservice_types.go:79, 89` | 声明在 CRD 但全仓无逻辑消费，误导用户 | 标记 Deprecated 并在 v1beta1 移除（或补齐真实语义） |
| 低效 CPU HPA 兜底 | `pkg/inferpack/autoscaling.go:264-305` (`RenderHPA`) | LLM 推理为 GPU/KV Cache 瓶颈，按 CPU 80% 扩缩容无效且强改 `minReplicas=0 -> 1` 破坏 Scale-to-Zero | 移除 CPU HPA 自动兜底，明确仅在安装 KEDA 或显式启用自定义指标 HPA 时渲染扩缩容对象 |

### 3.2 控制器与编译器设计简化

1. **统一 `DesiredObject` 渲染管线**：
   - 当前 `InferenceServiceReconciler` 分散在 `reconcileWorkloads`、`reconcileEPPAndAutoscaling`、`reconcileAvailabilityAndNetwork`、`reconcileCompanions` 4 个函数中，各自手写不同的 apply / delete 逻辑。
   - 简化为纯函数 `inferpack.Compile(svc, ctxData) (*CompiledBundle, error)`，输出统一资源清单（Workloads、Services、Policies、Companions），由控制器层一个通用的 `ReconcileOwnedSet` 循环完成差量 Apply 与孤儿清理，代码量预计减少 **35%~45%**。
2. **合并重复的 `RenderScaledObject` / `RenderScaledObjectWithOptions`**：
   - 统一为单入口函数，避免维护两套签名。
3. **精简 CRD 数量的可选演进（v1beta1 路线）**：
   - 评估将 `TokenRateLimitPolicy` 与 `ModelRoute` 保持独立但去掉 `InferenceService` 内嵌的重复字段膨胀，或通过标准化子块保持 1:1 映射，减少字段漂移。

---

## 4. 实现、文档与接口设计一致性保障

### 4.1 当前审计发现的不一致项

1. **文档滞后于代码（F1~F13）**：
   - `docs/crd.md`、`docs/architecture.md`、`docs/deployment.md`、`docs/operations.md`、`README.md` 尚未补充已合入的 `availability`（PDB/Graceful Shutdown）、`engine.probes`（含 Triton `/v2/health/*` 与 `LivenessProbe`）、`scheduling` 高级字段、`networkPolicy`、`modelRef.storageUri`、`ScaledToZero`、`ModelRoute` 默认 `InferencePool` 后端与 timeouts/CORS、全量 5 个 Admission Webhooks、`ServiceMonitor` 与 `infersvc_*` Metrics。
2. **Chart 版本与 Makefile 硬编码漂移**：
   - `Makefile` 中 `CHART_VERSION ?= 0.3.3` 与 `charts/infersvc/Chart.yaml` 需通过单源读取避免发版不同步。
3. **状态相等性比较遗漏字段**：
   - `equalServiceStatus`（`inferenceservice_controller.go:790`）未比较 `LastActiveTime`，而 `updateServiceStatus` 每次 `Ready` 都会写入 `LastActiveTime = &now`，接口语义与实现不一致。
4. **文档中 `Pending` Phase 说明与 CRD 枚举冲突**：
   - `docs/quickstart.md:91` 提示用户“枚举中的 `Pending` 当前不会被写入”，应在接口层消除这种“写了但不用”的枚举。

### 4.2 自动化一致性门禁

- **CRD 文档自动生成**：引入 `crd-ref-docs`（集成至 `make docs` + CI 校验），从 `api/v1alpha1/*_types.go` 注释自动生成 `docs/api-reference.md`，杜绝手工文档与 CRD 脱节。
- **Helm RBAC 与 `config/rbac/role.yaml` 自动同步检查**：新增 `hack/check-rbac-sync.sh`，在 CI 中校验 `charts/infersvc/templates/rbac.yaml` 与 controller-gen 生成的 `config/rbac/role.yaml` 权限完全一致。
- **Webhook 配置同步检查**：校验 `charts/infersvc/templates/webhook.yaml` 与 `config/webhook/manifests.yaml` 路径、资源与操作完全一致。
- **Sample 全覆盖测试**：在 `test/samples` 中补充覆盖全部新特性（PDB、NetworkPolicy、Canary、ScaleToZero、StorageURI、Disaggregated、SGLang MultiNode）的样例并由 CI 在 envtest 中自动校验。

---

## 5. 性能、资源消耗与支撑规模“万倍级”优化实施方案

> **工程透明说明**：在 Kubernetes 控制面中，单次网络 RTT 与 etcd 落盘存在物理下限，不可能通过单一手段在所有维度同时无条件提升 10,000×。但通过对**核心热路径的算法复杂度、写放大、控制面附带 Pod 膨胀与单实例架构瓶颈**进行系统级重构，可以在**关键指标（热路径查询延迟、控制面每服务附带资源、稳态 APIServer 写 QPS、最大支撑规模）**上实现 **100× ~ 100,000×** 的数量级跨越。

### 5.1 量化优化分解矩阵

| 优化维度 | 当前瓶颈（实测/代码审计） | 优化方案 | 预期提升倍数 |
| --- | --- | --- | --- |
| **热路径数据读取延迟** | `countBillingPods`、`resolveModelMount`、`deleteLegacyLWS`、`resolveInstanceType` 绕过缓存直连 APIServer（`5~50ms`/次） | 全量切入 Informer 内存缓存 + `FieldIndexer` + 增量内存计数表（`< 500ns`/次） | **10,000× ~ 100,000×** |
| **每服务附带控制面资源（CPU/内存）** | 每 `InferenceService` 独立部署 1 个 EPP Pod + 5 个辅助对象（10k 服务 ≈ 1,500 核 CPU + 1.5 TB RAM） | **共享多池 EPP 架构（Shared Multi-Pool EPP）**，10k 服务共享 3~10 个 EPP 副本 | **1,000× ~ 3,000×** |
| **稳态 APIServer 写放大与 Reconcile CPU** | 每次 Reconcile 无条件发起 8~16 次 `SSA` + 反射 `ToUnstructured` | **Generation + 依赖哈希门控（Fingerprint Gate）** + 本地缓存 Diff 跳过（稳态 0 次写） | **100× ~ 1,000×**（稳态写 QPS 降 99.9%） |
| **单集群最大支撑规模** | 单活 Manager（8 workers）+ 全量 Informer + 每服务 10+ 子对象，上限约 500~1,000 服务 | **一致性哈希水平分片多活（Sharded Manager）** + 共享 EPP + 延迟/按需渲染 + 极致缓存裁剪 | **100× ~ 1,000×**（支撑 **100,000+** 推理服务） |
| **内存泄漏与 GC 压力** | `metrics.ObserveServiceStatus` 孤儿时间序列永不删除 + `ToUnstructured` 反射频繁分配 | 退出/删除事件清理指标 + 强类型 ApplyConfiguration / 预分配对象池 | 稳态内存降低 **10× ~ 50×**，零增长 |

### 5.2 五大核心优化实施细节

#### O1. 共享多池 EPP 架构（降低资源消耗 1,000×~3,000×）
- **现状**：`inferenceservice_controller.go:335-355` 为每个 `InferenceService` 单独创建 `ServiceAccount`、`Role`、`RoleBinding`、`Deployment(epp)`、`Service(epp)`。
- **方案**：
  - 在 `RoutingAndCacheSpec` 中新增 `eppMode: Shared | Dedicated | Disabled`（默认 `Shared`）。
  - 集群/命名空间级部署一套 HA 共享 EPP（例如 `infersvc-shared-epp`，3 副本），按 `InferencePool` 名称动态多路复用路由与指标抓取；单个 `InferenceService` 仅渲染轻量的 `InferencePool` CR 指向共享 EPP Service，**不再创建独立 EPP Deployment/SA/Role/RB/Service**。
  - 仅在租户需要物理隔离或自定义 `eppImage` 时回退到 `Dedicated` 模式。
  - **收益**：10,000 个推理服务减少 10,000 个 Pod、50,000 个 K8s 对象，控制面附带内存/CPU 消耗降低 **3 个数量级**。

#### O2. 消除所有热路径直连 APIServer（读延迟降低 10,000×）
- **现状**：`countBillingPods` 每次 `APIReader.List(Pods)`；`resolveModelMount` 每次 `APIReader.List(ModelCaches)`；`resolveInstanceType` 每次 `APIReader.Get`。
- **方案**：
  - 新增 `internal/controller/pod_counter.go`：监听已裁剪的 Pod Informer 事件（Add/Update/Delete），在内存中用 `sync.Map` / 分片锁维护 `namespace/service -> {billingPods, readyPods, canaryReadyPods}` 原子计数，Reconcile 直接 $O(1)$ 内存读取（耗时 < 500ns，零网络 I/O）。
  - `InstanceType` 与 `ModelCache` 全部走带 `FieldIndexer` 的 Informer 缓存（`spec.artifactRef.name` 建索引），消除全命名空间遍历。

#### O3. 幂等指纹门控与零写放大（稳态写 QPS 降低 99.9%+）
- **方案**：
  - 计算 `desiredFingerprint = xxhash64(svc.Generation, resolvedFlavorRV, resolvedModelRV, canaryReady, activeLoRAs, effectiveCronBounds)`。
  - 在控制器内存 LRU 缓存中记录 `uid -> lastAppliedFingerprint`；若指纹未变且所有 Owned 对象在本地 Informer 缓存中的 `spec` 哈希一致，**直接跳过全部 8~16 次 APIServer 写请求**，单次稳态 Reconcile 从 `~50ms` 降至 `< 100µs`。
  - 对于必须写入的对象，淘汰 `runtime.DefaultUnstructuredConverter.ToUnstructured` 反射转换，对核心 typed 资源（`Deployment`、`Service`、`PDB`、`NetworkPolicy`）采用带 `Spec` 哈希注解比对的 `Create` / `Patch`（或强类型 `ApplyConfiguration`），大幅降低内存分配与 GC STW。

#### O4. 一致性哈希水平分片多活（支撑规模推向 100,000+）
- **方案**：
  - 支持 StatefulSet 多副本分片模式（`--shard-id`、`--total-shards` 或基于 Lease 的动态分片协调器）：每个副本仅在 Informer Predicate 层处理 `fnv32(namespace + "/" + name) % totalShards == shardID` 的对象。
  - 结合 `CacheOptions()` 的 `DefaultTransform` 剥离所有无关字段与 `LabelManagedBy` 过滤，单副本内存控制在 `< 256MiB`（支撑 5,000~10,000 服务），16~32 分片即可线性支撑 **100,000+ 推理服务**。

#### O5. 彻底消除内存泄漏与 Worker 阻塞
- **指标防泄漏**：为 `InferenceService` 添加删除事件处理器（Watch Delete Predicate / Finalizer），对象删除时立即调用 `ServicePhase.DeletePartialMatch`、`ServiceReadyReplicas.DeleteLabelValues` 等释放 Prometheus 标签集。
- **异步化 `RolloutChannel` 外部 HTTP 调用**：将 `HTTPCoordinator` 的 `/sleep`、`/update_weights`、`/reset_prefix_cache` 改为非阻塞状态机（每步带短超时与独立 `RequeueAfter`），避免慢网络阻塞控制器全局 Worker 池。

---

## 6. 安全加固与零权限泄露方案

### 6.1 安全审计发现与修复措施

| 严重级别 | 风险点 | 代码位置 | 攻击面描述 | 修复方案 |
| --- | --- | --- | --- | --- |
| **高危** | `PrometheusAddress` SSRF | `api/v1alpha1/inferenceservice_types.go:240`, `pkg/inferpack/autoscaling.go:220` | 租户在 namespace CR 中填写任意内网 URL（如云元数据 `169.254.169.254` 或内网管理接口），诱导 KEDA 发起 SSRF | **移除或锁定租户侧任意 URL**：改为仅允许引用管理员预配置的 `prometheusProfile` 名称（映射自 Manager 白名单），或在 Webhook 强制校验 URL 必须匹配管理员允许的 Host 白名单 |
| **高危** | 自定义 `fetcherImage` 窃取同命名空间任意 Secret | `pkg/inferpack/topology.go:960-988` | 用户可同时指定任意 `spec.modelRef.fetcherImage` 和同命名空间任意 `credentialsSecretRef`，恶意镜像通过 `EnvFrom` 窃取并外泄 Secret | ① Manager 启动参数配置 `--allowed-fetcher-image-prefixes` 与 `--allowed-epp-image-prefixes`，Webhook 拒绝白名单外镜像；② `CredentialsSecretRef` 要求目标 Secret 携带显式授权标签 `infer.scclabs.dev/model-credentials: "true"` 且优先以只读文件挂载替代全量 `EnvFrom` |
| **高危** | `RolloutChannel` HTTP 控制端点未鉴权 & 跨命名空间 SSRF | `internal/rollout/coordinator.go:63-95` | 控制器以自身身份向目标 Service 发送无认证 POST，可能被滥用于向非预期服务发请求 | ① 严格校验目标 Service 由本算子持有（`LabelManagedBy=infersvc` 且 `PoolMode=RLRollout`）；② 支持 mTLS / Bearer Token 认证并禁止 HTTP 重定向（`CheckRedirect` 返回错误） |
| **中危** | Webhook `failurePolicy: Ignore` 导致校验绕过 | `charts/infersvc/templates/webhook.yaml`, `lorabinding_webhook.go` | Webhook 临时不可用时，非法或跨命名空间越权 `LoRABinding` 将被放行 | 在 Chart 中暴露 `webhook.failurePolicy`（生产默认 `Fail`），保留控制器层二次 fail-closed 校验作为纵深防线 |
| **中危** | 集群级 `roles`/`rolebindings` 写权限过宽 | `charts/infersvc/templates/rbac.yaml:42` | 控制器拥有全集群 `Role`/`RoleBinding` 写权限 | 切换到**共享 EPP 模式（O1）**后，彻底移除控制器对 `roles`/`rolebindings`/`serviceaccounts` 的集群级写权限；并支持 `--watch-namespaces` 命名空间级最小权限部署 |
| **低/中危** | EPP 指标端点未认证 | `pkg/inferpack/llmd.go:196` (`--metrics-endpoint-auth=false`) | 集群内任意 Pod 可读取 EPP 指标，泄露租户模型名/LoRA 名与请求量 | 配合 `NetworkPolicy` 限制仅监控命名空间访问 EPP 指标端口，并支持开关启用 TokenReview 认证 |

### 6.2 纵深安全基线（CI 强制门禁）
- 引入 `govulncheck`、`gosec` 与容器镜像 `trivy` 扫描作为 CI 必选检查，阻断任意已知 CVE 合入。
- 所有控制器容器与渲染出的业务 Pod 统一强制：`runAsNonRoot`（可控）、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`、`seccompProfile: RuntimeDefault`、`automountServiceAccountToken: false`。

---

## 7. 零 Bug 工程保障体系

### 7.1 当前代码审计发现的潜在 Bug 修复清单

1. **Bug-1（Prometheus 指标内存泄漏）**：`internal/metrics/metrics.go` 未在 CR 删除时清理时间序列 → 增加 Delete 钩子调用 `DeletePartialMatch`。
2. **Bug-2（`LastActiveTime` 状态一致性缺陷）**：`equalServiceStatus` 未比较 `LastActiveTime`，而 `updateServiceStatus` 每次 `Ready` 都刷新 `LastActiveTime = &now` → 仅在从非 `Ready` 迁移到 `Ready`（或超过 5 分钟节流窗口）时更新 `LastActiveTime`，并在 `equalServiceStatus` 中纳入比较（带节流避免高频写）。
3. **Bug-3（`RolloutChannel` 同步 HTTP 阻塞 Worker 池）**：`HTTPCoordinator` 串行阻塞长达 90s → 改为单步超时（5~10s）+ 阶段状态持久化 + `RequeueAfter` 驱动状态机，绝不阻塞 Worker。
4. **Bug-4（`ModelRoute` `FallbackServiceRef` 后端类型硬编码）**：`pkg/inferpack/gateway.go:88` 将 fallback 固定渲染为 `InferencePool`，当用户指向普通 Service 时失效 → 在 `ModelRouteSpec` 增加 `FallbackBackendKind` 或跟随主后端默认类型。
5. **Bug-5（`InferenceService` 停止/缩容时未清理 `InferenceObjective`、`ScaledObject`、`HTTPScaledObject`）**：`DesiredState: Stopped` 时应主动删除或置零所有托管扩缩容与 SLO 对象，防止 KEDA 误把 `Stopped` 服务重新拉起！

### 7.2 全链路质量保障机制

- **竞态检测全覆盖**：CI 中对全部单元测试与并发基准测试强制开启 `go test -race ./...`。
- **模糊测试（Go Native Fuzzing）**：对所有不可信用户输入解析函数（`ValidateInferenceService`、`ValidateModelRoute`、`validateStorageURI`、`shellQuote`、`rayLeaderScript`、`parseIntOrPercent`、`NextCronTransition`、`SyncBillingSegments`）编写 `Fuzz*` 用例，杜绝 panic 与边界溢出。
- **属性测试与状态机不变量校验**：验证 `SyncBillingSegments` 任意时序输入下 `sum(segments) + billingTotals == totalBilledSeconds`（永不丢秒、永不重复计费）；验证 `Compile()` 的纯函数确定性（同一输入调用 1000 次输出字节级完全一致）。
- **大规模压测回归（Scale Benchmark）**：扩展 `internal/controller/scale_bench_test.go` 与 `pkg/inferpack/scale_bench_test.go`，设定 CI 性能红线（单次 `Compile` < 20µs、零 `APIReader.List` 热路径调用、10,000 对象稳态内存 < 256MiB）。
- **版本升级兼容性测试**：新增从上一发布版本 CRD/CR 升级到当前版本的兼容性测试套件，确保不中断存量推理服务。

---

## 8. 分阶段实施路线图

| 阶段 | 核心交付物 | 关键验收指标 |
| --- | --- | --- |
| **Phase 1：安全止血、Bug 修复与文档对齐（1~2 周）** | 修复 5 处潜在 Bug（含指标防泄漏、`Stopped` 清理 KEDA、异步 Rollout）；修复 SSRF / `fetcherImage` 白名单 / Secret 授权标签 / Webhook Fail-Closed；同步更新全部 `docs/` 与自动化一致性检查脚本 | `govulncheck`/`gosec` 0 高危；`-race` 全绿；`make docs-check rbac-sync-check` 接入 CI |
| **Phase 2：解耦与历史清理（2 周）** | 抽象 `ModelSourceResolver` / `FlavorResolver` 可选插件；通用标签透传替代硬编码；清理 `kubeport` / `deleteLegacyLWS` / 旧版 `InstanceType` 兼容 / 死枚举 / CPU HPA 兜底；合并为 `inferpack.Compile` 统一管线 | 独立集群零外部 CRD 依赖正常运行；控制器核心代码精简 ≥35% |
| **Phase 3：万倍性能、资源与规模重构（3~4 周）** | 落地**共享多池 EPP**；落地**Pod 内存增量计数器**消除 `APIReader.List`；落地**幂等指纹门控**消除稳态写放大；淘汰热路径 `ToUnstructured` 反射；落地**水平分片多活**与大规模压测门禁 | 热路径读取 < 1µs；稳态 APIServer 写 QPS 降 99%+；每千服务控制面附带资源降 1000×；单集群压测稳定支撑 50,000~100,000 推理服务 |
