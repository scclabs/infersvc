# infersvc

`infersvc` 是面向 Kubernetes 集群的分布式大模型推理与服务编排 Operator（API 组 `infer.scclabs.dev/v1alpha1`）。它基于 Gateway API / `llm-d`（Gateway API Inference Extension）与 `LeaderWorkerSet` 编排推理工作负载，向上对接 `ModelHub`（`modelhub.scclabs.dev/v1alpha1`）与 `Workspace`（`workspace.scclabs.dev/v1alpha1`）。

## 核心能力与 CRD

`infersvc` 由无 I/O 编译器 `pkg/inferpack` 与 `internal/controller` 组成，负责将推理 CRD 编译为工作负载、路由与策略对象，并支持 `spec.routing`/`rateLimit`/`loras` 伴生资源代管：

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceService` | `isvc` | Namespace | 推理模型池：编译为 `Deployment` / `LeaderWorkerSet`、`Service`、`InferencePool` + `EPP`、`KEDA ScaledObject` 与可选伴生资源 |
| `LoRABinding` | `lora` | Namespace | 将 `ModelHub` 中的 LoRA 适配器热挂载到 `SharedMultiLoRA` 基座 `InferenceService`，更新 Base LoRA ConfigMap 并注册 EPP |
| `RolloutChannel` | `rchan` | Namespace | 协调 RL 在线采样（`TrainTask` 与 `RLRollout` `InferenceService`）的排空、权重同步状态与 KV 刷新 |
| `ModelRoute` | `mroute` | Namespace | 暴露逻辑模型名，编译为 Gateway API `HTTPRoute`（支持多后端权重与 Fallback） |
| `TokenRateLimitPolicy` | `trlp` | Namespace | 声明按用户/等级的 RPM/TPM/并发流限速与 EPP 优先级映射，编译为策略 `ConfigMap` |

关键特性：
- **多拓扑编排**：支持 `SingleNode`、`MultiNode`（vLLM Ray + `LeaderWorkerSet`）、`Disaggregated`（Prefill + Decode 分离）与 `Auto` 自动推导。
- **ModelHub 与机型目录对接**：支持 `modelRef`（`ModelArtifact`/`ModelCache` 或直挂 `pvcName`）与集群级 `instanceTypeRef`（内存中展开并回写 `status.instanceType`）。
- **llm-d InferencePool 与 EPP**：自动渲染 `InferencePool` 与 Endpoint Picker（`EPP`），支持按引擎指标与 KV Cache 路由。
- **伴生资源与分段计费**：通过 `spec.routing`/`rateLimit`/`loras` 代管伴生 CR；`status.segments[]`（上限 64 段）与 `status.billingTotals` 累计保留被裁剪历史窗口的副本时长。

## 快速开始

使用 Helm 安装 `infersvc`（要求 Kubernetes 1.28+、Gateway API 与 Inference Extension；当前 Chart 版本 `0.3.3`）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --version 0.3.3 \
  --namespace infersvc-system --create-namespace
```

如需启用 `LoRABinding` ValidatingWebhook（需已安装 `cert-manager`），追加 `--set webhook.enabled=true`。

从安装到调用模型的完整演练见 [`docs/quickstart.md`](docs/quickstart.md)。验证安装并可创建推理服务样例（详见 [`config/samples/`](config/samples/)）：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
kubectl apply -f config/samples/infer_v1alpha1_inferenceservice.yaml
kubectl get isvc,lora,rchan,mroute,trlp -A
```

本地校验：

```bash
make manifests generate fmt vet && make test && make lint && make helm-lint
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从安装到调用模型的快速入门（集群管理员与用户通用） |
| [`docs/architecture.md`](docs/architecture.md) | 控制器架构、拓扑编译（MultiNode Ray / Disaggregated）、ModelHub、InstanceType、EPP 与计费段落 |
| [`docs/crd.md`](docs/crd.md) | 5 个 CRD YAML 示例、关键 `status` 字段、`LoRABindingValidator` Webhook 与伴生资源代管 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与升级、Chart/Manager 参数与本地开发部署 |
| [`docs/operations.md`](docs/operations.md) | 观测命令与常见状态排查 |
| [`docs/development.md`](docs/development.md) | 目录结构、开发红线、本地校验命令与 CI/CD 发布 |
| [`docs/recommended-features-plan.md`](docs/recommended-features-plan.md) | 常见生产功能（F1~F13）设计与实施方案 |
| [`docs/architecture-simplification-and-scale-plan.md`](docs/architecture-simplification-and-scale-plan.md) | 架构解耦、简化、一致性、性能规模与安全零缺陷实施方案 |

## 许可

Apache License 2.0，详见 [LICENSE](LICENSE)。
