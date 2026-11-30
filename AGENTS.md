# infersvc — 开发与 Agent 指南

`infersvc` 是面向 Kubernetes 集群的分布式大模型推理与服务编排算子（API Group：`infer.scclabs.dev/v1alpha1`），覆盖 `InferenceService`、`ModelRoute`、`RolloutChannel`、`LoraBinding` 与 `TokenRateLimitPolicy`。

## 项目结构

```
cmd/main.go                    Manager 入口（注册 5 类控制器与健康检查）
api/v1alpha1/                  CRD Schema（common、inferenceservice、modelroute、rolloutchannel、lorabinding、tokenratelimitpolicy）与 zz_generated.*
internal/controller/           5 类控制器实现、公共辅助函数（helpers.go）及集成单测
config/                        Kustomize CRD、RBAC 与示例清单
charts/infersvc/               Helm Chart（支持默认 Release 命名空间部署，image tag 跟随 appVersion）
hack/sync-helm-crd.sh          make manifests 时自动同步 CRD 到 charts/infersvc/templates/crd.yaml
```

## 核心开发规则

- **严禁直接修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*`。修改 `*_types.go` 或标记后执行 `make manifests generate`（自动同步 Chart CRD）。
- **保持与上游协议契约一致**：多机拓扑编排对齐 `LeaderWorkerSet`（`leaderworkerset.x-k8s.io`），路由与推理扩展对齐 Kubernetes Gateway API / `llm-d` EPP / Envoy AI Gateway，计费字段对齐 `metering`（`metering.scclabs.dev`）。
- **伴生资源归算子所有**：`InferenceService.spec.routing`/`rateLimit`/`loras` 声明的 `ModelRoute`、`TokenRateLimitPolicy`、`LoRABinding` 由本算子创建并以控制器 OwnerReference 持有；清理时只删除自己控制的对象，并保留旧版平台投影对象的接管与标签清理逻辑（见 `internal/controller/companions.go`）。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。
- **`instanceTypeRef` 只读集群级 flavor**：`InferenceService` 通过 `spec.instanceTypeRef` 读取 `workspace.scclabs.dev/v1alpha1` 的 cluster-scoped `InstanceType`，仅在内存中展开 worker resources/`spec.scheduling`/shmRatio 并以 `status.instanceType` 回写；不得改写用户 spec，缺失 flavor 或未安装 workspace API 时以 `InstanceTypeUnavailable` 降级且不渲染工作负载。新增调度或资源字段时必须同步 `pkg/inferpack/instancetype.go`。

## 常用校验命令

```bash
make manifests generate fmt vet  # 生成 CRD/DeepCopy 并格式化检查
make lint                        # 运行 golangci-lint
make test                        # 运行单元测试与 envtest 集成测试
make helm-lint helm-template     # 校验并渲染 Helm Chart
```

## 发布工作流

推送 `v<major>.<minor>.<patch>` 标签将触发 `.github/workflows/release.yml` 构建并推送多架构容器镜像 `ghcr.io/scclabs/infersvc:<version>`（含无 `v` 与带 `v` 标签）及 OCI Helm Chart `oci://ghcr.io/scclabs/charts/infersvc:<version>`。
