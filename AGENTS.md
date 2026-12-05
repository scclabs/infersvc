# AGENTS.md — infersvc 开发红线

完整架构、CRD 字段、部署与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 硬性规则

- **禁止手工编辑生成物**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/infersvc/templates/crd.yaml`。修改 `*_types.go` 或标记后执行 `make manifests generate`（自动同步 Chart CRD）。
- **保持与上游协议契约一致**：多机拓扑对齐 `LeaderWorkerSet`（`leaderworkerset.x-k8s.io`），路由与推理扩展对齐 Gateway API / `llm-d` EPP，计费字段对齐 `metering`（`metering.scclabs.dev`）。
- **伴生资源归算子所有**：`InferenceService.spec.routing`/`rateLimit`/`loras` 声明的伴生对象由本算子创建并以控制器 OwnerReference 持有；清理时仅删除自己控制的对象，并保留旧版平台投影对象的接管逻辑（`internal/controller/companions.go`）。
- **`instanceTypeRef` 只读集群级 flavor**：仅在内存中展开并回写 `status.instanceType`，不得改写用户 `spec`；缺失或未安装 workspace API 时以 `InstanceTypeUnavailable` 降级且不渲染工作负载。
- **日志规范**：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

## 校验命令

```bash
make manifests generate fmt vet
make lint
make test                      # 或离线运行 go test ./...
make helm-lint helm-template
```
