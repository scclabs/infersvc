# 开发与发布

## 目录结构

```text
cmd/main.go                    Manager 入口（5 个控制器、可选 Webhook 与健康检查）
api/v1alpha1/*_types.go        5 个 CRD Schema 与 common_types.go
internal/controller/           控制器调谐器、伴生资源同步、InstanceType 解析、LoRABinding Webhook 与 envtest
pkg/inferpack/                 无 I/O 编译器（拓扑、llm-d/EPP、探针、Gateway、KEDA、计费段、InstanceType）
config/                        Kustomize CRD、RBAC、Webhook 与 samples/ 清单
charts/infersvc/               Helm Chart（CRD 通过 hack/sync-helm-crd.sh 自动同步）
test/samples/                  envtest 样例校验测试
```

## 规则

- 严禁手工编辑生成物：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/infersvc/templates/crd.yaml`。
- 修改 `*_types.go` 或 RBAC/Webhook 注解后，运行 `make manifests generate`（会自动同步 Chart CRD）。
- 遵循 Kubernetes 日志规范：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

更多约束见 [`AGENTS.md`](../AGENTS.md)。

## 本地校验

```bash
make manifests generate fmt vet
make lint
make test                      # 单元测试与 envtest（纯单元测试可离线运行 go test ./pkg/inferpack/...）
make helm-lint helm-template
```

## 发布

推送 `v<major>.<minor>.<patch>` tag（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/infersvc:<version>`（`linux/amd64`、`linux/arm64`）与 `:latest`
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/infersvc:<version>`

推送 tag 时还会创建对应的 GitHub Release：变更说明按 PR 自动生成（与上一个 tag 比较），并附上 `dist/infersvc-<version>.tgz`。Release 只在 tag 触发时创建；在 `main` 上手动触发只发布镜像与 Chart，不生成 Release。已有同名 Release 时该步骤跳过，不覆盖手工补充的内容。
