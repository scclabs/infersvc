# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.28+ | — |
| Gateway API | `gateway.networking.k8s.io/v1`（`HTTPRoute`） | `ModelRoute` 跳过 `HTTPRoute` 应用（`GatewayAPIAbsent`） |
| Gateway API Inference Extension | `inference.networking.k8s.io/v1`（`InferencePool`） | `InferenceService` 跳过 `InferencePool`（`InferencePoolReady=True / InferencePoolCRDAbsent`）并直接就绪 EPP Service |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `MultiNode` 拓扑无法创建 `LWS` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 配置 `spec.autoscaling` 时需要 |
| ModelHub | 可选，`modelhub.scclabs.dev/v1alpha1`（`ModelArtifact` / `ModelCache`） | 可改用 `modelRef.pvcName` 直接挂载 PVC |
| Workspace | 可选，`workspace.scclabs.dev/v1alpha1`（`InstanceType`） | 配置 `spec.instanceTypeRef` 时需要；未安装时进入 `Degraded` |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 用于签发 `LoRABinding` ValidatingWebhook 证书 |

## Helm 安装与升级

Chart 位于 [`charts/infersvc/`](../charts/infersvc/)，发布到 `oci://ghcr.io/scclabs/charts/infersvc`：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --version 0.3.3 \
  --namespace infersvc-system --create-namespace
```

如需启用 `LoRABinding` 准入校验 Webhook（需集群已安装 `cert-manager`）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --version 0.3.3 \
  --namespace infersvc-system --create-namespace \
  --set webhook.enabled=true
```

验证安装：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
kubectl get isvc,lora,rchan,mroute,trlp -A
```

## Chart 与 Manager 参数

[`charts/infersvc/values.yaml`](../charts/infersvc/values.yaml) 参数：

| Chart 参数 | 默认 | 说明 |
| --- | --- | --- |
| `image.repository` / `tag` | `ghcr.io/scclabs/infersvc` / Chart `appVersion` | 镜像地址与标签 |
| `replicas` | `1` | 控制器副本数 |
| `leaderElection` | `false` | 多副本部署建议开启 |
| `extraArgs` | `[]` | 追加到 manager 容器的启动参数 |
| `crds.install` / `crds.keep` | `true` / `true` | 安装与卸载时保留 CRD |
| `webhook.enabled` / `failurePolicy` | `false` / `Fail` | 启用全部 5 个 CRD 的准入 Webhook（含 `InferenceService` Defaulter） |
| `epp.defaultMode` / `epp.shared.enabled` | `Dedicated` / `false` | 支持 `Dedicated`（单池独立 EPP）、`Shared`（共享多池 HA EPP，大幅降低控制面资源）或 `Disabled` |
| `sharding.shardID` / `totalShards` | `0` / `1` | 一致性哈希水平分片多活配置，支持万级以上规模 |
| `integrations.{modelhub,workspace,keda,lws,gateway}.enabled` | `true` | 按需裁剪外部平台 RBAC 权限，支持零外部依赖部署 |
| `security.{allowedFetcherImagePrefixes,allowedEPPImagePrefixes,allowedPrometheusHosts}` | `[]` | 准入级镜像前缀与 Prometheus Host 白名单，防窃密与 SSRF |
| `prometheusAddress` | `http://prometheus-operated.monitoring.svc:9090` | KEDA 默认 Prometheus 地址 |
| `metrics.enabled` / `monitoring.serviceMonitor.enabled` | `true` / `false` | 暴露 `/metrics` 与可选 Prometheus Operator `ServiceMonitor` |
| `disableLegacyLWSCleanup` | `true` | 跳过旧版同名 LWS 直连 APIServer 查询 |
| `rbac.create` | `true` | 创建 ClusterRole / ClusterRoleBinding |
| `serviceAccount.create` / `name` | `true` / `""` | ServiceAccount 配置 |
| `resources` | 50m/128Mi 请求，500m/512Mi 限制 | 资源配额 |
| `imagePullSecrets` / `nodeSelector` / `tolerations` / `affinity` / `podAnnotations` / `podLabels` | 空 | Pod 调度与元数据 |

Manager CLI 参数（[`cmd/main.go`](../cmd/main.go)）：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | Metrics 监听地址，`0` 表示关闭 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` |
| `--leader-elect` | `false` | 启用 Leader 选举（ID: `infer.scclabs.dev`） |
| `--enable-http2` | `false` | 为 Metrics 服务启用 HTTP/2 |
| `--enable-webhooks` | `false` | 启用全部 5 个 CRD 的准入 Webhook（端口 9443） |
| `--default-epp-mode` | `Dedicated` | 默认 EPP 模式：`Dedicated`、`Shared` 或 `Disabled` |
| `--shared-epp-service` | `infersvc-system/infersvc-shared-epp` | `Shared` 模式下共享 EPP Service 的 `namespace/name` |
| `--shard-id` / `--total-shards` | `0` / `1` | 水平分片索引与总分片数 |
| `--prometheus-address` | `http://prometheus-operated.monitoring.svc:9090` | KEDA 默认 Prometheus 服务器地址 |
| `--enable-rollout-http-control` | `false` | 启用 `RolloutChannel` 异步 HTTP 引擎控制接口 |
| `--disable-legacy-lws-cleanup` | `false` | 跳过旧版同名 LWS 的直连 APIServer 清理查询 |
| `--allowed-fetcher-image-prefixes` / `--allowed-epp-image-prefixes` / `--allowed-prometheus-hosts` | 空 | 准入安全白名单（逗号分隔） |
| `--kube-api-qps` | `100` | Kubernetes API 客户端持续 QPS 上限 |
| `--kube-api-burst` | `200` | Kubernetes API 客户端突发请求上限 |
| `--max-concurrent-reconciles` | `8` | 每个控制器的最大并发调谐 Worker 数 |

## 本地开发部署

```bash
make install          # 安装 CRD 到当前 kubeconfig 集群
make run              # 本机运行 manager
make uninstall        # 卸载 CRD
```
