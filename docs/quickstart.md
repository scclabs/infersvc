# 快速入门

面向**集群管理员**与**推理服务用户**。以下步骤全部使用默认配置（单副本、不启用 Webhook、`topology.mode` 默认 `Auto`），按顺序执行即可完成一次「安装 → 创建服务 → 调用模型」的演练。

## 0. 前置条件

| 依赖 | 是否必需 | 说明 |
| --- | --- | --- |
| Kubernetes ≥ 1.28、Helm 3 | 是 | |
| GPU 节点与 device plugin | 是 | 节点需暴露 `nvidia.com/gpu` |
| Gateway API + Inference Extension | 对外路由时必需 | 缺失时跳过 `HTTPRoute` / `InferencePool`，不影响集群内直连 |
| ModelHub | 可选 | 不安装可用 `modelRef.pvcName` |
| Workspace `InstanceType` | 可选 | 使用 `spec.instanceTypeRef` 时需要 |
| LeaderWorkerSet / KEDA / cert-manager | 可选 | 分别对应多机拓扑、自动伸缩、准入 Webhook |

```bash
kubectl version
helm version --short
kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.allocatable.nvidia\.com/gpu}{"\n"}{end}'
```

## 1. 安装算子

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --version 0.3.3 \
  --namespace infersvc-system --create-namespace
```

默认行为：1 副本、关闭 Leader 选举与 Webhook、安装并保留 CRD。生产环境建议再加 `--set replicas=2 --set leaderElection=true`。上述默认值只对全新安装生效；对已有 release 执行同一命令会继承原有 values，需回到默认值时加 `--reset-values`。

验证：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
```

预期：Pod 为 `Running`；输出 5 个 CRD（`inferenceservices`、`lorabindings`、`rolloutchannels`、`modelroutes`、`tokenratelimitpolicies`）。

升级时替换 `--version` 并保留 `--reuse-values`；卸载时 CRD 默认保留：

```bash
helm upgrade infersvc oci://ghcr.io/scclabs/charts/infersvc --version 0.3.3 -n infersvc-system --reuse-values
helm uninstall infersvc -n infersvc-system
```

## 2. 准备模型

二选一，确认模型来源可用：

```bash
# A. 直接挂 PVC：确认 PVC 存在，根目录或 subPath 需是 vLLM 可识别的模型目录
kubectl get pvc -n default

# B. ModelHub：确认 ModelArtifact 与 ModelCache 就绪（未安装该 CRD 时命令报错属正常）
kubectl get modelartifacts,modelcaches -A
```

## 3. 创建第一个推理服务

未安装 ModelHub 的集群（多数测试集群如此）直接用 `pvcName`；把 `pvcName`/`subPath` 换成 §2 确认的值，已安装 ModelHub 才改用 `name`。

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: InferenceService
metadata:
  name: qwen3-32b
  namespace: default
spec:
  engine:
    image: vllm/vllm-openai:v0.9.2
  modelRef:
    # 二选一：未装 ModelHub 用 pvcName；已安装则改用 name
    pvcName: models-pvc
    subPath: Qwen3-32B
    # name: qwen3-32b-instruct-bf16
    # namespace: modelhub-public
  topology:
    replicas: 1
    tensorParallelSize: 2    # 单机 TP，与每节点 GPU 数一致；按模型调整
    resourcesPerWorker:
      gpus: 2
```

```bash
kubectl apply -f qwen3-32b.yaml
kubectl get isvc qwen3-32b -w
```

创建后 `status.phase` 先为空，调谐开始后变为 `Starting`，就绪后为 `Ready`；走 ModelHub 缓存时先经过 `WarmingCache`。枚举中的 `Pending` 当前不会被写入，不要等它。模型加载可能需要数分钟。查看详情与日志：

```bash
kubectl describe isvc qwen3-32b
kubectl logs -l app.kubernetes.io/name=qwen3-32b,infer.scclabs.dev/role=serving -c engine --tail=50
```

## 4. 调用模型

集群内直接访问（不依赖网关）：

```bash
kubectl port-forward svc/qwen3-32b 8000:8000
```

另开终端：

```bash
# served-model-name 默认为服务名
curl -s localhost:8000/v1/models | jq .
curl -s localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen3-32b","messages":[{"role":"user","content":"你好"}],"max_tokens":64}' | jq .
```

完成标志：`/v1/models` 返回 `qwen3-32b`，`/v1/chat/completions` 返回 `choices`。

## 5. 对外发布（可选，需要 Gateway）

`InferenceService` 已生成 `Service`；对外暴露逻辑模型名需再建 `ModelRoute`，由它编译为 `HTTPRoute`：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: ModelRoute
metadata:
  name: qwen3-32b-route
  namespace: default
spec:
  modelName: Qwen/Qwen3-32B
  gatewayRef:
    name: infersvc-ai-gateway      # 替换为你的 Gateway
    namespace: infer-system
  backends:
    - serviceRef:
        name: qwen3-32b
      weight: 100
```

```bash
kubectl get httproute -n default
kubectl get inferencepools.inference.networking.k8s.io -A
```

`HTTPRoute` 的 `status.parents` 为空表示尚未被 Gateway 接受；`ModelRoute` 显示 Ready 只代表对象已渲染。调用地址与 Host 由所选 Gateway 实现决定，请求中的 `model` 填 `spec.modelName`。鉴权与计费在网关侧完成，不在本算子内。

> 始终显式写 `gatewayRef`：`ModelRoute` 的缺省网关名是 `infersvc-ai-gateway`，而 `spec.rateLimit` 的缺省目标是名为 `default` 的网关，两者不一致。

## 6. 常用变更

样例均位于 [`config/samples/`](../config/samples/)：

| 目标 | 修改项 | 参考样例 |
| --- | --- | --- |
| 使用集群机型 | `spec.instanceTypeRef`（先 `kubectl get instancetypes` 选实际 flavor） | `infer_v1alpha1_inferenceservice_instancetyperef.yaml` |
| 自动伸缩 | `spec.autoscaling`（队列深度 / KV Cache 阈值） | [CRD 文档](./crd.md) |
| 停机省卡 | `spec.desiredState: Stopped` | — |
| 多机部署 | `spec.topology.mode: MultiNode` | `infer_v1alpha1_inferenceservice_multinode.yaml` |
| Prefill/Decode 分离 | `spec.topology.mode: Disaggregated` | `infer_v1alpha1_inferenceservice_disaggregated.yaml` |
| 灰度 / 兜底 | `ModelRoute.spec.backends[].weight`、`fallbackServiceRef` | `infer_v1alpha1_modelroute.yaml` |
| 多租户 LoRA | `poolMode: SharedMultiLoRA` + `LoRABinding` | `infer_v1alpha1_lorabinding.yaml` |
| 用户限速 | `TokenRateLimitPolicy` | `infer_v1alpha1_tokenratelimitpolicy.yaml` |

仅多机拓扑需要 LeaderWorkerSet（分离拓扑用普通 Deployment，不需要 LWS）；多机仅支持 vLLM（Ray），且 `tensorParallelSize × pipelineParallelSize = 组大小 × 每节点 GPU 数`。

## 7. 排障速查

| 现象 | 处理 |
| --- | --- |
| `Degraded` + `InstanceTypeUnavailable` | 检查 `spec.instanceTypeRef` 是否存在、Workspace API 是否安装 |
| `Degraded` + `ModelSourceUnavailable` | 检查 `modelRef.name` 对应的 `ModelArtifact`，或改用 `pvcName` |
| `WarmingCache` | 等待 `ModelCache` 就绪 |
| `CrossNamespaceDenied` | 在目标对象加 `infer.scclabs.dev/allow-cross-namespace: "true"` 或配置 `ReferenceGrant` |
| `Degraded` + `InvalidSpec` | 检查 `mountPath`/`subPath` 路径穿越、`gpuMemoryUtilization` 是否在 `(0,1]` |
| Pod Pending | 检查 GPU 可分配量、`nodeSelector`、污点与容忍 |

完整观测命令见 [operations.md](./operations.md)。

## 8. 清理

```bash
kubectl delete isvc qwen3-32b
kubectl delete mroute qwen3-32b-route 2>/dev/null
helm uninstall infersvc -n infersvc-system
kubectl get crd | grep infer.scclabs.dev   # CRD 仍保留，如需彻底删除再手动删
```

CRD 带 `helm.sh/resource-policy: keep`，`helm uninstall` 会跳过删除，同名同命名空间重装可直接安装。只有当 CRD 已存在却不是这个 release 装的（例如之前用 `kubectl apply -f config/crd/bases` 手工创建）时，重装才会报 `invalid ownership metadata`，此时加 `--set crds.install=false` 跳过 CRD；注意这样做升级时也不会更新 CRD schema，需手动 apply 对应版本。

## 参考

- [CRD 字段与样例](./crd.md)
- [架构与拓扑编译](./architecture.md)
- [部署参数](./deployment.md)
- [观测与运维](./operations.md)
