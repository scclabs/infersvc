# 观测与运维

## 常用检查命令

```bash
kubectl get isvc,lora,rchan,mroute,trlp -A
kubectl get isvc <name> -o jsonpath='{.status}' | jq .
kubectl get inferencepools.inference.networking.k8s.io -A
kubectl get httproutes.gateway.networking.k8s.io -A
```

## 常见状态排查

| 现象 | 排查方向 |
| --- | --- |
| `phase=Degraded` 且 `InstanceTypeReady=False` | 检查 `spec.instanceTypeRef` 是否存在，或集群是否安装了 `workspace.scclabs.dev/v1alpha1` |
| `phase=Degraded` 且 `CacheReady=False`（`ModelSourceUnavailable`） | 检查 `modelRef.name` 对应的 `ModelArtifact` 是否存在，或集群是否安装了 `modelhub.scclabs.dev/v1alpha1`（也可改用 `modelRef.pvcName`） |
| `CrossNamespaceDenied`（任意 CRD） | 目标命名空间未授权跨命名空间引用：在目标对象添加 `infer.scclabs.dev/allow-cross-namespace: "true"` 或 `infer.scclabs.dev/allowed-namespaces`，或在目标命名空间配置 Gateway API `ReferenceGrant` |
| `phase=Degraded` 且 `Reason=InvalidSpec` | 检查 `mountPath`、`subPath`（禁止 `..` 路径穿越）、`gpuMemoryUtilization`（需在 `(0, 1]`）与 `extraArgs`（禁止控制字符或 `$(...)`） |
| `LoRABinding` 失败（`DuplicateExposedModelName`） | 目标基座上已有处于 `Active` 状态的同 `exposedModelName` 绑定，需使用唯一名称 |
| `phase=WarmingCache` | 检查对应 `ModelHub` `ModelCache` 是否已 `Ready` |
| `CompanionsReady=False` | 检查 `spec.routing`/`rateLimit`/`loras` 目标网关或制品配置 |
| `LoRABinding` 创建被 Webhook 拒绝 | 检查 `loraSpec.rank` 是否超出基座 `maxLoRARank`，或 `baseModelRef.ociDigest` 与基座 `activeModelDigest` 不一致 |
| EPP 日志持续输出 `vllm:kv_cache_usage_perc not found` | 检查引擎镜像是否过旧而不支持 `vllm:kv_cache_usage_perc`（参见 [`architecture.md`](architecture.md#epp-指标映射与引擎版本兼容性)） |
