# Azure Metric Stream

## 架构图

```mermaid
flowchart LR
    S["Storage 平台指标"] --> D["Platform Metrics Export DCR"] --> H["Event Hubs"]
    L["LB / Application Gateway 平台指标"] --> B["Metrics Batch API<br/>Batch collector 标准化"] --> H
    H --> E["可选路径一 · exporter<br/>消费事件并暴露 /metrics"] --> P["Prometheus 抓取<br/>Grafana 展示"]
    H -.-> F["可选路径二 · 未来<br/>HTTP push 转发组件"] -.-> T["目标 HTTP endpoint"]
    classDef future fill:#f3d9fa,stroke:#862e9c,stroke-dasharray:5 5
    class F,T future
```

**必选基础链路为 Event Hubs + Batch Container App；可选路径从 Event Hubs 之后分叉**：路径一是当前实现的 exporter + Prometheus 拉取，路径二是尚未实现的 HTTP endpoint push。Platform Metrics Export DCR 是 Storage 的上游输入方式，**不是**“可选路径一”；LB / Application Gateway 由 Batch API 独立采集。虚线仅为规划：当前程序没有 Event Hubs → HTTP 推送组件，DCR 也不能按此图直接向任意 HTTP endpoint 推送。部署时先完成必选基础链路，再按需部署路径一；路径二须另行设计推送目的地、认证、重试/幂等、限流、数据契约与持久化后才可部署。

## 消息与语义

每条指标记录是一个 JSON 对象，至少包含 `resourceId`、`metricName`、`unit`、`time`（带时区的 ISO 8601）、`timeGrain`、`dimension`（原始维度名值对象）和 `Average` / `Count` / `Maximum` / `Minimum` / `Total` 中一个或多个聚合值。一个 Event Hubs 消息可包含单个对象、对象数组，或多行以换行分隔的 JSON 对象（DCR 实际投递格式）；所有记录解析成功后才推进该消息的检查点。Batch 生成的记录额外携带 `schemaVersion: 1` 和 `queryWindow`；DCR 原始记录可以不含这两个字段。兼容官方 [Event Hubs 示例格式](https://learn.microsoft.com/en-us/azure/azure-monitor/data-collection/metrics-export-create#event-hubs)；真实记录的完整字段和维度仍须核对。

每个聚合映射为 `azure_platform_metric` **Gauge**，标签为 `resource_id`、`metric_name`、`aggregation`、`unit`、`time_grain` 和所有 `dimension_<规范化原名>`。`Total` 是该时间区间的值，**不是**累计 Counter，不能直接使用 `rate()`；`Count` 也按区间 Gauge 处理。标签名规范化碰撞、非法数值、缺字段会使事件失败且不会提交消费位点。按原始采样时间保留最新序列；同一序列的旧样本/重放不会覆盖新样本。过期序列自动删除，旧到达样本不会复活。`/metrics` 是最新值快照，**不保留补录的历史时间戳**；需要逐分钟历史和乱序回补时须另建 Remote Write 链路。

### 输入与输出样例

以下是**脱敏的示意数据，并非从现场消息直接复制**：字段结构、DCR 多行 JSON 的消息体形式和 `Transactions` 中展示的维度参考单账户试点；资源 ID、时间和数值为示例。Exporter 从 Event Hubs 读取一个消息的 body；此例的同一个 body 含两行独立 JSON 记录（不是包在数组内），每行对应一个指标及其采样时间、聚合值和原始维度。Batch 写入的同格式记录也走相同解析和映射路径。

```jsonl
{"resourceId":"/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<storage-account>","time":"2026-11-25T08:05:00Z","metricName":"Transactions","unit":"Count","timeGrain":"PT1M","dimension":{"ApiName":"GetBlobServiceProperties","Authentication":"OAuth","GeoType":"Primary","ResponseType":"Success","TransactionType":"user"},"Total":"1"}
{"resourceId":"/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<storage-account>","time":"2026-11-25T08:05:00Z","metricName":"Availability","unit":"Percent","timeGrain":"PT1M","dimension":{"ApiName":"GetBlobServiceProperties","Authentication":"OAuth","GeoType":"Primary"},"Average":"100"}
```

假设上述消息在 `08:06:00Z` 处理、此时请求 `/metrics`，当前 exporter 的 Prometheus text exposition 输出为（仅展示此消息产生的序列及 exporter 自身指标）：

```text
# HELP azure_platform_metric Latest Azure platform metric interval value.
# TYPE azure_platform_metric gauge
azure_platform_metric{aggregation="average",dimension_apiname="GetBlobServiceProperties",dimension_authentication="OAuth",dimension_geotype="Primary",metric_name="Availability",resource_id="/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<storage-account>",time_grain="PT1M",unit="Percent"} 100
azure_platform_metric{aggregation="total",dimension_apiname="GetBlobServiceProperties",dimension_authentication="OAuth",dimension_geotype="Primary",dimension_responsetype="Success",dimension_transactiontype="user",metric_name="Transactions",resource_id="/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<storage-account>",time_grain="PT1M",unit="Count"} 1
# HELP azure_metric_stream_series Current active metric series.
# TYPE azure_metric_stream_series gauge
azure_metric_stream_series 2
# HELP azure_metric_stream_last_event_timestamp_seconds Last accepted Event Hubs event.
# TYPE azure_metric_stream_last_event_timestamp_seconds gauge
azure_metric_stream_last_event_timestamp_seconds 1795593960.000
# HELP azure_metric_stream_healthy Consumer processing health.
# TYPE azure_metric_stream_healthy gauge
azure_metric_stream_healthy 1
```

`dimension` 的原始键名会转换为小写 `dimension_*` 标签；不同指标可有不同维度，一个输入记录中每个非空的聚合值各输出一条序列。Prometheus 样本**不附带原始 `time` 作为时间戳**，抓取时刻才是存储样本的时间；原始 `time` 用来选择每条序列的最新值，并在默认 900 秒无新原始样本后清理。`azure_metric_stream_last_event_timestamp_seconds` 则是消息的处理时间，不是业务指标采样时间。要查交易指标，用 `azure_platform_metric{metric_name="Transactions"}`；源无近期交易时 `/metrics` 不会保留已过期的交易序列，Prometheus 的历史数据仍可按时间范围查询。

## 构建和本地验证

```bash
cd azure-metric-stream
python3 -m unittest discover -s tests -v
docker build -f Dockerfile.exporter -t azure-metric-exporter:local .
docker build -f Dockerfile.batch -t azure-metric-batch:local .
```

无需 Azure 的端到端本地测试将合成的 DCR 格式事件与 Batch API 格式响应送入相同 `contract.samples` → `Store` → `/metrics` 路径；这**不代表**真实 Azure 链路验收。真实验收须在部署审批后核对两个来源的资源 ID、具体维度、聚合值和原始采集时间，并在 jump-server Prometheus 查询中核对标签、时间与缺口。

## 部署步骤

以下是**通用操作顺序，不是自动部署脚本**。Event Hubs 与 Batch Container App 为必选组件，部署和验收不依赖 exporter；exporter 是可选路径一，HTTP endpoint push 是待实现的可选路径二。Storage DCR 按获批准的 Storage 采集范围配置，属于上游输入，不属于这两条可选输出路径。

### 必选：Event Hubs + Batch Container App

1. **准备 Event Hubs 与网络。** 在选定区域预建 Event Hubs namespace / Hub 和用于 Batch 水位的私有 Blob 容器。Batch 的目标资源和请求区域必须匹配；规划 VNet、私有端点及 DNS，确保 Batch Container App 能访问 Hub、Blob 和 Metrics Batch API。对 Hub 吞吐/留存、容器与指标量估价，并确认可回滚的资源边界。此阶段不要求创建 exporter consumer group、检查点容器或 Prometheus 抓取入口。
2. **准备 Batch 最小权限身份。** 给 Batch 托管身份授予目标订阅的 `Monitoring Reader`、Hub 的 `Azure Event Hubs Data Sender` 与状态 Blob 容器的 `Storage Blob Data Contributor`。确认身份、私有网络和 DNS 可用；不要用仓库配置保存密钥或连接字符串。
3. **构建并部署 Batch Container App。** 先核对 LB / Application Gateway 目标资源的 `metricDefinitions`，依“Batch 采集器配置”为每个指标填写适用聚合、维度 wildcard / `top`、资源 ID、区域和**持久**状态 Blob。用 `Dockerfile.batch` 构建镜像并推送至经授权的镜像仓库，部署无 ingress 的单副本 Container App（`minReplicas=maxReplicas=1`，不可缩零）。首次只批准一个有样本的目标，核对 Batch 请求、水位、Hub 入站及实际事件中的 `resourceId`、指标、维度、聚合和原始时间；不以 exporter `/metrics` 作为此阶段的验收前提。针对 429/5xx、`top` 触顶、周期失败、发送失败和容器重启配置告警。未获批准的目标和已停止的网关不启动或采集。
4. **按采集范围接入 Storage DCR。** 需要 Storage 指标时，确保 DCR、Hub 与被采集 Storage 处于同一区域；为 DCR 托管身份授予目标 Hub 的 `Azure Event Hubs Data Sender`。创建 Platform Metrics Export DCR，选定支持的 Storage 指标 stream（全指标使用 `Microsoft.storage/storageaccounts:Metrics-Group-All`），指定同区域 Event Hubs 目的地；确认规则成功后**只关联一台获批准的 Storage Account**。观察 Hub 入站并核对实际事件的资源 ID、维度、聚合及原始时间，再依据样本基数与地区费率评估是否扩大关联。不要把 LB / Application Gateway 关联到此 DCR。

基础链路验收后记录实际费用、事件量、水位和告警结果；未获新范围/费用批准，不扩大采集。仅部署基础链路不会提供 Prometheus `/metrics` 或 Grafana 展示；Event Hubs 留存也不替代长期指标存储，须按后续消费计划配置留存并监控容量。

### 可选路径一：exporter → Prometheus → Grafana（已实现）

1. **准备独立消费资源与权限。** 在上述 Hub 中创建 exporter 专用 consumer group，另建私有 Blob 检查点容器，与 Batch 状态容器分开。给 exporter 托管身份授予 Hub 的 `Azure Event Hubs Data Receiver` 和检查点 Blob 容器的 `Storage Blob Data Contributor`；准备到 Hub、Blob 的网络/DNS，以及 Container Apps 私有入口与 Prometheus 抓取网络。
2. **构建并部署 exporter。** 用 `Dockerfile.exporter` 构建镜像并推送至经授权的镜像仓库，部署至**仅内网可达**的单副本 Container App（`minReplicas=maxReplicas=1`，不可缩零）。按下文“Exporter 配置”提供必填环境变量及托管身份，检查 `/health` 与 `/metrics`；只允许被授权的 Prometheus 抓取 `/metrics`，不开放无鉴权公网入口。配置 Hub 消费积压、应用健康和抓取离线告警。
3. **接入展示与验收。** 在可访问内网 endpoint 的 Prometheus 中新增 exporter `/metrics` 抓取任务，确认 `up == 1`、`azure_metric_stream_healthy == 1`，再检查 `azure_platform_metric` 的资源、指标及维度，并与 Hub 中的实际事件核对；稀疏流量时允许业务序列自然过期，不能以空图判定必然故障。用下文“Grafana 仪表盘”的模板渲染并部署到现有数据源，核对面板查询与真实样本，记录序列数、费用和告警结果。

### 可选路径二：Event Hubs → HTTP endpoint push（待实现）

当前仓库没有此推送组件，**暂无可执行的部署步骤**。该路径将在 Event Hubs 之后独立消费并推送到目标 HTTP endpoint，不依赖 exporter；实施前须明确推送目的地、认证、消费检查点、重试/幂等、限流、数据契约与持久化。不能通过修改 exporter 环境变量实现，也不能让 Storage DCR 直接向任意 HTTP endpoint 推送。

## Grafana 仪表盘（可选路径一）

`dashboard/dashboard.json` 是按指标语义分组的 Grafana 仪表盘模板：Storage、LB 与消费者健康共 15 个面板。Storage Account 和 Load Balancer 各有独立的资源选择器，支持多选；面板图例包含完整 `resource_id`，以区分同一指标的不同资源及维度。只有 Prometheus **已有样本**的资源才会进入选择器；这是展示行为，不会自动扩大 DCR 关联或 Batch 采集范围。无样本时面板保持空白，区间 `Total` 不使用 `rate()`。

业务面板的 `resource_id=~` 使用 PromQL **反引号原始字符串**承接 Grafana 的 `${变量:regex}`：选择器会将资源 ID 的连字符转义为 `\-`，双引号 PromQL 字符串把它当作无效转义并返回 `bad_data`；原始字符串保留反斜杠供正则解析，单选和多选都适用。修改变量表达式时不要换回双引号。

模板不存放实际资源 ID、Grafana 实例、数据源 UID 或凭据。部署时从项目的环境记录读取实际值，先读取线上仪表盘版本并确认无他人并发改动；渲染后的文件只作为本地临时部署工件，不提交仓库：

```bash
python3 dashboard/render.py \
  --uid "<existing-dashboard-uid>" \
  --datasource-uid "<prometheus-datasource-uid>" \
  --storage-resource "/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<account>" \
  --lb-resource "/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Network/loadBalancers/<lb>" \
  --version "<current-dashboard-version-plus-one>" \
  --output ./dashboard-rendered.json
az grafana dashboard update --subscription "<subscription-id>" -g "<grafana-resource-group>" \
  -n "<grafana-name>" --definition @dashboard-rendered.json --overwrite true
```

部署后重新读取仪表盘确认版本、资源选择器和查询，并删除临时渲染文件。更换环境只需传递不同的资源 ID / 数据源 UID；修改面板应先更新仓库模板和相关验证，再部署，避免线上配置与仓库漂移。

## 接口和配置

两个独立镜像共用 `contract.py`：PlatformTelemetry DCR 将受支持的资源指标导出至 Event Hubs；Batch 采集器按订阅、区域、资源类型拉取 LB / Application Gateway 指标，将响应转换为同一种 **DCR Event Hubs 指标事件格式**后发送到同一 Hub；exporter 用独立 consumer group 读取，暴露 Prometheus `/metrics`。本目录不含目标环境标识、访问凭据、订阅 ID 或部署结果。

如果要采集全指标，Storage 可选择 `Microsoft.storage/storageaccounts:Metrics-Group-All` 的 DCR stream；**LB 和 Application Gateway 不在 Platform Metrics Export DCR 支持清单**，它们的全指标采集仍走 Metrics Batch API，而非改为 DCR。Batch 的“全指标”指每个资源的 metricDefinitions 中所有指标名，逐指标使用支持的主聚合与所有可用维度；不意味着强制采集每项指标的全部非主要聚合。完整导出会放大 Event Hubs 吞吐、Prometheus 序列数和按样本计费，激活 DCR 关联/Batch 任务前须估算实际维度基数并评估预算及 `MAX_SERIES`。

### Batch 采集器配置

容器执行 `python3 batch_collector.py`。通过 `BATCH_CONFIG_JSON` 或 `BATCH_CONFIG_PATH` **二选一**提供配置（文件需自行挂载，不提交实际资源清单）：

```json
{
  "resources": [
    {
      "id": "/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Network/loadBalancers/<resource-name>",
      "region": "<region>"
    }
  ],
  "metricSpecs": [
    {
      "resourceType": "Microsoft.Network/loadBalancers",
      "metricNamespace": "Microsoft.Network/loadBalancers",
      "metricNames": ["<metric-name>"],
      "aggregation": "Average",
      "interval": "PT1M",
      "dimensions": ["<dimension-name>"],
      "filter": "<dimension-name> eq '*'",
      "top": 100
    }
  ],
  "eventHub": {
    "fullyQualifiedNamespace": "<namespace>.servicebus.windows.net",
    "name": "<hub-name>"
  },
  "stateBlob": {
    "accountName": "<storage-account>",
    "containerName": "<checkpoint-container>",
    "blobName": "batch/state.json"
  }
}
```

App Gateway 需另配 `Microsoft.Network/applicationGateways` 资源和对应 metricSpec。以目标资源 `metricDefinitions` 核对指标名、聚合和可用维度；每条 spec 仅支持一种聚合和 `PT1M`，维度须显式 wildcard 过滤，`top` 取 1–10000。**达到 `top` 即拒绝推进高水位**：缩小维度过滤器、按维度值拆分查询或调整经过验证的上限后再重放，不能把它当分页。按订阅/区域/类型每批至多 50 个 ID；写失败或 429/5xx 经重试仍失败时不推进高水位，重叠窗口重放在 exporter 端去重。

若同一类型的资源支持不同的指标（如全局 LB 与普通 LB），可在该指标的 `metricSpec` 中设置可选的 `resourceIds` 数组，仅查询 `resources` 中已列出的目标资源；不设置则查询该类型全部资源。全指标采集应根据每个资源的 metricDefinitions 为**每个指标**建立合适的 spec（主聚合、完整维度 wildcard 过滤与已验证 `top`）；不能把不同指标的维度集合混到一个请求，也不能将不支持某指标的资源加入该 spec。指标定义或资源清单变化时须重新核对并迁移高水位。

可选参数：`pollSeconds=60`、`initialLookbackSeconds=600`、`overlapSeconds=180`、`ingestLagSeconds=120`、`maxWindowSeconds=3600`、`httpTimeoutSeconds=30`、`httpMaxAttempts=5`。可选环境变量 `AZURE_CLIENT_ID` 指定用户分配身份、`LOG_LEVEL` 调整日志。Batch 身份须有被查询订阅的 `Monitoring Reader`、Event Hub 的 `Azure Event Hubs Data Sender`，以及检查点 Blob 容器的 `Storage Blob Data Contributor`；OAuth audience 为 Metrics Batch 专用地址。`stateBlob` 与 `statePath` 二选一：推荐前者以无 Azure Files 卷部署，需预建 Blob 容器、为容器应用配置到 Blob 的网络和私有 DNS 路径，并使用托管身份而非密钥；启动时创建空白检查点 Blob（如果尚不存在）并验证访问。每轮在 Blob 上获取 60 秒独占租约、每 20 秒续租，并在带租约和 ETag 条件的写入成功后推进水位；租约、鉴权、网络、发送或写入失败将使进程报错退出，由 Container Apps 重启，重复发送须依赖 exporter 去重。旧的 `statePath` 模式仍支持，但必须使用**持久单写入卷**。Batch Container App 配置 `minReplicas=maxReplicas=1`，不可缩零；额外副本不能同时持有 Blob 租约。资源/指标配置变更会触发高水位指纹校验失败，必须事先规划状态迁移/重放。告警包括容器重启、周期失败、`top` 触顶、限流、Event Hubs 发送失败与消费积压；轮询服务日志不能替代告警。

### Exporter 配置（可选路径一）

`EVENTHUB_NAMESPACE`（完整 `<namespace>.servicebus.windows.net`）、`EVENTHUB_NAME`、`EVENTHUB_CONSUMER_GROUP`（独立）、`CHECKPOINT_STORAGE_ACCOUNT`、`CHECKPOINT_CONTAINER` 为必填；可选 `PORT=8000`、`SERIES_TTL_SECONDS=900`、`MAX_SERIES=10000`。通过 `DefaultAzureCredential` 使用 Container App 托管身份；读取身份需要 Hub 范围 `Azure Event Hubs Data Receiver` 与检查点 Blob 容器范围 `Storage Blob Data Contributor`。检查点容器须先创建且允许该身份访问。认证与网络错误由 SDK 报错；处理失败时 `/health` 返回 503、`azure_metric_stream_healthy` 变 0，错误事件不提交 checkpoint。告警至少覆盖健康、`azure_metric_stream_last_event_timestamp_seconds` 与 Event Hubs 消费积压。

`azure_metric_stream_last_event_timestamp_seconds` 精确到毫秒，表示转换器最近**处理**事件的时间，不等于源指标原始采样时间；稀疏流量下不可单凭该指标告警业务中断。

**抓取必须只指向单副本：**Container App 设 `minReplicas=maxReplicas=1`，不可缩零；多个副本共享同一个负载均衡 `/metrics` 地址会随机得到不完整序列。使用私有入口、VNet 与受控 DNS/网络路径使 jump-server 可达；只允许该 Prometheus 抓取。不可将示例开放为不受限的公网入口。Azure 凭据由托管身份提供，不用 Event Hubs 连接字符串。

参考：[Platform Metrics Export](https://learn.microsoft.com/en-us/azure/azure-monitor/data-collection/metrics-export-create)、[支持资源与区域](https://learn.microsoft.com/en-us/azure/azure-monitor/data-collection/metrics-export-reference)、[Metrics Batch API](https://learn.microsoft.com/en-us/rest/api/monitor/metrics-batch/batch?view=rest-monitor-2023-10-01)。
