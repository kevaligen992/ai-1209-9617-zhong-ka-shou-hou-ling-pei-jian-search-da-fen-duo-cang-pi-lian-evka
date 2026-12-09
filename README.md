> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# truckpart_rank_norm

重卡售后零配件搜索打分多仓批量归一与稳态对齐引擎（Python 3.11 纯标准库实现）。

## Quick Start (Local Pure Python 3.11)

Zero third-party dependencies — run directly with Python 3.11 standard library:

```bash
# 1. Run full sub-second unit test suite
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src pytest -q

# 2. Probe CLI pipelines and benchmarks directly
PYTHONPATH=src python3 -m truckpart_rank_norm.cli demo
PYTHONPATH=src python3 -m truckpart_rank_norm.cli bench --items 400
PYTHONPATH=src python3 -m truckpart_rank_norm.cli fault-replay

# 2b. Reconcile withdraw/backfill incidents: adjudicate scope, link leaderboard/alerts/audit
PYTHONPATH=src python3 -m truckpart_rank_norm.cli reconcile --scenario mixed
PYTHONPATH=src python3 -m truckpart_rank_norm.cli reconcile --scenario local
PYTHONPATH=src python3 -m truckpart_rank_norm.cli reconcile --scenario wide

# 3. Start local stdlib HTTP API server
PYTHONPATH=src python3 -m truckpart_rank_norm.cli serve --host 0.0.0.0 --port 8000
```

## 核心能力

- **多仓搜索曝光摄取与未来时间窗拦截**：规范化重卡 OEM / 售后件号与区域中心仓标识，识别缺货补位槽并拦截越过截止时间戳的未来曝光记录。
- **补位槽零贡献掩码与大偏置稳健缩放**：对缺货槽、空槽与哨兵值执行严格零权重掩码；采用首值锚点平移二阶矩与方差下限保护，消除高基数特征消减误差与零方差除零风险。
- **多仓分片归约与单条/微批/合批严格等价**：基于规范化主键排序与高精度十进制/双倍尾数补偿累加，保障单条流式、微批切分、乱序到达与跨仓归约计算结果一致，并支持分片延迟撤回零残留漂移。
- **异常仓点击偏斜门控与规则版本隔离**：对异常高流量仓实施对数比阻尼抑制，防止单仓点击偏斜主导精排权重；对已回滚或过期规则版本执行跨模块状态隔离。
- **SQLite WAL 账本与乐观锁回滚**：基于 `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 实现规则版本变更、幂等请求去重、分片撤回及版本号原子回滚。
- **仓片撤补联动纠偏与范围裁定（reconciliation）**：复现延迟曝光分片撤回、乱序补传点击批与小步修正事故；以权威日志重算历史重核基准，量化权重/打分/榜单偏离，按波及仓数与漂移阈值裁定 `TARGETED_SHARD`/`DEPOT_REBUILD`/`FULL_REBASE` 三档范围并记录升级轨迹；经 WAL 账本执行幂等协同撤回与规范基准发布，贯通下游三端榜单（漂移在线/重核基准/纠偏后摘要一致）、分级预警与 SHA-256 哈希链审计台账，并用 `perf_counter`+`tracemalloc` 校验校核时长与峰值内存不越现网红线。

## 目录结构

- `src/truckpart_rank_norm/depot_sku_ingest/`：多仓曝光摄取、微批切分、补位标记与时间窗栅栏
- `src/truckpart_rank_norm/oem_pad_masker/`：特征提取、补位零贡献掩码与方差保护缩放
- `src/truckpart_rank_norm/spare_norm_reducer/`：跨仓统计量高精度归约、排列不变性与分片撤回
- `src/truckpart_rank_norm/rank_weight_accum/`：精排权重梯度累积、L2 裁剪与步长衰减
- `src/truckpart_rank_norm/stock_skew_fence/`：异常仓点击偏斜阻尼门控与陈旧规则版本栅栏
- `src/truckpart_rank_norm/catalog_wal_ckpt/`：SQLite WAL 规则账本、乐观锁提交与原子回滚
- `src/truckpart_rank_norm/sku_parity_probe/`：多模式等价性探针与 `tracemalloc` 内存线性度校验
- `src/truckpart_rank_norm/reconciliation/`：撤补事故检测、波及仓数范围裁定、协同纠偏执行、三端榜单比对、预警与哈希链审计/红线计量
- `src/truckpart_rank_norm/coordinator.py`、`http_api.py`、`cli.py`：端到端协调器、标准库 HTTP 服务与 CLI

## 快速运行

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m truckpart_rank_norm.cli demo
PYTHONPATH=src python3 -m truckpart_rank_norm.cli bench --items 400
PYTHONPATH=src python3 -m truckpart_rank_norm.cli fault-replay
PYTHONPATH=src python3 -m truckpart_rank_norm.cli reconcile --scenario mixed
PYTHONPATH=src python3 -m truckpart_rank_norm.cli serve --host 0.0.0.0 --port 8000
```

`reconcile` 默认运行 `mixed` 确定性事故（3 个波及仓 → `DEPOT_REBUILD`）；`--scenario local` 为单仓定点档（`TARGETED_SHARD`），`--scenario wide` 为六仓全盘档（`FULL_REBASE`）。报告中 `success=true` 表示三端榜单精确吻合、哈希审计链有效且时长/内存红线通过。HTTP 侧可用 `POST /api/v1/reconcile/incident` 触发，`GET /api/v1/reconcile/leaderboard|audit|alerts|runs` 读取联动产物。

## Optional Docker Compose Deployment

Single `app` service container (no external databases or message brokers; maps host `18376` -> `8000`):

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18376/healthz
docker compose down --remove-orphans -v
```
