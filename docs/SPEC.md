# 接口与数据契约规范

## 1. 核心领域数据结构

### 1.1 搜索曝光记录 (`DepotSearchImpression`)
- `depot_id: str`：区域中心仓编码（如 `"CN-JN-01"`, `"CN-WH-02"`）。
- `query_id: str`：检索请求流水号。
- `slot_idx: int`：排序展示槽位序号（`>= 0`）。
- `sku_code: str`：重卡零配件 OEM/替换件号（空串或 `"PAD_SLOT"` 视作补位槽）。
- `stock_qty: int`：当前仓可用库存量（`<= 0` 触发补位零掩码）。
- `is_padding: bool`：显式补位标记。
- `query_ts: int`：请求发生时间戳（Unix 秒）；若超过 `window_cutoff_ts`，进入未来时间窗拦截。
- `clicked: int`：点击标签（`0` 或 `1`）。
- `features: tuple[float, ...]`：五维原始特征 `(oem_fit_score, lead_time_hours, tonnage_match, inventory_depth, unit_price_log)`。

### 1.2 分片统计归约 (`DepotStatShard`)
- `shard_id: str`：分片唯一标识。
- `depot_id: str`：所属中心仓。
- `norm_version: int`：生成该分片时绑定的归一化规则版本。
- `valid_count: int`：参与有效统计的非补位样本数。
- `padded_count: int`：被掩码过滤的补位样本数。
- `anchor: tuple[str, ...]`：首条有效样本的十进制字符串锚点。
- `sum_delta: tuple[str, ...]`：相对锚点的一阶高精度偏移和。
- `sum_sq_delta: tuple[str, ...]`：相对锚点的二阶高精度偏移平方和。

### 1.3 规则账本快照 (`NormRuleSnapshot`)
- `norm_version: int`：规则版本递增号。
- `lock_rev: int`：乐观锁单调递增修订号。
- `active: bool`：是否为当前生效版本。
- `means: tuple[float, ...]`：各维特征全局均值。
- `variances: tuple[float, ...]`：各维特征全局方差（受 `variance_floor` 保护）。
- `weights: tuple[float, ...]`：精排线性权重向量。
- `step_index: int`：累计微批更新步数。

## 2. CLI 命令规范

- `python3 -m truckpart_rank_norm.cli demo`：运行多仓摄取、掩码、分片归约、权重更新、SQLite WAL 提交及回滚演示，输出 JSON 报告。
- `python3 -m truckpart_rank_norm.cli bench --items N`：构造 `N` 条多仓曝光数据，执行等价性检验与 `tracemalloc` 内存线性度探针，输出 JSON 指标。
- `python3 -m truckpart_rank_norm.cli fault-replay`：复现未来时间窗越界、大基数偏置、补位污染、并发乐观锁冲突、幂等重复提交、分片撤回及规则回滚拦截等故障场景。
- `python3 -m truckpart_rank_norm.cli reconcile [--scenario local|mixed|wide] [--items N] [--seed S] [--db-path PATH]`（别名 `reconciliation`/`correction`）：复现“延迟曝光分片撤回 + 乱序补传点击批 + 小步修正批”事故，执行波及仓数裁定、协同撤补纠偏、三端榜单比对、预警与哈希审计留证，并计量校核时长/峰值内存红线；全部收敛且红线通过时退出码 `0`，否则 `1`。
- `python3 -m truckpart_rank_norm.cli serve --host 0.0.0.0 --port 8000`：启动标准库 `ThreadingHTTPServer`。

### 2.1 纠偏范围裁定档位 (`ScopeDecision.scope`)

- `TARGETED_SHARD`（仓片级定点纠偏）：受扰仓数 ≤ `reconcile_local_depot_limit`（默认 2），且权重/单槽分差位于定点容差内、台账摘要可复现；仅对受扰仓片执行撤回与补传归并，一次性收敛。
- `DEPOT_REBUILD`（波及仓整仓重核）：受扰仓数 ≤ `reconcile_wide_depot_limit`（默认 4）且漂移处于整仓区间；对波及仓按权威修正日志整仓重建规范分片，未波及仓复用账本已验证分片。
- `FULL_REBASE`（全盘历史重核基准复位）：受扰仓数超过整仓阈值，或权重/分差越过 `reconcile_full_*` 红线，或审计台账不可复现；按权威日志全量规范重算统计/权重/榜单并发布新检查点，旧版本与旧分片隔离留证。

裁定结论、权衡理由、升级轨迹（`escalation_history`）、重放记录数与成本估算均写入 `ScopeDecision` 与审计链。

## 3. HTTP API 端点规范

- `GET /healthz`：健康检查，返回 `200` 与 `{"status": "ok", ...}`。
- `GET /routes`：列出所有已注册路由及 HTTP 方法。
- `POST /api/v1/batches/score`：提交多仓检索曝光微批，执行掩码、归约、偏斜阻尼与排序打分。
- `POST /api/v1/ledger/commit`：提交规范化统计与权重更新，校验 `expected_lock_rev` 与 `idempotency_key`。
- `POST /api/v1/ledger/rollback`：回滚至历史 `target_version`，隔离陈旧分片与累积缓存。
- `GET /api/v1/ledger/state`：查询当前活跃规则版本、`lock_rev` 与已登记分片。
- `GET /api/v1/probe/parity`：执行即席多模式一致性校验证明并返回误差摘要。
- `POST /api/v1/reconcile/incident`：在当前协调器上构造确定性撤补事故（body：`{"scenario":"local|mixed|wide","items":72,"seed":20261209,"run_id"?}`），执行完整裁定与联动纠偏，返回 `ReconciliationReport` 全量 JSON。
- `GET /api/v1/reconcile/runs`：列出已持久化的纠偏运行证据（`run_id`/`scenario_id`/`scope`/`report_digest`）。
- `GET /api/v1/reconcile/audit?run_id=`：按序号返回哈希链审计事件（缺省返回全部）。
- `GET /api/v1/reconcile/alerts?run_id=`：返回联动预警记录（`SHARD_WITHDRAWN`、`OUT_OF_ORDER_BACKFILL`、`SMALL_STEP_PATCH_CONSOLIDATED`、`RANK_WEIGHT_DRIFT`、`LEADERBOARD_RANK_DRIFT`、`AUDIT_LEDGER_UNREPRODUCIBLE`、`SCOPE_*`、`REDLINE_BREACH` 等）。
- `GET /api/v1/reconcile/leaderboard?run_id=`：返回该次运行的三端榜单（漂移在线 / 历史重核基准 / 纠偏后）与逐行 `online_rank`、`canonical_score`、`reconciled_score`。
- 未知路径统一返回 `404` JSON 错误体 `{"error": "not_found", "path": ...}`。

### 3.1 纠偏报告关键不变量

- `leaderboard.reconciled_digest == leaderboard.canonical_digest`、`max_reconciled_score_diff <= reconcile_parity_tolerance`、`reconciled_rank_inversions == 0` 时，`convergence_passed` 与 `multi_end_consistent` 为 `true`。
- `audit_chain_valid` 由 SQLite 中 `audit_events` 行重算 `prev_digest → event_digest` 哈希链得到；每次运行的完整报告以 `report_digest` 存入 `reconcile_runs`，相同 `run_id` 重放返回 `replayed=true` 且不重复写审计/预警。
- `redlines` 记录校核窗口实测 `duration_ms` 与 `peak_bytes`（`tracemalloc`），并与 `reconcile_max_duration_ms`（默认 8000）、`reconcile_max_peak_bytes`（默认 256 MiB）比较；越线时 `redlines_passed=false`、`success=false` 并产生 `REDLINE_BREACH` 严重预警，但纠偏仍完成且收敛。
- 纠偏发布后，规范分片（`recon-baseline-<v>-<depot>`）为 `APPLIED`，被撤回分片为 `RETRACTED`，事故期旧分片标记为 `SUPERSEDED`；新规则版本的 `snapshot_digest`/`state_digest`/`shard_digest` 按新版本重算，台账可精确复现。
