Context read: agent-context/AGENT_INDEX.md, agent-context/conventions.md, agent-context/domains/executor-pipeline.md, agent-context/domains/retry.md, agent-context/api-conventions.md, agent-context/error-handling.md, agent-context/testing.md, agent-context/architecture.md, agent-context/glossary.md, agent-context/infrastructure.md

# 公平 Bulkhead 排队（新调用 vs 重试）

## Context

现在重试退避时会先释放 bulkhead 槽（`_executor.py` 两个执行器的 retry 分支），睡醒后再 `acquire()` 挤回队列。多个重试在同一时刻醒来时，会与尚未执行的新调用争抢同一个非公平的锁/信号量；连续多轮旧重试可能让新调用一直等到 `max_wait` 超时（`BulkheadFullError`）。同时，现有实现是在睡眠**之前**就从 retry budget 取走令牌，于是“拿到预算但没拿回槽位”也算消耗了一次预算，与“真正开始一轮重试才消耗预算”的语义不符。

目标：新增可选的公平排队策略，让新调用与待继续的重试在并发饱和时都有可验证的前进机会（组内 FIFO），并让公平模式下重试预算只在成功重获槽位后才消耗；默认（不开启公平）时同步/异步行为完全不变。

## 已确认的决策（用户选择）

1. 两组之间采用**严格 1:1 交替**授予；组内 FIFO。
2. `BulkheadConfig(fair=True)` 且 `max_wait <= 0` 时在 `__post_init__` 抛 `ValueError("fair requires max_wait > 0")`。

## 设计

### 1. `BulkheadConfig`（`src/pyresilience/_types.py`）

- 新增字段 `fair: bool = False`。
- `__post_init__` 增加上述校验；默认值不变，属于加法式 API。
- docstring 说明：`fair` 仅在允许等待时有效，新调用与重试按 1:1 交替入队，组内 FIFO。

### 2. `_bulkhead.py`：公平实现（不新增文件）

保持 `Bulkhead` / `AsyncBulkhead` 类名与构造签名不变，`acquire` 增加带默认值的关键字参数 `kind: Literal["call", "retry"] = "call"`。**非公平分支代码原样保留**（`fair=False` 时 `kind` 完全被忽略），保证既有行为不变。

公平状态（每个 bulkhead 实例）：

- `_in_use: int`、`_last_grant: str`（初始 `"retry"`，使两组都有等待者时第一轮优先给新调用）、
- `_callers: deque[_Waiter]`、`_retries: deque[_Waiter]`。
- `_Waiter`（`__slots__`）：`threading.Event` + `granted: bool`（同步）；异步用 `_AsyncWaiter`：`asyncio.Future[bool]` + `granted: bool`。

同步 `acquire(kind)`：

1. 持锁：若两组队列都空且 `_in_use < max_concurrent`，直接 `_in_use += 1` 返回 `True`。
2. 否则建 waiter 入对应 deque，立刻在锁内调用 `_grant_next()`（可能同步授予）。
3. 锁外 `event.wait(max_wait)`；超时后重新持锁：`granted` 为真则返回 `True`（授予与超时竞争、名额已到手），否则从 deque 移除并返回 `False`。

同步 `release()`：持锁 `_in_use -= 1` 后 `_grant_next()`。

`_grant_next()`（持锁调用）：只要 `_in_use < max_concurrent` 且仍有等待者，就按下列规则取一个 waiter：两组都非空时选“上次未授予”的组（严格 1:1 交替）；只有一组非空则选它；pop 后若无 grant 标记则 `_in_use += 1`、置 `granted`、`event.set()`（异步为 `fut.set_result(True)`）。

异步 `acquire(kind)`：

- 沿用现有“事件循环变化即重建状态”的思路：为公平模式维护 `_fair_state`（`loop_id`、`in_use`、两个 deque、`last_grant`），事件循环变化时丢弃旧状态并重建（旧等待者的 loop 已关闭）。
- 入队后立即 `_grant_next(state)`；若已授予直接返回 `True`。
- `try: return await asyncio.wait_for(fut, timeout=max_wait)`；`except asyncio.CancelledError`：若 `granted` 为真说明名额已计入但结果没能交付，`in_use -= 1` 并 `_grant_next` 后重新抛出；否则从 deque 移除后重新抛出。`except asyncio.TimeoutError`：移除后返回 `False`；防御性地若 `granted` 为真则返回 `True`。
- `release()` 同步执行 `in_use -= 1` + `_grant_next`（`set_result` 无需 await）。
- `_grant_next` 跳过 `fut.done()` 的陈旧 waiter（被取消但尚未从 deque 移除），避免向已取消的 future 授予名额。

新增只读属性 `waiting`、`waiting_calls`、`waiting_retries` 便于测试构造确定性的队列状态；不进入公共 `__all__`。

关键实现约定：
- `acquire(kind="call", timeout: Optional[float] = None)`：`timeout` 是**相对秒数**（执行器传入“剩余截止时间”）；公平模式实际等待 `max_wait if timeout is None else min(max_wait, max(0.0, timeout))`，非公平模式忽略多余参数。等待上限 <= 0 时不阻塞，直接走 `_withdraw`。
- 异步 waiter 记录自己所属的 fair state；事件循环变化重建 state 时，旧 waiter 的 `_withdraw` 只操作旧 state，不污染新 state。
- `release()` 在公平模式下做 `_in_use = max(0, _in_use - 1)`；异步无 state 时（尚未 acquire）为 no-op，与现有 `AsyncBulkhead.release` 一致。
- `_grant_next` 以 `last_grant` 初始化 `"retry"`（首个平局授予新调用），之后每授予一组就翻转。

### 3. 执行器重试顺序（`src/pyresilience/_executor.py`，sync/async 镜像）

- `__slots__` 增加 `_bulkhead_fair`，`__init__` 设 `bool(config.bulkhead is not None and config.bulkhead.fair)`。
- 首次获取保持 `bulkhead.acquire()`（默认 `kind="call"`）。
- 重试后的重新获取改为 `bulkhead.acquire("retry")`（非公平时 `kind` 被忽略，行为不变）。
- **公平模式**下异常分支与 `retry_on_result` 分支的顺序改为：
  1. 计算 `delay`；
  2. 截止时间检查（此时尚未取预算，**不再需要 `refund()`**）；
  3. 发 `RETRY`；
  4. 释放槽位（公平模式总是释放，即使 `delay == 0`，否则零延迟重试会长期霸占槽位；`delay > 0` 才真正 `sleep`）→ `acquire("retry", timeout=剩余截止时间)`，失败时若截止时间已过则 `_on_total_timeout`，否则 `raise BulkheadFullError(...) from exc`（不消耗预算）；
  5. 若截止时间已过：走 `_on_total_timeout`（与循环顶部现有行为一致）；
  6. 取 retry budget（此时才消耗）；为空时按现有语义处理（异常分支：`RETRY_EXHAUSTED` + fallback 或 `raise`；结果分支：`RETRY_EXHAUSTED` 并返回最新结果）；
  7. `continue`。
- **不做抽取重构**：预算拒绝片段在公平分支内联复制一份。抽成方法会把 `except` 块里的裸 `raise` 变成 `raise exc`，改变 traceback；非公平路径因此逐字不动。结果分支的拒绝处理同样内联。
- **关键陷阱**：非公平路径必须保持“先取预算、后算 delay”的顺序——`_resolve_delay` 会调用用户的 `delay_func`，而 `tests/test_retry_budget.py` 断言预算耗尽时 `delay_count` 不再增长。因此公平分支单独计算 `delay`，非公平分支原样保留。
- **非公平模式**：现有“取预算 → 计算 delay → 截止检查（含 refund）→ 发事件 → 释放/睡眠/重获”的顺序完全保留。

### 4. 测试（新增 `tests/test_bulkhead_fair.py`）

按 `agent-context/testing.md`：无 mock，局部 helper，`Test<Concept><Mode>` 命名，同步/异步成对覆盖。

- 配置：`fair=True, max_wait=0` 抛 `ValueError`；`fair=False` 默认值不变。
- 直接 Bulkhead（sync + async）：
  - 两组都非空时严格 1:1 交替；组内 FIFO。
  - 反饥饿：先排入 N 个重试、再排入新调用，新调用在最多一次其他组授予后即得到名额。
  - 同步超时移除：`max_wait` 到期返回 `False`，不产生幽灵授予，`in_use` 不为负，后续调用可获取。
  - 异步取消/超时移除：取消等待任务后从队列移除、名额账目正确、下一个等待者获得名额。
  - 有等待者时不越过队列直接占槽。
  - 公平模式 `max_concurrent=2` 时两组并发推进、各自 FIFO。
  - 非公平模式（默认）回归：`tests/test_bulkhead.py`、`tests/test_combined.py` 全部无需修改即通过。
  - 异步跨事件循环重建（沿用现有 loop 安全模式）。
  - `fair=False` 时 `acquire("retry")` 与 `acquire()` 等价。
- 执行器集成（sync + async）：
  - 重试退避期间新调用能进入并完成（记录完成顺序，证明前进）。
  - 公平模式重试无法重获槽位 → `BulkheadFullError` 且 retry budget `available` 不变。
  - 公平模式重试成功 → budget `available` 减少 1。
  - 非公平模式预算消耗次数与现有测试（`tests/test_retry_budget.py`、`tests/test_timeout_deadline_edges.py`）保持通过。

### 5. 文档与 agent-context

- `docs/core/bulkhead.md`：`fair` 配置、1:1 交替与 FIFO、反饥饿保证、超时/取消即出队、重试退避不占槽。
- `docs/api.md`：`BulkheadConfig` 表新增 `fair` 行。
- `docs/core/retry.md`、`docs/core/timelimiter.md`：补充公平模式下“重获槽位后才取预算”的顺序与截止时间交互。
- `CHANGELOG.md` 新增 `## [Unreleased]`（Added/Changed）；`docs/changelog.md` 同步。
- agent-context **仅改 `<!-- agent-updatable -->` 段**：
  - `api-conventions.md` 的 “New config fields” 表加 `BulkheadConfig.fair`。
  - `error-handling.md` 的 Config Validation 表加 `fair requires max_wait > 0`。
  - `glossary.md` 加 “Fair queueing” 术语。
  - `domains/executor-pipeline.md` 的 Key Services 表更新 bulkhead 行、Executor internals 表补充公平模式预算顺序。
  - `domains/retry.md` 的 Key Services 表补一句公平模式预算顺序（State Model 等未标记段落默认 human-owned，**不改**，在总结中作为待人工确认项提出）。
  - `testing.md` 的 Test Inventory 补新测试文件。

版本号：`infrastructure.md` 规定未经明确批准不得改 `pyproject.toml`，因此**不提升版本**，CHANGELOG 放在 `[Unreleased]`；在总结中提示发布时需同时更新 `pyproject.toml` 与 `__init__.py`。

## Verification

```bash
python -m pytest -q tests/test_bulkhead_fair.py tests/test_bulkhead.py tests/test_combined.py tests/test_retry_budget.py tests/test_timeout_deadline_edges.py
python -m pytest -q                      # 全量
python -m ruff check src/ tests/
python -m ruff format --check src/ tests/
python -m mypy src/pyresilience
python -m pytest -q --cov=pyresilience --cov-branch --cov-report=term-missing --cov-fail-under=95
```

非平凡热路径改动，另跑 `python benchmarks/bench_overhead.py` 确认无回退（可选，受环境限制时说明）。

## 已验证的原型

- 同步：`max_concurrent=1`，先排 5 个 retry 再排 1 个新调用，授予顺序为 `call, retry, retry, ...`（新调用最多等一次其他组授予），队列清空、`in_use` 归零。
- 异步：3 个 retry（取消其中 1 个）+ 1 个新调用，取消者立即出队且不泄漏名额，`in_use` 归零，授予序列 `retry, call, retry`，符合 1:1 交替 + FIFO。
- `asyncio.wait_for(fut, t)` 在结果与超时竞争时抛 `TimeoutError` 且 `fut.cancelled()` 为真，因此 `except` 分支只能按“未交付”处理；`granted` 标志保证授予但未交付时退还名额。

## 明确不做

- 不改变默认（`fair=False`）的同步/异步行为、事件、异常与预算顺序。
- 不改流水线顺序；不改公共 `__all__`（`BulkheadConfig` 已导出，仅加字段）。
- 不为 RateLimiter 增加公平排队（本次需求仅针对并发槽）。

## 追加确认（第二轮）

- 字段名：`BulkheadConfig.fair`。
- 公平模式重试等待槽位的时长取 `min(max_wait, 剩余总截止时间)`。等待超时且截止时间已过 → `_on_total_timeout`（不消耗预算）；截止时间未到 → `BulkheadFullError`。未配置总截止时间时就是 `max_wait`，与现在一致。
  实现：`acquire(kind, timeout=None)` 额外接受可选上限（仅公平模式使用），执行器传入剩余时间；非公平模式忽略该参数。

## 执行细节（落地顺序与伪代码）

### `_bulkhead.py`

```python
def acquire(self, kind: str = "call", deadline: float = 0.0) -> bool:
    if not self._fair:
        ... 原样（kind/deadline 忽略）...
    # 公平：快速直取 -> 入队 -> 锁内 _grant_next -> 锁外等待 -> 超时/异常 _withdraw
```

- `_withdraw(waiter, queue)`：`granted` 为真则 `_in_use -= 1` 并 `_grant_next()`；否则从 deque 移除。所有失败/中断路径统一走它，保证不泄漏槽位。
- 同步：`try: waiter.event.wait(limit) except BaseException: with lock: _withdraw(...); raise`。
- 异步：`try: await asyncio.wait_for(fut, limit) except BaseException: with-state: _withdraw(...); raise`；仅在 `granted` 时才退还名额（取消竞态），否则只出队。
- 非公平路径保持现有 `threading.Semaphore` / `asyncio.Semaphore` 分支逐字不变。

### `_executor.py`（sync 与 async 各一次）

在 `__init__`：`self._bulkhead_fair = bool(config.bulkhead is not None and config.bulkhead.fair)`（加入 `__slots__`）。
在 `_execute_with_retry` 顶部：`bulkhead_fair = self._bulkhead_fair`。

异常驱动分支（sync；async 用 `await`）改为单一代码块，用 `fair` 做条件：

```python
if retry_cfg is not None and attempt < max_attempts and isinstance(exc, retry_on):
    retry_budget = self._retry_budget
    if not bulkhead_fair and retry_budget is not None and not retry_budget.acquire():
        return self._on_retry_budget_refused(func_name, listeners, exc)
    delay = self._resolve_delay(attempt, exc)
    if deadline and time.monotonic() + delay >= deadline:
        if not bulkhead_fair and retry_budget is not None:
            retry_budget.refund()
        return self._on_total_timeout(func_name, listeners, exc)
    if has_listeners: _emit(RETRY ...)
    if bulkhead is not None and bulkhead_held[0]:
        bulkhead.release(); bulkhead_held[0] = False
    time.sleep(delay)
    if bulkhead is not None and not bulkhead_held[0]:
        acquired = bulkhead.acquire("retry", deadline) if bulkhead_fair else bulkhead.acquire()
        if not acquired:
            if bulkhead_fair and deadline and time.monotonic() >= deadline:
                return self._on_total_timeout(func_name, listeners, exc)
            raise BulkheadFullError("Bulkhead full") from exc
        bulkhead_held[0] = True
    if bulkhead_fair and retry_budget is not None and not retry_budget.acquire():
        return self._on_retry_budget_refused(func_name, listeners, exc)
    continue
```

结果驱动分支：`fair` 时把“释放/睡眠/重获”放在 `if delay > 0 or bulkhead_fair:` 内（`delay == 0` 也重排队），预算取用移到重获之后；非公平保持原顺序。新增 `_on_retry_budget_refused`（sync/async 各一份）承载 `RETRY_EXHAUSTED` + fallback/raise，非公平路径复用，行为不变。

### `_types.py`

`fair: bool = False`；`__post_init__`：`if self.fair and self.max_wait <= 0: raise ValueError("fair requires max_wait > 0")`。
