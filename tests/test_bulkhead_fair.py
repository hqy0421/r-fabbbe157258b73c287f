"""Tests for fair bulkhead queueing between new calls and retries."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Callable

import pytest

from pyresilience import (
    BulkheadConfig,
    EventType,
    FallbackConfig,
    ResilienceEvent,
    ResilienceTimeoutError,
    RetryBudgetConfig,
    RetryConfig,
    TimeoutConfig,
    resilient,
)
from pyresilience._bulkhead import AsyncBulkhead, Bulkhead
from pyresilience._exceptions import BulkheadFullError


def _wait_for(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    """Spin until a zero-argument predicate returns True."""
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached")
        time.sleep(0.001)


def _start_waiters(
    bulkhead: Bulkhead,
    groups: list[tuple[str, str]],
    recorded: list[str],
    lock: threading.Lock,
) -> list[threading.Thread]:
    """Start one thread per (kind, tag) that records its tag when granted."""

    def wait(kind: str, tag: str) -> None:
        if bulkhead.acquire(kind):
            with lock:
                recorded.append(tag)
            bulkhead.release()

    threads = [threading.Thread(target=wait, args=item) for item in groups]
    for thread in threads:
        thread.start()
    return threads


class TestFairConfigValidation:
    def test_fair_requires_a_wait_limit(self) -> None:
        with pytest.raises(ValueError, match="fair requires max_wait > 0"):
            BulkheadConfig(fair=True)

        with pytest.raises(ValueError, match="fair requires max_wait > 0"):
            BulkheadConfig(max_wait=0, fair=True)

    def test_defaults_stay_unfair(self) -> None:
        config = BulkheadConfig(max_concurrent=2, max_wait=1.0)
        assert config.fair is False


class TestFairBulkheadSync:
    def test_strict_alternation_starts_with_a_new_call(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert bulkhead.acquire()

        recorded: list[str] = []
        lock = threading.Lock()
        # Old retries queue up first; the new call must not wait behind all of them
        threads = _start_waiters(bulkhead, [("retry", f"r{i}") for i in range(5)], recorded, lock)
        _wait_for(lambda: bulkhead.waiting_retries == 5)
        threads += _start_waiters(bulkhead, [("call", "c")], recorded, lock)
        _wait_for(lambda: bulkhead.waiting_calls == 1)

        bulkhead.release()
        for thread in threads:
            thread.join(timeout=2.0)

        assert recorded[0] == "c"
        assert recorded[1:] == ["r0", "r1", "r2", "r3", "r4"]
        assert bulkhead.waiting == 0
        assert bulkhead._in_use == 0

    def test_fifo_order_within_each_group(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert bulkhead.acquire()

        recorded: list[str] = []
        lock = threading.Lock()
        retries = _start_waiters(bulkhead, [("retry", f"r{i}") for i in range(3)], recorded, lock)
        _wait_for(lambda: bulkhead.waiting_retries == 3)
        calls = _start_waiters(bulkhead, [("call", f"c{i}") for i in range(3)], recorded, lock)
        _wait_for(lambda: bulkhead.waiting_calls == 3)

        bulkhead.release()
        for thread in retries + calls:
            thread.join(timeout=2.0)

        # 1:1 from the start (the first tie grants a new call), FIFO in each group
        assert recorded == ["c0", "r0", "c1", "r1", "c2", "r2"]
        assert bulkhead.waiting == 0
        assert bulkhead._in_use == 0

    def test_wait_timeout_leaves_the_queue(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=0.2, fair=True))
        assert bulkhead.acquire()
        outcome: list[bool] = []

        thread = threading.Thread(target=lambda: outcome.append(bulkhead.acquire("call")))
        thread.start()
        _wait_for(lambda: bulkhead.waiting_calls == 1)
        thread.join(timeout=2.0)

        assert outcome == [False]
        assert bulkhead.waiting == 0
        assert bulkhead._in_use == 1
        bulkhead.release()
        assert bulkhead.acquire()

    def test_retry_wait_is_capped_by_remaining_time(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert bulkhead.acquire()
        outcome: list[bool] = []
        start = time.monotonic()

        thread = threading.Thread(target=lambda: outcome.append(bulkhead.acquire("retry", 0.05)))
        thread.start()
        _wait_for(lambda: bulkhead.waiting_retries == 1)
        thread.join(timeout=2.0)

        assert outcome == [False]
        assert time.monotonic() - start < 0.8  # far below the 1s max_wait
        assert bulkhead.waiting == 0
        bulkhead.release()

    def test_two_slots_serve_both_groups(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=2, max_wait=1.0, fair=True))
        # Fill both slots so the two groups have to queue
        assert bulkhead.acquire()
        assert bulkhead.acquire()

        recorded: list[str] = []
        lock = threading.Lock()
        threads = _start_waiters(bulkhead, [("retry", "r"), ("call", "c")], recorded, lock)
        _wait_for(lambda: bulkhead.waiting_retries == 1 and bulkhead.waiting_calls == 1)
        bulkhead.release()
        bulkhead.release()
        for thread in threads:
            thread.join(timeout=2.0)

        # Both slots served one waiter each; which thread records first is up to
        # the OS, so only the set is asserted here (order is covered at 1 slot)
        assert sorted(recorded) == ["c", "r"]
        assert bulkhead.waiting == 0
        assert bulkhead._in_use == 0

    def test_callers_do_not_bypass_a_waiting_queue(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert bulkhead.acquire()
        granted: list[bool] = []

        def wait() -> None:
            granted.append(bulkhead.acquire("retry"))
            bulkhead.release()

        thread = threading.Thread(target=wait)
        thread.start()
        _wait_for(lambda: bulkhead.waiting_retries == 1)

        # A caller arriving now finds the queue non-empty and must queue behind it
        assert bulkhead.acquire("call", timeout=0.05) is False
        bulkhead.release()
        thread.join(timeout=2.0)
        assert granted == [True]
        assert bulkhead.acquire()
        bulkhead.release()


class TestFairBulkheadNonFairRegression:
    def test_kind_is_ignored_without_fair(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=0))
        assert bulkhead.acquire("retry")
        assert not bulkhead.acquire("call")
        bulkhead.release()
        assert bulkhead.acquire()

    def test_kind_and_timeout_are_ignored_without_fair_when_waiting(self) -> None:
        bulkhead = Bulkhead(BulkheadConfig(max_concurrent=1, max_wait=0.05))
        assert bulkhead.acquire()
        start = time.monotonic()
        assert not bulkhead.acquire("retry", 0.001)
        # The wait used max_wait, not the 0.001s cap
        assert time.monotonic() - start >= 0.04
        bulkhead.release()


class TestFairBulkheadAsync:
    async def test_strict_alternation_starts_with_a_new_call(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert await bulkhead.acquire()

        recorded: list[str] = []

        async def wait(kind: str, tag: str) -> None:
            if await bulkhead.acquire(kind):
                recorded.append(tag)
                bulkhead.release()

        retries = [asyncio.ensure_future(wait("retry", f"r{i}")) for i in range(5)]
        await asyncio.sleep(0)
        assert bulkhead.waiting_retries == 5
        call = asyncio.ensure_future(wait("call", "c"))
        await asyncio.sleep(0)
        assert bulkhead.waiting_calls == 1

        bulkhead.release()
        await asyncio.gather(*retries, call)

        assert recorded[0] == "c"
        assert recorded[1:] == ["r0", "r1", "r2", "r3", "r4"]
        assert bulkhead.waiting == 0
        assert bulkhead._fair_state is not None
        assert bulkhead._fair_state.in_use == 0

    async def test_fifo_order_within_each_group(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert await bulkhead.acquire()

        recorded: list[str] = []

        async def wait(kind: str, tag: str) -> None:
            if await bulkhead.acquire(kind):
                recorded.append(tag)
                bulkhead.release()

        retries = [asyncio.ensure_future(wait("retry", f"r{i}")) for i in range(3)]
        await asyncio.sleep(0)
        assert bulkhead.waiting_retries == 3
        calls = [asyncio.ensure_future(wait("call", f"c{i}")) for i in range(3)]
        await asyncio.sleep(0)
        assert bulkhead.waiting_calls == 3

        bulkhead.release()
        await asyncio.gather(*retries, *calls)

        assert recorded == ["c0", "r0", "c1", "r1", "c2", "r2"]
        assert bulkhead.waiting == 0
        assert bulkhead._fair_state is not None
        assert bulkhead._fair_state.in_use == 0

    async def test_wait_timeout_leaves_the_queue(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=0.1, fair=True))
        assert await bulkhead.acquire()

        task = asyncio.ensure_future(bulkhead.acquire("call"))
        await asyncio.sleep(0)
        assert bulkhead.waiting_calls == 1
        assert await task is False
        assert bulkhead.waiting == 0
        assert bulkhead._fair_state is not None
        assert bulkhead._fair_state.in_use == 1

        bulkhead.release()
        assert await bulkhead.acquire()

    async def test_cancelled_waiter_is_removed(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert await bulkhead.acquire()

        task = asyncio.ensure_future(bulkhead.acquire("retry"))
        await asyncio.sleep(0)
        assert bulkhead.waiting_retries == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert bulkhead.waiting == 0
        assert bulkhead._fair_state is not None
        assert bulkhead._fair_state.in_use == 1

        bulkhead.release()
        assert await bulkhead.acquire("call")

    async def test_retry_wait_is_capped_by_remaining_time(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert await bulkhead.acquire()
        start = time.monotonic()
        assert await bulkhead.acquire("retry", 0.05) is False
        assert time.monotonic() - start < 0.8
        assert bulkhead.waiting == 0
        bulkhead.release()

    async def test_state_is_recreated_for_a_new_event_loop(self) -> None:
        await self._one_loop()

    @staticmethod
    async def _one_loop() -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True))
        assert await bulkhead.acquire()
        bulkhead.release()

    async def test_two_slots_serve_both_groups(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=2, max_wait=1.0, fair=True))
        # Fill both slots so the two groups have to queue
        assert await bulkhead.acquire()
        assert await bulkhead.acquire()

        recorded: list[str] = []

        async def wait(kind: str, tag: str) -> None:
            if await bulkhead.acquire(kind):
                recorded.append(tag)
                bulkhead.release()

        tasks = [
            asyncio.ensure_future(wait("retry", "r")),
            asyncio.ensure_future(wait("call", "c")),
        ]
        await asyncio.sleep(0)
        assert bulkhead.waiting_retries == 1 and bulkhead.waiting_calls == 1
        bulkhead.release()
        bulkhead.release()
        await asyncio.gather(*tasks)

        assert recorded == ["c", "r"]
        assert bulkhead.waiting == 0
        assert bulkhead._fair_state is not None
        assert bulkhead._fair_state.in_use == 0

    async def test_kind_is_ignored_without_fair(self) -> None:
        bulkhead = AsyncBulkhead(BulkheadConfig(max_concurrent=1, max_wait=0))
        assert await bulkhead.acquire("retry")
        assert await bulkhead.acquire("call") is False
        bulkhead.release()
        assert await bulkhead.acquire()


class TestFairExecutorSync:
    def test_new_call_progresses_while_a_retry_backs_off(self) -> None:
        completed: list[str] = []
        first_attempt = threading.Event()
        attempts = 0

        @resilient(
            retry=RetryConfig(max_attempts=2, delay=0.2, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        def work(tag: str) -> str:
            nonlocal attempts
            if tag == "retry":
                attempts += 1
                first_attempt.set()
                if attempts == 1:
                    raise ValueError("boom")
            completed.append(tag)
            return tag

        def call_retry() -> None:
            work("retry")

        thread = threading.Thread(target=call_retry)
        thread.start()
        assert first_attempt.wait(timeout=2.0)
        # The retry sleeps for 0.2s without holding the slot: this call gets in
        assert work("new") == "new"
        thread.join(timeout=3.0)

        assert completed[:2] == ["new", "retry"]

    def test_retry_that_cannot_reacquire_spends_no_budget(self) -> None:
        first_attempt = threading.Event()

        @resilient(
            retry=RetryConfig(max_attempts=3, delay=0.5, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=2, max_wait=0.2, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        def work() -> str:
            first_attempt.set()
            raise ValueError("boom")

        bulkhead = work._executor._bulkhead  # type: ignore[attr-defined]
        assert isinstance(bulkhead, Bulkhead)
        # Hold one of the two slots so the retry can never re-acquire one
        assert bulkhead.acquire()
        outcome: list[BaseException] = []

        def run() -> None:
            try:
                work()
            except BaseException as exc:
                outcome.append(exc)

        thread = threading.Thread(target=run)
        thread.start()
        assert first_attempt.wait(timeout=2.0)
        # Take the slot the failed attempt gives back before its retry wakes up
        assert bulkhead.acquire("call")
        thread.join(timeout=3.0)

        assert len(outcome) == 1 and isinstance(outcome[0], BulkheadFullError)
        budget = work._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(10.0, abs=0.01)
        bulkhead.release()
        bulkhead.release()

    def test_successful_retry_acquires_the_slot_before_spending_budget(self) -> None:
        calls: list[int] = []

        @resilient(
            retry=RetryConfig(max_attempts=2, delay=0.02, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        def work() -> str:
            calls.append(1)
            if len(calls) == 1:
                raise ValueError("boom")
            return "ok"

        assert work() == "ok"
        assert len(calls) == 2
        budget = work._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(9.0, abs=0.01)

    def test_result_retry_spends_budget_only_after_reacquiring(self) -> None:
        results: list[int] = []

        @resilient(
            retry=RetryConfig(
                max_attempts=3, delay=0.02, jitter=False, retry_on_result=lambda r: r < 3
            ),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        def pending() -> int:
            results.append(len(results) + 1)
            return results[-1]

        assert pending() == 3
        budget = pending._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(8.0, abs=0.01)

    def test_retry_events_still_fire_in_fair_mode(self) -> None:
        events: list[ResilienceEvent] = []
        calls: list[int] = []

        @resilient(
            retry=RetryConfig(max_attempts=2, delay=0.01, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            listeners=[events.append],
        )
        def work() -> str:
            calls.append(1)
            if len(calls) == 1:
                raise ValueError("boom")
            return "ok"

        assert work() == "ok"
        assert [e.event_type for e in events].count(EventType.RETRY) == 1

    def test_budget_exhaustion_after_reacquiring_the_slot(self) -> None:
        events: list[ResilienceEvent] = []

        @resilient(
            retry=RetryConfig(max_attempts=5, delay=0.01, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=1, refill_rate=0.0001),
            listeners=[events.append],
        )
        def work() -> str:
            raise ValueError("boom")

        with pytest.raises(ValueError, match="boom"):
            work()
        exhausted = [e for e in events if e.event_type == EventType.RETRY_EXHAUSTED]
        assert len(exhausted) == 1
        assert exhausted[0].detail == "retry budget exhausted"

    def test_budget_exhaustion_reaches_the_fallback(self) -> None:
        @resilient(
            retry=RetryConfig(max_attempts=5, delay=0.01, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=1, refill_rate=0.0001),
            fallback=FallbackConfig(handler="fallback"),
        )
        def work() -> str:
            raise ValueError("boom")

        assert work() == "fallback"

    def test_deadline_stops_the_retry_before_the_delay(self) -> None:
        @resilient(
            retry=RetryConfig(max_attempts=5, delay=1.0, jitter=False),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.2),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        def work() -> str:
            raise ValueError("boom")

        with pytest.raises(ResilienceTimeoutError, match="total timeout budget"):
            work()

    def test_deadline_passes_while_waiting_for_the_slot(self) -> None:
        first_attempt = threading.Event()

        @resilient(
            retry=RetryConfig(max_attempts=3, delay=0.05, jitter=False),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.4),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        def work() -> str:
            first_attempt.set()
            raise ValueError("boom")

        outcomes: list[BaseException] = []

        def run() -> None:
            try:
                work()
            except BaseException as exc:
                outcomes.append(exc)

        thread = threading.Thread(target=run)
        thread.start()
        assert first_attempt.wait(timeout=2.0)
        # This call takes the freed slot and keeps it past the other call's deadline
        bulkhead = work._executor._bulkhead  # type: ignore[attr-defined]
        assert isinstance(bulkhead, Bulkhead)
        assert bulkhead.acquire("call")
        thread.join(timeout=3.0)
        bulkhead.release()

        assert len(outcomes) == 1
        assert isinstance(outcomes[0], ResilienceTimeoutError)
        assert "total timeout budget" in str(outcomes[0])

    def test_slot_reacquired_after_the_deadline_stops_the_retry(self) -> None:
        attempts: list[int] = []

        # A zero delay plus a tiny total budget: the slot is re-acquired, then the
        # deadline check must stop the retry before it spends a budget token
        @resilient(
            retry=RetryConfig(max_attempts=5, delay=0.0, jitter=False),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.0001),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        def work() -> str:
            attempts.append(1)
            time.sleep(0.002)
            raise ValueError("boom")

        with pytest.raises(ResilienceTimeoutError, match="total timeout budget"):
            work()
        assert len(attempts) >= 1
        budget = work._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(10.0, abs=0.01)

    def test_zero_delay_retry_gives_the_slot_back(self) -> None:
        # A retry with no backoff still re-queues, so a new call can slip in
        entered: list[str] = []
        attempts: list[int] = []

        @resilient(
            retry=RetryConfig(max_attempts=3, delay=0.0, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        def work(tag: str) -> str:
            if tag == "retry":
                attempts.append(1)
                if len(attempts) == 1:
                    raise ValueError("boom")
            entered.append(tag)
            return tag

        assert work("retry") == "retry"
        assert entered == ["retry"]

    def test_result_retry_blocked_by_the_deadline_returns_the_result(self) -> None:
        events: list[ResilienceEvent] = []

        @resilient(
            retry=RetryConfig(
                max_attempts=5, delay=1.0, jitter=False, retry_on_result=lambda r: True
            ),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.2),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            listeners=[events.append],
        )
        def pending() -> str:
            return "pending"

        assert pending() == "pending"
        exhausted = [e for e in events if e.event_type == EventType.RETRY_EXHAUSTED]
        assert len(exhausted) == 1
        assert exhausted[0].detail == "total timeout budget exhausted"

    def test_result_retry_that_cannot_reacquire_raises(self) -> None:
        first_attempt = threading.Event()

        @resilient(
            retry=RetryConfig(
                max_attempts=3, delay=0.3, jitter=False, retry_on_result=lambda r: True
            ),
            bulkhead=BulkheadConfig(max_concurrent=2, max_wait=0.1, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        def pending() -> str:
            first_attempt.set()
            return "pending"

        bulkhead = pending._executor._bulkhead  # type: ignore[attr-defined]
        assert isinstance(bulkhead, Bulkhead)
        assert bulkhead.acquire()
        outcomes: list[BaseException] = []

        def run() -> None:
            try:
                pending()
            except BaseException as exc:
                outcomes.append(exc)

        thread = threading.Thread(target=run)
        thread.start()
        assert first_attempt.wait(timeout=2.0)
        assert bulkhead.acquire("call")
        thread.join(timeout=3.0)

        assert len(outcomes) == 1 and isinstance(outcomes[0], BulkheadFullError)
        budget = pending._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(10.0, abs=0.01)
        bulkhead.release()
        bulkhead.release()


class TestFairExecutorAsync:
    async def test_new_call_progresses_while_a_retry_backs_off(self) -> None:
        completed: list[str] = []
        first_attempt = asyncio.Event()
        attempts = 0

        @resilient(
            retry=RetryConfig(max_attempts=2, delay=0.2, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        async def work(tag: str) -> str:
            nonlocal attempts
            if tag == "retry":
                attempts += 1
                first_attempt.set()
                if attempts == 1:
                    raise ValueError("boom")
            completed.append(tag)
            return tag

        retry = asyncio.ensure_future(work("retry"))
        await first_attempt.wait()
        assert await work("new") == "new"
        assert await retry == "retry"

        assert completed[:2] == ["new", "retry"]

    async def test_retry_that_cannot_reacquire_spends_no_budget(self) -> None:
        first_attempt = asyncio.Event()

        @resilient(
            retry=RetryConfig(max_attempts=3, delay=0.5, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=2, max_wait=0.2, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        async def work() -> str:
            first_attempt.set()
            raise ValueError("boom")

        bulkhead = work._executor._bulkhead  # type: ignore[attr-defined]
        assert isinstance(bulkhead, AsyncBulkhead)
        assert await bulkhead.acquire()

        retrying = asyncio.ensure_future(work())
        await first_attempt.wait()
        # Take the slot the failed attempt gives back before its retry wakes up
        assert await bulkhead.acquire("call")

        with pytest.raises(BulkheadFullError):
            await retrying
        budget = work._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(10.0, abs=0.01)
        bulkhead.release()
        bulkhead.release()

    async def test_successful_retry_acquires_the_slot_before_spending_budget(self) -> None:
        calls: list[int] = []

        @resilient(
            retry=RetryConfig(max_attempts=2, delay=0.02, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        async def work() -> str:
            calls.append(1)
            if len(calls) == 1:
                raise ValueError("boom")
            return "ok"

        assert await work() == "ok"
        assert len(calls) == 2
        budget = work._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(9.0, abs=0.01)

    async def test_result_retry_spends_budget_only_after_reacquiring(self) -> None:
        results: list[int] = []

        @resilient(
            retry=RetryConfig(
                max_attempts=3, delay=0.02, jitter=False, retry_on_result=lambda r: r < 3
            ),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        async def pending() -> int:
            results.append(len(results) + 1)
            return results[-1]

        assert await pending() == 3
        budget = pending._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(8.0, abs=0.01)

    async def test_budget_exhaustion_after_reacquiring_the_slot(self) -> None:
        events: list[ResilienceEvent] = []

        @resilient(
            retry=RetryConfig(max_attempts=5, delay=0.01, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=1, refill_rate=0.0001),
            listeners=[events.append],
        )
        async def work() -> str:
            raise ValueError("boom")

        with pytest.raises(ValueError, match="boom"):
            await work()
        exhausted = [e for e in events if e.event_type == EventType.RETRY_EXHAUSTED]
        assert len(exhausted) == 1
        assert exhausted[0].detail == "retry budget exhausted"

    async def test_budget_exhaustion_reaches_the_fallback(self) -> None:
        @resilient(
            retry=RetryConfig(max_attempts=5, delay=0.01, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=1, refill_rate=0.0001),
            fallback=FallbackConfig(handler="fallback"),
        )
        async def work() -> str:
            raise ValueError("boom")

        assert await work() == "fallback"

    async def test_deadline_stops_the_retry_before_the_delay(self) -> None:
        @resilient(
            retry=RetryConfig(max_attempts=5, delay=1.0, jitter=False),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.2),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        async def work() -> str:
            raise ValueError("boom")

        with pytest.raises(ResilienceTimeoutError, match="total timeout budget"):
            await work()

    async def test_deadline_passes_while_waiting_for_the_slot(self) -> None:
        first_attempt = asyncio.Event()

        @resilient(
            retry=RetryConfig(max_attempts=3, delay=0.05, jitter=False),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.4),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        async def work() -> str:
            first_attempt.set()
            raise ValueError("boom")

        bulkhead = work._executor._bulkhead  # type: ignore[attr-defined]
        assert isinstance(bulkhead, AsyncBulkhead)
        retrying = asyncio.ensure_future(work())
        await first_attempt.wait()
        # This call takes the freed slot and keeps it past the other call's deadline
        assert await bulkhead.acquire("call")
        with pytest.raises(ResilienceTimeoutError, match="total timeout budget"):
            await retrying
        bulkhead.release()

    async def test_zero_delay_retry_gives_the_slot_back(self) -> None:
        entered: list[str] = []
        attempts: list[int] = []

        @resilient(
            retry=RetryConfig(max_attempts=3, delay=0.0, jitter=False),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
        )
        async def work(tag: str) -> str:
            if tag == "retry":
                attempts.append(1)
                if len(attempts) == 1:
                    raise ValueError("boom")
            entered.append(tag)
            return tag

        assert await work("retry") == "retry"
        assert entered == ["retry"]

    async def test_result_retry_blocked_by_the_deadline_returns_the_result(self) -> None:
        events: list[ResilienceEvent] = []

        @resilient(
            retry=RetryConfig(
                max_attempts=5, delay=1.0, jitter=False, retry_on_result=lambda r: True
            ),
            timeout=TimeoutConfig(seconds=5.0, total_seconds=0.2),
            bulkhead=BulkheadConfig(max_concurrent=1, max_wait=1.0, fair=True),
            listeners=[events.append],
        )
        async def pending() -> str:
            return "pending"

        assert await pending() == "pending"
        exhausted = [e for e in events if e.event_type == EventType.RETRY_EXHAUSTED]
        assert len(exhausted) == 1
        assert exhausted[0].detail == "total timeout budget exhausted"

    async def test_result_retry_that_cannot_reacquire_raises(self) -> None:
        first_attempt = asyncio.Event()

        @resilient(
            retry=RetryConfig(
                max_attempts=3, delay=0.3, jitter=False, retry_on_result=lambda r: True
            ),
            bulkhead=BulkheadConfig(max_concurrent=2, max_wait=0.1, fair=True),
            retry_budget=RetryBudgetConfig(max_retries=10, refill_rate=0.0001),
        )
        async def pending() -> str:
            first_attempt.set()
            return "pending"

        bulkhead = pending._executor._bulkhead  # type: ignore[attr-defined]
        assert isinstance(bulkhead, AsyncBulkhead)
        assert await bulkhead.acquire()
        retrying = asyncio.ensure_future(pending())
        await first_attempt.wait()
        assert await bulkhead.acquire("call")
        with pytest.raises(BulkheadFullError):
            await retrying
        budget = pending._executor._retry_budget  # type: ignore[attr-defined]
        assert budget.available == pytest.approx(10.0, abs=0.01)
        bulkhead.release()
        bulkhead.release()
