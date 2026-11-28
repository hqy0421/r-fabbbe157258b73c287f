"""Bulkhead (concurrency limiter) implementation.

Two modes per call style:

- Unfair (default): a lock + counter when ``max_wait == 0`` or a semaphore when it
  is set. Retries that wake up from their backoff compete with new calls for a slot
  in no particular order.
- Fair (``BulkheadConfig.fair``): waiters queue in two FIFO groups, new calls and
  retries. A freed slot is granted in strict 1:1 alternation between the two groups,
  so a run of old retries cannot keep a new call waiting until it times out, and a
  run of new calls cannot starve the retries either. A call that is cancelled or
  times out leaves its queue; a retry that is still backing off holds no slot.
"""

from __future__ import annotations

import asyncio
import threading
from collections import deque
from contextlib import suppress
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from pyresilience._types import BulkheadConfig

_CALL = "call"
_RETRY = "retry"


class _Waiter:
    """A sync call waiting for a fair bulkhead slot."""

    __slots__ = ("event", "granted")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.granted = False


class _AsyncWaiter:
    """An async call waiting for a fair bulkhead slot of one event loop."""

    __slots__ = ("future", "granted", "kind", "state")

    def __init__(
        self,
        future: asyncio.Future[bool],
        state: _AsyncFairState,
        kind: str,
    ) -> None:
        self.future = future
        self.granted = False
        self.kind = kind
        self.state = state


class _AsyncFairState:
    """Per-event-loop state of a fair ``AsyncBulkhead``.

    A new event loop gets a new state, like the semaphore of the unfair mode; the
    old loop's waiters are gone with it and must not touch the new counters.
    """

    __slots__ = ("callers", "in_use", "last", "loop_id", "retries")

    def __init__(self, loop_id: Optional[int]) -> None:
        self.loop_id = loop_id
        self.in_use = 0
        # "retry" so the first tie (both groups waiting) grants a new call
        self.last = _RETRY
        self.callers: deque[_AsyncWaiter] = deque()
        self.retries: deque[_AsyncWaiter] = deque()


def _wait_limit(max_wait: float, timeout: Optional[float]) -> float:
    """Seconds to block for a slot: ``max_wait`` capped by an optional remaining time."""
    if timeout is None:
        return max_wait
    return min(max_wait, timeout) if timeout > 0 else 0.0


class Bulkhead:
    """Thread-safe bulkhead for sync code.

    Uses a lightweight lock + counter for non-waiting mode (max_wait=0),
    falling back to Semaphore only when waiting is needed. With ``fair`` it uses
    two FIFO queues (new calls, retries) and alternating grants instead.
    """

    def __init__(self, config: BulkheadConfig) -> None:
        self._max_concurrent = config.max_concurrent
        self._max_wait = config.max_wait
        self._fair = config.fair
        self._in_use = 0
        self._last = _RETRY
        self._callers: deque[_Waiter] = deque()
        self._retries: deque[_Waiter] = deque()
        if config.fair:
            self._semaphore: Optional[threading.Semaphore] = None
            self._lock: Optional[threading.Lock] = threading.Lock()
            self._count = 0
        elif config.max_wait > 0:
            self._semaphore = threading.Semaphore(config.max_concurrent)
            self._lock = None
            self._count = 0
        else:
            self._semaphore = None
            self._lock = threading.Lock()
            self._count = 0

    def acquire(self, kind: str = _CALL, timeout: Optional[float] = None) -> bool:
        """Try to acquire a slot. Returns True if successful.

        ``kind`` is ``"call"`` for a first attempt and ``"retry"`` for a retry that
        came back from its backoff; it only matters in fair mode. ``timeout`` is an
        optional upper bound in seconds (the remaining total deadline); the wait is
        ``min(max_wait, timeout)``. Both are ignored when ``fair`` is off.
        """
        if self._fair:
            return self._acquire_fair(kind, timeout)
        if self._lock is not None:
            with self._lock:
                if self._count >= self._max_concurrent:
                    return False
                self._count += 1
                return True
        assert self._semaphore is not None
        return self._semaphore.acquire(timeout=self._max_wait)

    def _acquire_fair(self, kind: str, timeout: Optional[float]) -> bool:
        limiter = _wait_limit(self._max_wait, timeout)
        lock = self._lock
        assert lock is not None
        queue = self._callers if kind == _CALL else self._retries
        with lock:
            if not self._callers and not self._retries and self._in_use < self._max_concurrent:
                self._in_use += 1
                return True
            waiter = _Waiter()
            queue.append(waiter)
            self._grant_next()
            if waiter.granted:
                return True
        try:
            waiter.event.wait(limiter)
        except BaseException:
            # A wait interrupted by an exception must not leave a queued waiter
            # that could later be granted a slot nobody uses
            with lock:
                self._withdraw(waiter, queue)
            raise
        with lock:
            if waiter.granted:
                return True
            # Still queued: this waiter was never granted, so it is safe to remove
            queue.remove(waiter)
            return False

    def _withdraw(self, waiter: _Waiter, queue: deque[_Waiter]) -> None:
        """Give back a granted slot or leave the queue. Caller holds the lock."""
        if waiter.granted:
            if self._in_use > 0:
                self._in_use -= 1
            self._grant_next()
            return
        with suppress(ValueError):
            queue.remove(waiter)

    def _grant_next(self) -> None:
        """Grant free slots to queued waiters. Caller holds the lock."""
        while self._in_use < self._max_concurrent:
            callers = self._callers
            retries = self._retries
            if not callers and not retries:
                return
            if callers and retries:
                # Strict 1:1 alternation: grant the group that did not go last
                kind = _CALL if self._last == _RETRY else _RETRY
            elif callers:
                kind = _CALL
            else:
                kind = _RETRY
            queue = callers if kind == _CALL else retries
            waiter = queue.popleft()
            self._in_use += 1
            self._last = kind
            waiter.granted = True
            waiter.event.set()

    def release(self) -> None:
        """Release a slot."""
        if self._fair:
            lock = self._lock
            assert lock is not None
            with lock:
                if self._in_use > 0:
                    self._in_use -= 1
                self._grant_next()
            return
        if self._lock is not None:
            with self._lock:
                self._count -= 1
        else:
            assert self._semaphore is not None
            self._semaphore.release()

    @property
    def waiting(self) -> int:
        """Number of calls queued for a slot (fair mode only)."""
        return len(self._callers) + len(self._retries)

    @property
    def waiting_calls(self) -> int:
        """Number of new calls queued for a slot (fair mode only)."""
        return len(self._callers)

    @property
    def waiting_retries(self) -> int:
        """Number of retries queued for a slot (fair mode only)."""
        return len(self._retries)


class AsyncBulkhead:
    """Async bulkhead for async code.

    Detects event loop changes and recreates the semaphore to avoid using
    a stale semaphore from a previous loop (e.g., across asyncio.run() calls).
    Fair mode keeps the same per-loop discipline for its queue state.
    """

    def __init__(self, config: BulkheadConfig) -> None:
        self._config = config
        self._fair = config.fair
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._loop_id: Optional[int] = None
        self._fair_state: Optional[_AsyncFairState] = None

    def _get_semaphore(self) -> asyncio.Semaphore:
        try:
            loop_id = id(asyncio.get_running_loop())
        except RuntimeError:
            loop_id = None
        if self._semaphore is None or (loop_id is not None and self._loop_id != loop_id):
            self._semaphore = asyncio.Semaphore(self._config.max_concurrent)
            self._loop_id = loop_id
        return self._semaphore

    async def acquire(self, kind: str = _CALL, timeout: Optional[float] = None) -> bool:
        """Try to acquire a slot. Returns True if successful.

        ``kind`` and ``timeout`` mean the same as in ``Bulkhead.acquire`` and only
        matter in fair mode.
        """
        if self._fair:
            return await self._acquire_fair(kind, timeout)
        sem = self._get_semaphore()
        if self._config.max_wait <= 0:
            # locked() returns True when no slots available (_value == 0).
            # Safe in asyncio's cooperative model: no other coroutine runs between
            # locked() and acquire() since there's no yield point in between.
            # When _value > 0, acquire() completes immediately without suspending.
            if sem.locked():
                return False
            await sem.acquire()
            return True
        try:
            await asyncio.wait_for(sem.acquire(), timeout=self._config.max_wait)
            return True
        except asyncio.TimeoutError:
            return False

    async def _acquire_fair(self, kind: str, timeout: Optional[float]) -> bool:
        limiter = _wait_limit(self._config.max_wait, timeout)
        state = self._get_fair_state()
        if not state.callers and not state.retries and state.in_use < self._config.max_concurrent:
            state.in_use += 1
            return True
        waiter = _AsyncWaiter(asyncio.get_running_loop().create_future(), state, kind)
        (state.callers if kind == _CALL else state.retries).append(waiter)
        self._grant_next(state)
        if waiter.granted:
            return True
        if limiter <= 0:
            self._withdraw(waiter)
            return False
        try:
            await asyncio.wait_for(waiter.future, timeout=limiter)
            return True
        except asyncio.TimeoutError:
            # A timeout means the wait is over, even if a grant raced it: the slot
            # goes back to the queue so no caller believes it holds one
            self._withdraw(waiter)
            return False
        except asyncio.CancelledError:
            self._withdraw(waiter)
            raise

    def _get_fair_state(self) -> _AsyncFairState:
        try:
            loop_id = id(asyncio.get_running_loop())
        except RuntimeError:
            loop_id = None
        state = self._fair_state
        if state is None or (loop_id is not None and state.loop_id != loop_id):
            state = _AsyncFairState(loop_id)
            self._fair_state = state
        return state

    def _withdraw(self, waiter: _AsyncWaiter) -> None:
        """Give back a granted slot or leave the queue of the waiter's loop state."""
        state = waiter.state
        if waiter.granted:
            if state.in_use > 0:
                state.in_use -= 1
            self._grant_next(state)
            return
        queue = state.callers if waiter.kind == _CALL else state.retries
        with suppress(ValueError):
            queue.remove(waiter)

    def _grant_next(self, state: _AsyncFairState) -> None:
        """Grant free slots to queued waiters of *state*."""
        while state.in_use < self._config.max_concurrent:
            callers = state.callers
            retries = state.retries
            if not callers and not retries:
                return
            if callers and retries:
                kind = _CALL if state.last == _RETRY else _RETRY
            elif callers:
                kind = _CALL
            else:
                kind = _RETRY
            queue = callers if kind == _CALL else retries
            waiter = queue.popleft()
            if waiter.future.done():
                # Cancelled but not yet withdrawn: skip it without consuming a slot
                continue
            state.in_use += 1
            state.last = kind
            waiter.granted = True
            waiter.future.set_result(True)

    def release(self) -> None:
        """Release a slot."""
        if self._fair:
            state = self._fair_state
            if state is not None:
                if state.in_use > 0:
                    state.in_use -= 1
                self._grant_next(state)
            return
        if self._semaphore is not None:
            self._semaphore.release()

    @property
    def waiting(self) -> int:
        """Number of calls queued for a slot (fair mode only)."""
        state = self._fair_state
        return 0 if state is None else len(state.callers) + len(state.retries)

    @property
    def waiting_calls(self) -> int:
        """Number of new calls queued for a slot (fair mode only)."""
        state = self._fair_state
        return 0 if state is None else len(state.callers)

    @property
    def waiting_retries(self) -> int:
        """Number of retries queued for a slot (fair mode only)."""
        state = self._fair_state
        return 0 if state is None else len(state.retries)
