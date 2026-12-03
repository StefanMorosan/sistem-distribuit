"""Circuit breaker, limitarea concurenței, single-flight și percentile (increment 3)."""

import asyncio

import pytest

from sds.resilience import CLOSED, HALF_OPEN, OPEN, CircuitBreaker, ConcurrencyLimiter, Overloaded, SingleFlight
from sds.stats import latency_summary, percentile
from sds.testing import FakeClock


def breaker(clock, **kw):
    opts = dict(failure_rate=0.5, window=10, min_calls=4, open_s=5.0)
    opts.update(kw)
    changes = []
    b = CircuitBreaker("b1", clock=clock, on_change=lambda name, old, new: changes.append((old, new)), **opts)
    return b, changes


# ------------------------------------------------------------------ circuit breaker
def test_breaker_stays_closed_below_min_calls(clock):
    b, _ = breaker(clock)
    for _ in range(3):
        assert b.allow()
        b.record_failure()
    assert b.state == CLOSED


def test_breaker_opens_at_failure_rate_and_rejects_without_calling(clock):
    b, changes = breaker(clock)
    for ok in (True, False, False, True, False):
        assert b.allow()
        b.record_success() if ok else b.record_failure()
    assert b.state == OPEN and changes == [(CLOSED, OPEN)]
    assert not b.allow() and b.snapshot()["rejected"] == 1


def test_breaker_does_not_open_when_failures_are_rare(clock):
    b, _ = breaker(clock)
    for i in range(30):
        assert b.allow()
        b.record_failure() if i % 5 == 0 else b.record_success()
    assert b.state == CLOSED


def test_half_open_allows_single_probe_and_success_closes(clock):
    b, changes = breaker(clock)
    for _ in range(4):
        b.allow()
        b.record_failure()
    clock.advance(5)
    assert b.state == HALF_OPEN
    assert b.allow()
    assert not b.allow()  # o singură probă în zbor
    b.record_success()
    assert b.state == CLOSED
    assert changes == [(CLOSED, OPEN), (OPEN, HALF_OPEN), (HALF_OPEN, CLOSED)]


def test_failed_probe_reopens_for_full_interval(clock):
    b, _ = breaker(clock)
    for _ in range(4):
        b.allow()
        b.record_failure()
    clock.advance(5)
    assert b.allow()
    b.record_failure()
    assert b.state == OPEN
    clock.advance(4.9)
    assert not b.allow()
    clock.advance(0.1)
    assert b.allow()


def test_lost_probe_is_replaced_after_open_interval(clock):
    b, _ = breaker(clock)
    for _ in range(4):
        b.allow()
        b.record_failure()
    clock.advance(5)
    assert b.allow()  # proba nu raportează niciodată (anulată)
    clock.advance(5)
    assert b.allow()


def test_breaker_rejects_invalid_parameters():
    with pytest.raises(ValueError):
        CircuitBreaker("x", min_calls=30, window=10)


# ------------------------------------------------------------------ limitarea concurenței
def test_limiter_rejects_when_full_and_releases_on_exit():
    async def scenario():
        limiter = ConcurrencyLimiter(2, max_wait_s=0.0)
        async with limiter.slot():
            async with limiter.slot():
                assert limiter.in_flight == 2
                with pytest.raises(Overloaded):
                    async with limiter.slot():
                        pass
        async with limiter.slot():
            pass
        return limiter.snapshot()

    assert asyncio.run(scenario()) == {"limit": 2, "inFlight": 0, "rejected": 1}


def test_limiter_waits_at_most_max_wait():
    async def scenario():
        limiter = ConcurrencyLimiter(1, max_wait_s=0.05)
        release = asyncio.Event()

        async def hold():
            async with limiter.slot():
                await release.wait()

        holder = asyncio.create_task(hold())
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        started = loop.time()
        with pytest.raises(Overloaded):
            async with limiter.slot():
                pass
        waited = loop.time() - started
        release.set()
        await holder
        return waited

    assert 0.04 <= asyncio.run(scenario()) < 0.5


def test_limiter_zero_means_unlimited():
    async def scenario():
        limiter = ConcurrencyLimiter(0)
        async with limiter.slot():
            async with limiter.slot():
                return limiter.in_flight

    assert asyncio.run(scenario()) == 2


# ------------------------------------------------------------------ single-flight
def test_single_flight_coalesces_concurrent_calls():
    calls = []

    async def scenario():
        sf = SingleFlight()

        async def fetch():
            calls.append(1)
            await asyncio.sleep(0.02)
            return "valoare"

        return await asyncio.gather(*(sf.do("k", fetch) for _ in range(10)))

    results = asyncio.run(scenario())
    assert len(calls) == 1
    assert [r[0] for r in results] == ["valoare"] * 10
    assert sum(1 for _, shared in results if shared) == 9


def test_single_flight_propagates_errors_to_all_waiters_and_forgets_key():
    async def scenario():
        sf = SingleFlight()

        async def boom():
            await asyncio.sleep(0.01)
            raise RuntimeError("backend")

        results = await asyncio.gather(*(sf.do("k", boom) for _ in range(3)), return_exceptions=True)
        assert sf.in_flight == 0
        later, shared = await sf.do("k", lambda: asyncio.sleep(0, result="ok"))
        return results, later, shared

    results, later, shared = asyncio.run(scenario())
    assert all(isinstance(r, RuntimeError) for r in results)
    assert later == "ok" and shared is False


# ------------------------------------------------------------------ percentile
def test_percentile_nearest_rank():
    data = list(range(1, 101))  # 1..100
    assert percentile(data, 50) == 50
    assert percentile(data, 95) == 95
    assert percentile(data, 99) == 99
    assert percentile([7], 99) == 7
    assert percentile([1, 2, 3, 4], 50) == 2


def test_percentile_is_an_observed_value_not_interpolated():
    assert percentile([10, 1000], 50) == 10
    assert percentile([10, 1000], 99) == 1000


def test_latency_summary_and_empty_input():
    summary = latency_summary([5, 1, 3, 2, 4])
    assert summary == {"count": 5, "p50": 3, "p95": 5, "p99": 5, "max": 5, "mean": 3.0}
    assert latency_summary([])["p99"] is None
    with pytest.raises(ValueError):
        percentile([], 50)
