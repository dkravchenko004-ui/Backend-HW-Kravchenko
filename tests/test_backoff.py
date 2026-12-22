import random

import pytest

from workers.moderation_worker import BACKOFF_BASE_S, BACKOFF_JITTER_S, BACKOFF_MAX_S, backoff_delay

ATTEMPTS = list(range(0, 12))


def expected_without_jitter(attempt: int) -> float:
    return min(BACKOFF_BASE_S * 2**attempt, BACKOFF_MAX_S)


@pytest.fixture
def no_jitter(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda a, b: a)


@pytest.fixture
def max_jitter(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda a, b: b)


@pytest.mark.parametrize(
    ("attempt", "expected"),
    [(0, 0.5), (1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0), (5, 10.0), (10, 10.0)],
)
def test_backoff_exact_values_without_jitter(no_jitter, attempt, expected):
    assert backoff_delay(attempt) == pytest.approx(expected)


def test_backoff_grows_until_cap(no_jitter):
    delays = [backoff_delay(attempt) for attempt in ATTEMPTS]

    assert delays == sorted(delays)
    uncapped = [d for d in delays if d < BACKOFF_MAX_S]
    assert len(set(uncapped)) == len(uncapped), "до потолка каждая пауза больше предыдущей"


@pytest.mark.parametrize("attempt", ATTEMPTS)
def test_backoff_never_exceeds_cap_plus_jitter(max_jitter, attempt):
    assert backoff_delay(attempt) <= BACKOFF_MAX_S + BACKOFF_JITTER_S


@pytest.mark.parametrize("attempt", ATTEMPTS)
def test_backoff_jitter_within_bounds(attempt):
    base = expected_without_jitter(attempt)

    for _ in range(200):
        delay = backoff_delay(attempt)
        assert base <= delay <= base + BACKOFF_JITTER_S


@pytest.mark.parametrize(
    ("base", "max_delay", "jitter", "attempt", "low", "high"),
    [
        (1.0, 30.0, 0.0, 3, 8.0, 8.0),
        (1.0, 5.0, 1.0, 10, 5.0, 6.0),
        (0.1, 1.0, 0.2, 0, 0.1, 0.3),
    ],
)
def test_backoff_custom_parameters(base, max_delay, jitter, attempt, low, high):
    delay = backoff_delay(attempt, base=base, max_delay=max_delay, jitter=jitter)

    assert low <= delay <= high
