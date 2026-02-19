from app.core.rate_limit import SlidingWindowRateLimiter


def test_rate_limiter_rejects_over_limit():
    limiter = SlidingWindowRateLimiter(max_events=1, window_seconds=60, max_keys=100)
    assert limiter.allow("sender-a") is True
    assert limiter.allow("sender-a") is False


def test_rate_limiter_evicts_oldest_sender_when_key_budget_exceeded():
    limiter = SlidingWindowRateLimiter(max_events=5, window_seconds=60, max_keys=2)

    assert limiter.allow("sender-a") is True
    assert limiter.allow("sender-b") is True
    assert len(limiter._events) == 2  # noqa: SLF001

    assert limiter.allow("sender-c") is True
    assert len(limiter._events) == 2  # noqa: SLF001
    assert "sender-c" in limiter._events  # noqa: SLF001
    assert len({"sender-a", "sender-b"} & set(limiter._events.keys())) == 1  # noqa: SLF001
