from __future__ import annotations

import time
from collections import defaultdict, deque


class SlidingWindowRateLimiter:
    def __init__(
        self,
        max_events: int,
        window_seconds: int = 60,
        *,
        max_keys: int = 5000,
    ) -> None:
        self.max_events = max_events
        self.window_seconds = window_seconds
        self.max_keys = max_keys
        self._events: dict[str, deque[float]] = defaultdict(deque)
        self._last_seen: dict[str, float] = {}

    def allow(self, key: str) -> bool:
        now = time.time()
        if key not in self._events and len(self._events) >= self.max_keys:
            self._evict_one()

        queue = self._events[key]
        threshold = now - self.window_seconds

        while queue and queue[0] < threshold:
            queue.popleft()

        if len(queue) >= self.max_events:
            self._last_seen[key] = now
            return False

        queue.append(now)
        self._last_seen[key] = now
        return True

    def _evict_one(self) -> None:
        # Prefer evicting idle senders with no remaining events in the active window.
        empty_keys = [sender for sender, events in self._events.items() if not events]
        for sender in empty_keys:
            self._events.pop(sender, None)
            self._last_seen.pop(sender, None)
            if len(self._events) < self.max_keys:
                return

        if not self._last_seen:
            return

        oldest_sender = min(self._last_seen, key=self._last_seen.get)
        self._events.pop(oldest_sender, None)
        self._last_seen.pop(oldest_sender, None)
