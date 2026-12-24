"""Probe: which search filter leads to the most fresh comments?

Usage: PROXY=pool python3 (or PROXY=socks5h://...) tools/yt_search_probe.py [query]
For each filter: videos found, then comments younger than 3 h on the Newest page of the first 8 of them.
"""
from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from client import PAGE_MASK, WATCH_MASK, new_session, post_next, post_search  # noqa: E402
from parse import NEWEST_RE, age_seconds, first_token, parse_comments, related_videos  # noqa: E402

FILTERS = {"today+popular": "CAMSBAgCEAE=", "today": "EgQIAhAB", "week+popular": "CAMSBAgDEAE="}


async def fresh_comments(session, vid: str) -> int:
    text, _ = await post_next(session, {"videoId": vid}, WATCH_MASK)
    token = first_token(text)
    if not token:
        return 0
    text, _ = await post_next(session, {"continuation": token}, PAGE_MASK)
    m = NEWEST_RE.search(text)
    text, _ = await post_next(session, {"continuation": m.group(1) if m else token}, PAGE_MASK)
    ages = [age_seconds(c.age_label) for c in parse_comments(text, vid) or []]
    return sum(a is not None and a <= 3 * 3600 for a in ages)


async def main() -> None:
    query = sys.argv[1] if len(sys.argv) > 1 else "news"
    proxy = os.getenv("PROXY") or None
    if proxy == "pool":
        import config
        from nodes import NodePool
        from stats import Stats
        pool = NodePool(config.load(), Stats())
        if not await pool.refresh():
            raise SystemExit("no working VPN node")
        proxy = pool.pick()
    async with new_session(proxy) as session:
        for name, params in FILTERS.items():
            try:
                text, wire = await post_search(session, {"query": query, "params": params})
                videos = related_videos(text)
                counts = [await fresh_comments(session, v) for v in list(videos)[:8]]
                print(f"{name:<14} videos={len(videos)} oldest_h={max(videos.values(), default=0) // 3600} fresh_per_video={counts} wire={wire // 1024}KB")
            except Exception as exc:  # noqa: BLE001
                print(f"{name:<14} failed: {type(exc).__name__}: {str(exc)[:100]}")


if __name__ == "__main__":
    asyncio.run(main())
