"""Probe: does X-Goog-FieldMask shrink youtubei/v1/next responses without losing comments, tokens or related videos?

Usage: PROXY=pool python3 (or PROXY=socks5h://...) tools/yt_mask_probe.py [video_id ...]
Prints one line per response: status, comments, tokens, related videos, decoded KB, wire KB.
"""
from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from client import YtError, new_session, post_next  # noqa: E402
from parse import NEWEST_RE, NEXT_RE, first_token, parse_comments, related_videos  # noqa: E402

_W = "contents.twoColumnWatchNextResults"
_ENT = "frameworkUpdates.entityBatchUpdate.mutations.payload.commentEntityPayload"
_CONT = "continuationItemRenderer.continuationEndpoint.continuationCommand.token"
_ITEMS = f"continuationItems({_CONT},commentsHeaderRenderer.sortMenu.sortFilterSubMenuRenderer.subMenuItems(title,serviceEndpoint.continuationCommand.token))"

MASKS: dict[str, tuple[str | None, str | None]] = {  # name: (watch mask, comments mask)
    "full": (None, None),
    "narrow": (
        f"{_W}.results.results.contents.itemSectionRenderer(contents.{_CONT},sectionIdentifier),"
        f"{_W}.secondaryResults.secondaryResults.results(compactVideoRenderer(videoId,publishedTimeText),lockupViewModel(contentId,metadata),"
        f"itemSectionRenderer.contents(compactVideoRenderer(videoId,publishedTimeText),lockupViewModel(contentId,metadata)))",
        f"{_ENT}(properties,author(channelId,displayName,isVerified,isCreator),toolbar(likeCountNotliked,replyCount)),"
        f"onResponseReceivedEndpoints(reloadContinuationItemsCommand.{_ITEMS},appendContinuationItemsAction.{_ITEMS})",
    ),
    "coarse": (
        f"{_W}.results,{_W}.secondaryResults",
        f"{_ENT},onResponseReceivedEndpoints",
    ),
}


def row(label: str, text: str, wire: int, extra: str) -> str:
    return f"  {label:<9} {extra} | {len(text.encode()) / 1024:7.1f} KB decoded | {wire / 1024:6.1f} KB wire"


async def run_mask(session, vid: str, name: str) -> None:
    watch_mask, page_mask = MASKS[name]
    print(f" mask={name}")
    try:
        text, wire = await post_next(session, {"videoId": vid}, watch_mask)
        token = first_token(text)
        print(row("watch", text, wire, f"token={'yes' if token else 'NO'} related={len(related_videos(text))}"))
        if not token:
            return
        text, wire = await post_next(session, {"continuation": token}, page_mask)
        newest = NEWEST_RE.search(text)
        print(row("header", text, wire, f"newest={'yes' if newest else 'NO'}"))
        token = newest.group(1) if newest else token
        for page in (1, 2):
            text, wire = await post_next(session, {"continuation": token}, page_mask)
            comments = parse_comments(text, vid) or []
            full_fields = sum(bool(c.channel_id and c.username and c.likes is not None) for c in comments)
            nxt = NEXT_RE.findall(text)
            print(row(f"page {page}", text, wire, f"comments={len(comments)} full_fields={full_fields} next={'yes' if nxt else 'NO'}"))
            if not nxt:
                break
            token = nxt[-1]
    except YtError as exc:
        print(f"  failed: {exc}")
    except Exception as exc:  # noqa: BLE001
        print(f"  failed: {type(exc).__name__}: {str(exc)[:100]}")


async def main() -> None:
    videos = sys.argv[1:] or ["dQw4w9WgXcQ", "9bZkp7q19f0"]
    proxy = os.getenv("PROXY") or None
    if proxy == "pool":  # start the VPN nodes and use one of them
        import config
        from nodes import NodePool
        from stats import Stats
        pool = NodePool(config.load(), Stats())
        if not await pool.refresh():
            raise SystemExit("no working VPN node")
        proxy = pool.pick()
    async with new_session(proxy) as session:
        for vid in videos:
            print(f"video {vid}")
            for name in MASKS:
                await run_mask(session, vid, name)


if __name__ == "__main__":
    asyncio.run(main())
