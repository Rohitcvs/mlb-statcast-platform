"""Get a game's live feed, from the Bronze cache when possible.

    s3://bronze/live_feed/game_pk=823617/feed.json    raw JSON exactly as downloaded

A finished game's feed never changes, so it is downloaded once (politely: one request every 2.5 s at most,
with the shared retrying client) and every replay after that reads Bronze.
"""

import json
import logging

from pipeline.common import config, http, storage

log = logging.getLogger(__name__)

FEED_URL = "https://statsapi.mlb.com/api/v1.1/game/{game_pk}/feed/live"
REQUEST_INTERVAL_S = 2.5


def feed_key(game_pk: int) -> str:
    return f"live_feed/game_pk={game_pk}/feed.json"


class FeedSource:
    def __init__(self, client=None, session=None, pacer=None):
        self.client = client or storage.s3_client()
        self.session = session or http.polite_session()
        self.pacer = pacer or http.Pacer(REQUEST_INTERVAL_S)
        self.downloaded = 0

    def get(self, game_pk: int) -> dict:
        body = storage.get_bytes(self.client, config.BRONZE_BUCKET, feed_key(game_pk))
        if body is None:
            response = http.get(self.session, FEED_URL.format(game_pk=game_pk), self.pacer)
            body = response.content
            feed = json.loads(body)
            state = (feed.get("gameData") or {}).get("status", {}).get("abstractGameState")
            if state != "Final":
                raise ValueError(f"game {game_pk} is not final ({state}); only finished games are cached")
            storage.put_bytes(self.client, config.BRONZE_BUCKET, feed_key(game_pk), body, "application/json")
            self.downloaded += 1
            log.info(
                "Downloaded live feed %s (%d KB) -> s3://%s/%s",
                game_pk,
                len(body) // 1024,
                config.BRONZE_BUCKET,
                feed_key(game_pk),
            )
            return feed
        log.info("Live feed %s from the Bronze cache", game_pk)
        return json.loads(body)
