"""
angelone_ws.py
──────────────
Live NSE prices over Angel One's SmartStream websocket (smart-stream, LTP mode).

REST market quotes take 50 tokens per call, 1 call/sec; one websocket holds up to
1000 tokens and pushes every price change. fetch_angelone_ltp_map() asks here
first and only uses REST for whatever the socket has not delivered.

One background thread per process owns the connection: it connects on first use,
subscribes tokens as they are asked for, sends the "ping" heartbeat, and
reconnects (re-subscribing everything) when the link drops. Prices are dropped on
disconnect, so a stale price is never served.

SmartApi's SmartWebSocketV2 is not used: it disables TLS certificate checks and
logs every tick.
"""

from __future__ import annotations

import json
import logging
import struct
import threading
import time
from typing import Any

log = logging.getLogger(__name__)

URL = "wss://smartapisocket.angelone.in/smart-stream"
NSE_CM = 1
LTP_MODE = 1
MAX_TOKENS = 1000          # Angel's limit per connection
_SUBSCRIBE_BATCH = 500
_PING_SECONDS = 10
_SILENCE_SECONDS = 35      # not even a pong for this long: the link is dead


class _Feed:
    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._wanted: dict[str, None] = {}      # NSE tokens, in the order asked
        self._prices: dict[str, float] = {}
        self._thread: threading.Thread | None = None
        self._db: Any = None
        self.connected = False
        self.failed = False                      # last attempt failed: don't make callers wait

    def get(self, db, tokens: list[str], wait: float) -> dict[str, float]:
        with self._cond:
            self._db = db
            for token in tokens:
                if token not in self._wanted and len(self._wanted) < MAX_TOKENS:
                    self._wanted[token] = None
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._run, name="angelone-ws", daemon=True)
                self._thread.start()
            expected = [t for t in tokens if t in self._wanted]
            if not self.failed:
                self._cond.wait_for(lambda: all(t in self._prices for t in expected), timeout=wait)
            return {t: self._prices[t] for t in tokens if t in self._prices}

    # ── background thread ────────────────────────────────────────────────────
    def _run(self) -> None:
        delay = 2
        fresh_login = False
        while True:
            try:
                self._session(fresh_login)
            except Exception as exc:
                log.warning("[angelone-ws] disconnected: %s", exc)
            was_connected = self.connected
            with self._cond:
                self.connected = False
                self.failed = True
                self._prices.clear()
            # never got connected: the login session may have expired
            fresh_login = not was_connected
            delay = 2 if was_connected else min(delay * 2, 60)
            time.sleep(delay)

    def _session(self, fresh_login: bool) -> None:
        import websocket  # websocket-client
        from scanner.angelone import _quote_client, load_angelone_credentials

        creds = load_angelone_credentials(self._db)
        client = _quote_client(self._db, fresh=fresh_login)
        ws = websocket.create_connection(
            URL,
            timeout=15,
            header={
                "Authorization": f"Bearer {client.access_token}",
                "x-api-key": creds["api_key"],
                "x-client-code": creds["client_code"],
                "x-feed-token": client.feed_token,
            },
        )
        log.info("[angelone-ws] connected")
        try:
            ws.settimeout(0.3)
            self.connected = True
            subscribed: set[str] = set()
            last_ping = last_heard = time.monotonic()
            while True:
                with self._cond:
                    new = [t for t in self._wanted if t not in subscribed]
                for i in range(0, len(new), _SUBSCRIBE_BATCH):
                    batch = new[i:i + _SUBSCRIBE_BATCH]
                    ws.send(json.dumps({
                        "correlationID": "scanner",
                        "action": 1,
                        "params": {"mode": LTP_MODE, "tokenList": [{"exchangeType": NSE_CM, "tokens": batch}]},
                    }))
                    subscribed.update(batch)

                now = time.monotonic()
                if now - last_ping >= _PING_SECONDS:
                    ws.send("ping")
                    last_ping = now
                if now - last_heard > _SILENCE_SECONDS:
                    raise ConnectionError("no data or heartbeat from server")

                try:
                    message = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                if not message:
                    raise ConnectionError("connection closed by server")
                last_heard = time.monotonic()
                if isinstance(message, bytes):
                    self._on_tick(message)
                elif message != "pong":
                    log.warning("[angelone-ws] server message: %s", message)
        finally:
            ws.close()

    def _on_tick(self, data: bytes) -> None:
        # byte 0 mode · 1 exchange · 2-26 token · 43-50 last traded price in paise (little endian)
        if len(data) < 51:
            return
        token = data[2:27].split(b"\x00", 1)[0].decode("ascii", "ignore")
        ltp = struct.unpack("<q", data[43:51])[0] / 100.0
        if token and ltp > 0:
            with self._cond:
                self._prices[token] = round(ltp, 2)
                self.failed = False
                self._cond.notify_all()


_feed = _Feed()


def get_live_ltps(db, tokens: list[str], wait: float = 1.5) -> dict[str, float]:
    """{nse_token: ltp} from the websocket for as many of `tokens` as it has.

    New tokens are subscribed, and the call waits up to `wait` seconds for their first price.
    """
    return _feed.get(db, [str(t) for t in tokens], wait)
