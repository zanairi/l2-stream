"""Records the exchange's raw data over its own connection, independently of the engine.

Three things go into one file, one JSON object per line, exactly as the exchange sent them:
  stream  every order book change (what the engine reads too) and the exchange's own top 5 levels
  base    a full book (1,000 levels per side) after each connect, to rebuild the book from
  rest    a fresh book (100 levels per side) every 5 seconds, to check the engine against

usage: record.py OUTPUT_FILE   (stop with SIGTERM)
"""

import asyncio
import json
import signal
import sys
import time
import urllib.error
import urllib.request

import websockets

WS_URL = "wss://fstream.binance.com/public/stream?streams=btcusdt@depth@100ms/btcusdt@depth5@100ms"
REST_URL = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit="
REST_INTERVAL_SECS = 5
SILENCE_LIMIT_SECS = 20


def log(text):
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {text}", flush=True)


async def fetch_book(limit):
    def get():
        with urllib.request.urlopen(REST_URL + str(limit), timeout=10) as resp:
            return resp.read().decode()

    return await asyncio.to_thread(get)


def pause_after(error):
    """The engine shares this IP address, so a request limit must be respected here too."""
    if isinstance(error, urllib.error.HTTPError) and error.code in (418, 429):
        return max(60, int(error.headers.get("Retry-After") or 0))
    return REST_INTERVAL_SECS


async def record_base(write, conn, first_pu):
    """Fetches full books until one is new enough to connect to the first packet."""
    while True:
        wait = 1
        try:
            body = await fetch_book(1000)
            if json.loads(body)["lastUpdateId"] >= first_pu:
                write("base", conn, body)
                log(f"READY connection={conn}")
                return
        except Exception as e:
            log(f"base book failed: {e!r}")
            wait = pause_after(e)
        await asyncio.sleep(wait)


async def record_rest(write):
    while True:
        wait = REST_INTERVAL_SECS
        try:
            write("rest", 0, await fetch_book(100))
        except Exception as e:
            log(f"REST check failed: {e!r}")
            wait = pause_after(e)
        await asyncio.sleep(wait)


async def record_stream(write):
    conn, backoff = 0, 1
    while True:
        conn += 1
        base_task = None
        try:
            async with websockets.connect(WS_URL, max_size=None) as ws:
                log(f"connected connection={conn}")
                while True:
                    text = await asyncio.wait_for(ws.recv(), SILENCE_LIMIT_SECS)
                    write("stream", conn, text)
                    if base_task is None:
                        msg = json.loads(text)
                        if msg["stream"].endswith("@depth@100ms"):
                            base_task = asyncio.create_task(
                                record_base(write, conn, msg["data"]["pu"])
                            )
                            backoff = 1
        except (OSError, TimeoutError, websockets.WebSocketException) as e:
            log(f"DISCONNECTED connection={conn}: {e!r}; retrying in {backoff} s")
        finally:
            if base_task:
                base_task.cancel()
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 30)


async def main(path):
    with open(path, "w", encoding="utf-8") as out:

        def write(kind, conn, body):
            out.write(f'{{"kind":"{kind}","conn":{conn},"t":{time.time():.6f},"msg":{body}}}\n')

        tasks = asyncio.gather(record_stream(write), record_rest(write))
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, tasks.cancel)
        try:
            await tasks
        except asyncio.CancelledError:
            log("stopped")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
