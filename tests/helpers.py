import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from aiohttp import web

from scanner.signals import Candle


def ms(y, m, d, h=0):
    return int(datetime(y, m, d, h, tzinfo=timezone.utc).timestamp() * 1000)


def candle(o, c, t=0, hi=None, lo=None):
    return Candle(o, max(o, c) if hi is None else hi, min(o, c) if lo is None else lo, c, t)


def run(coro):
    return asyncio.run(coro)


@asynccontextmanager
async def server(handler):
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    try:
        yield f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"
    finally:
        await runner.cleanup()
