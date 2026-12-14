"""ComfyUI submission gate for the nightly GPU window."""

from datetime import datetime, time
from zoneinfo import ZoneInfo

from aiohttp import web
from server import PromptServer


def accepts_jobs(now):
    clock = now.time().replace(tzinfo=None)
    return clock >= time(23) or clock < time(7, 40)


@web.middleware
async def nightly_admission(request, handler):
    if request.method == "POST" and request.path.rstrip("/") in {"/prompt", "/api/prompt"}:
        if not accepts_jobs(datetime.now(ZoneInfo("Asia/Shanghai"))):
            return web.json_response(
                {"error": "Wan 2.2 accepts new jobs from 23:00 through 07:39 Asia/Shanghai."},
                status=503,
                headers={"Retry-After": "60"},
            )
    return await handler(request)


PromptServer.instance.app.middlewares.append(nightly_admission)
NODE_CLASS_MAPPINGS = {}
