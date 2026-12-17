"""FastAPI entry point. Serves the JSON API and the built React app.

Run: uvicorn main:app --port 8000
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from fraudvision_app import __version__
from fraudvision_app.api.routes import router
from fraudvision_app.api.state import AppState, build_state

log = logging.getLogger("fraudvision")
DIST = Path(__file__).parent / "frontend" / "dist"

_SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "same-origin",
    "Content-Security-Policy": "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'",
}


def create_app(state: AppState | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if state is None:
            app.state.fv = build_state()
        app.state.fv.activity.start()
        yield
        app.state.fv.activity.stop()  # flush what is still queued

    app = FastAPI(title="FraudVision API", version=__version__, lifespan=lifespan,
                  docs_url="/api/docs", openapi_url="/api/openapi.json")
    if state is not None:  # tests inject a ready state
        app.state.fv = state

    @app.middleware("http")
    async def headers(request: Request, call_next):
        response = await call_next(request)
        for k, v in _SECURITY_HEADERS.items():
            response.headers.setdefault(k, v)
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(ValueError)
    async def bad_value(_: Request, exc: ValueError):
        return JSONResponse({"detail": str(exc)}, status_code=400)

    @app.exception_handler(Exception)
    async def unexpected(_: Request, exc: Exception):
        log.exception("unhandled error")  # details stay in the log, not in the response
        return JSONResponse({"detail": "Internal error. Check the app logs."}, status_code=500)

    app.include_router(router)

    if DIST.is_dir():
        app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")

        @app.get("/{path:path}", include_in_schema=False)
        def spa(path: str):
            if path.startswith("api/"):
                raise HTTPException(404)
            target = (DIST / path).resolve()
            if path and DIST.resolve() in target.parents and target.is_file():
                return FileResponse(target)
            return FileResponse(DIST / "index.html")

    return app


app = create_app()
