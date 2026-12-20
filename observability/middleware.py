import time

from starlette.types import ASGIApp, Receive, Scope, Send

from observability.metrics import HTTP_DURATION, HTTP_IN_FLIGHT, HTTP_REQUESTS

_SKIP_PATHS = {"/metrics", "/metrics/", "/health/live", "/health/ready"}


class MetricsMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in _SKIP_PATHS:
            await self.app(scope, receive, send)
            return

        HTTP_IN_FLIGHT.inc()
        started = time.perf_counter()
        status = 500

        async def send_wrapper(message: dict) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except Exception:
            status = 500
            raise
        finally:
            route = scope.get("route")
            path = route.path if route is not None else "unmatched"
            elapsed = time.perf_counter() - started
            HTTP_REQUESTS.labels(scope["method"], path, str(status)).inc()
            HTTP_DURATION.labels(scope["method"], path).observe(elapsed)
            HTTP_IN_FLIGHT.dec()
