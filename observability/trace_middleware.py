import logging

from starlette.types import ASGIApp, Receive, Scope, Send

from observability.trace import new_trace_id, set_trace_id, setup_json_logging, trace_id_var

logger = logging.getLogger("api")


class TraceMiddleware:
    """Берёт trace_id из X-Request-ID или создаёт новый и возвращает его в ответе."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        setup_json_logging("api.jsonl")
        headers = {key.decode("latin1").lower(): value.decode("latin1") for key, value in scope["headers"]}
        incoming = headers.get("x-request-id", "").strip()
        trace_id = incoming or new_trace_id()
        token = set_trace_id(trace_id)
        status_code = 500

        async def send_wrapper(message: dict) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                raw = list(message.get("headers", []))
                raw.append((b"x-request-id", trace_id.encode("latin1")))
                message = {**message, "headers": raw}
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
            logger.info("%s %s -> %s", scope["method"], scope["path"], status_code)
        finally:
            trace_id_var.reset(token)
