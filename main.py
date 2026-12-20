from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from clients.postgres import PoolAcquireTimeout
from observability.middleware import MetricsMiddleware
from observability.trace_middleware import TraceMiddleware
from routers.health import router as health_router
from routers.predict import router as predict_router
from routers.users import router as user_router

app = FastAPI(title="Moderation API")
app.add_middleware(MetricsMiddleware)
app.add_middleware(TraceMiddleware)

app.include_router(user_router)
app.include_router(predict_router)
app.include_router(health_router)


@app.get("/metrics", include_in_schema=False)
@app.get("/metrics/", include_in_schema=False)
def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=400,
        content={"detail": jsonable_encoder(exc.errors())},
    )


@app.exception_handler(PoolAcquireTimeout)
async def pool_timeout_handler(request: Request, exc: PoolAcquireTimeout):
    return JSONResponse(status_code=503, content={"detail": "Database is busy"})


@app.get("/")
async def root():
    return {"message": "Hello World"}
