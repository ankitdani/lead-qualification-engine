from fastapi import FastAPI
from app.routers import webhooks

app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="0.1.0",
)

app.include_router(webhooks.router)

@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "booted"}


# TODO: Wire v1 webhook/lead routers and GET /health/ready dependency checks here.
