import asyncio
import json
from fastapi import FastAPI, HTTPException
from sse_starlette.sse import EventSourceResponse
from app.schemas import GenerateRequest, GenerateResponse
from app.kafka_producer import producer_instance
from app.redis_client import get_redis_client
from app.db import init_db, get_conversation

app = FastAPI(title="GenAI Streaming Pipeline")

@app.on_event("startup")
async def startup():
    await init_db()

@app.post("/generate", response_model=GenerateResponse)
async def generate(request: GenerateRequest):
    request_id = producer_instance.send_request(
        prompt=request.prompt,
        model=request.model,
        max_tokens=request.max_tokens,
    )
    return GenerateResponse(
        request_id=request_id,
        status="queued",
        stream_url=f"/stream/{request_id}",
    )

@app.get("/stream/{request_id}")
async def stream(request_id: str):
    """
    Lê do Redis Stream a partir do início (last_id="0"), garantindo que
    mesmo um cliente que conecte atrasado receba todo o histórico de tokens
    já publicados, e depois continue recebendo novos tokens em tempo real.
    """
    redis_client = get_redis_client()
    stream_key = f"genai-tokens:{request_id}"

    async def event_generator():
        last_id = "0"
        while True:
            response = await redis_client.xread({stream_key: last_id}, block=5000, count=10)
            if not response:
                continue
            _, messages = response[0]
            for message_id, fields in messages:
                last_id = message_id
                data = json.loads(fields["payload"])
                yield {"event": "token", "data": json.dumps(data)}
                if data.get("done"):
                    return

    return EventSourceResponse(event_generator())

@app.get("/conversation/{request_id}")
async def conversation(request_id: str):
    result = await get_conversation(request_id)
    if not result:
        raise HTTPException(status_code=404, detail="Requisição não encontrada")
    return result

@app.get("/health")
async def health():
    return {"status": "ok"}