import asyncio
import json
import random
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

app = FastAPI(title="Fake Model Provider")

VOCAB = [
    "Olá", "como", "posso", "ajudar", "hoje", "?", "Este", "é", "um", "modelo",
    "de", "linguagem", "fictício", "gerando", "tokens", "em", "tempo", "real",
    "para", "demonstrar", "o", "pipeline", "de", "streaming", "com", "Kafka",
    "e", "Redis", ".",
]

class CompletionRequest(BaseModel):
    prompt: str
    model: str = "fake-gpt-mini"
    max_tokens: int = Field(default=50, ge=1, le=500)

def build_tokens(prompt: str, max_tokens: int):
    """ Builds a list of tokens based on the prompt and max_tokens.
        this block might look strange, but basically
        it's just a way to simulate a real provider generating tokens
        in a deterministic way (same seed for the same prompt),
        but in a very simple way for demonstration purposes.
        In a real provider, this would be a more complex process involving
        generating tokens from a model, handling latency, and more.
    """
    seed = sum(ord(c) for c in prompt)
    rng = random.Random(seed)
    n = min(max_tokens, rng.randint(15, max_tokens))
    return [rng.choice(VOCAB) for _ in range(n)]

async def event_generator(prompt: str, max_tokens: int):
    """
    Generates a stream of tokens for the given prompt and max_tokens.
    """
    tokens = build_tokens(prompt, max_tokens)
    for index, token in enumerate(tokens):
        chunk = {"token": token, "index": index, "finish_reason": None}
        yield f"data: {json.dumps(chunk)}\n\n"
        await asyncio.sleep(0.08)  # simula latência de rede e de geração de um provider real

    final_chunk = {"token": "", "index": -1, "finish_reason": "stop"}
    yield f"data: {json.dumps(final_chunk)}\n\n"
    yield "data: [DONE]\n\n"

@app.post("/v1/chat/completions/stream")
async def stream_completion(request: CompletionRequest):
    """
    Emulating a third party API (streaming the response token by token using Server-sent events)
    """
    return StreamingResponse(
        event_generator(request.prompt, request.max_tokens),
        media_type="text/event-stream",
    )

@app.get("/health")
async def health():
    return {"status": "ok"}