from pydantic import BaseModel, Field

class GenerateRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=4000)
    model: str = Field(default="fake-gpt-mini")
    max_tokens: int = Field(default=50, ge=1, le=500)

class GenerateResponse(BaseModel):
    request_id: str
    status: str
    stream_url: str