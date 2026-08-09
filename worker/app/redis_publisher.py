import json
import os
import redis

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
STREAM_TTL_SECONDS = int(os.getenv("STREAM_TTL_SECONDS", 3600))

_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# Using edis streams here (if I don't use streams I'd lose messages
# in case of late access)

def publish_tokens(request_id: str, token_events):
    stream_key = f"genai-tokens:{request_id}"
    full_response = []

    for event in token_events:
        if event.get("finish_reason") == "stop":
            break
        token = event["token"]
        full_response.append(token)
        _client.xadd(stream_key, {"payload": json.dumps({
            "token": token,
            "index": event["index"],
            "done": False,
        })})

    _client.xadd(stream_key, {"payload": json.dumps({"token": "", "index": -1, "done": True})})
    _client.expire(stream_key, STREAM_TTL_SECONDS)
    return " ".join(full_response)