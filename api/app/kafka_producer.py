import json
import uuid
from kafka import KafkaProducer
from app.config import settings

class GenAIProducer:
    def __init__(self):
        self._producer = KafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=5,
            linger_ms=10,
        )

    def send_request(self, prompt: str, model: str, max_tokens: int) -> str:
        """ Send a request to the Kafka topic"""
        request_id = str(uuid.uuid4())
        payload = {
            "request_id": request_id,
            "prompt": prompt,
            "model": model,
            "max_tokens": max_tokens,
        }
        self._producer.send(settings.KAFKA_TOPIC_REQUESTS, value=payload, key=request_id.encode())
        self._producer.flush()
        return request_id

producer_instance = GenAIProducer()