import json
import os
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from app.model_client import stream_completion, ModelProviderError
from app.redis_publisher import publish_tokens
from app.db import save_conversation

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_REQUESTS = os.getenv("KAFKA_TOPIC_REQUESTS", "genai-requests")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "genai-worker-group")

def build_consumer(retries=10, delay=5):
    for attempt in range(retries):
        try:
            return KafkaConsumer(
                KAFKA_TOPIC_REQUESTS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_CONSUMER_GROUP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
        except NoBrokersAvailable:
            print(f"Kafka indisponível, tentativa {attempt + 1}/{retries}...")
            time.sleep(delay)
    raise RuntimeError("Não foi possível conectar ao Kafka após múltiplas tentativas.")

def run():
    consumer = build_consumer()
    print("Worker consumidor iniciado. Aguardando mensagens no tópico:", KAFKA_TOPIC_REQUESTS)

    for message in consumer:
        data = message.value
        request_id = data["request_id"]
        prompt = data["prompt"]
        model = data.get("model", "fake-gpt-mini")
        max_tokens = data.get("max_tokens", 50)

        print(f"[Worker] Requisição {request_id} recebida. Chamando o provedor do modelo...")

        try:
            token_events = stream_completion(prompt, model, max_tokens)
            full_response = publish_tokens(request_id, token_events)
            save_conversation(request_id, prompt, model, full_response, status="completed")
            print(f"[Worker] Requisição {request_id} concluída com sucesso.")
        except ModelProviderError as exc:
            print(f"[Worker] Provedor indisponível para {request_id}: {exc}")
            save_conversation(request_id, prompt, model, response=None, status="failed")
        except Exception as exc:
            print(f"[Worker] Erro inesperado ao processar {request_id}: {exc}")
            save_conversation(request_id, prompt, model, response=None, status="failed")

if __name__ == "__main__":
    run()