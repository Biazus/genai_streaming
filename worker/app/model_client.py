import json
import os
import time
import httpx

FAKE_MODEL_URL = os.getenv(
    "FAKE_MODEL_URL",
    "http://fake-model-provider:9000/v1/chat/completions/stream",
)
REQUEST_TIMEOUT = float(os.getenv("MODEL_REQUEST_TIMEOUT", 30))
MAX_RETRIES = int(os.getenv("MODEL_MAX_RETRIES", 3))

class ModelProviderError(Exception):
    pass

def stream_completion(prompt: str, model: str, max_tokens: int):
    """
    Faz a chamada HTTP em streaming ao provedor do modelo (simulando um
    third-party provider real, como OpenAI ou Anthropic), repassando cada
    token conforme chega, sem esperar a resposta completa.
    Implementa retry com backoff exponencial para falhas transitórias
    de rede ou indisponibilidade do provedor.
    """
    payload = {"prompt": prompt, "model": model, "max_tokens": max_tokens}
    attempt = 0

    while attempt < MAX_RETRIES:
        try:
            with httpx.Client(timeout=REQUEST_TIMEOUT) as client:
                with client.stream("POST", FAKE_MODEL_URL, json=payload) as response:
                    response.raise_for_status()
                    for line in response.iter_lines():
                        if not line or not line.startswith("data: "):
                            continue
                        raw = line[len("data: "):]
                        if raw.strip() == "[DONE]":
                            return
                        yield json.loads(raw)
            return
        except (httpx.ConnectError, httpx.TimeoutException, httpx.HTTPStatusError) as exc:
            attempt += 1
            wait = 2 ** attempt
            print(f"[ModelClient] Falha ao contatar o provedor (tentativa {attempt}/{MAX_RETRIES}): {exc}. Retentando em {wait}s...")
            time.sleep(wait)

    raise ModelProviderError(f"Provedor do modelo indisponível após {MAX_RETRIES} tentativas.")