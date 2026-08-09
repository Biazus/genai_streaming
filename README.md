# GenAI Streaming Pipeline

<p align="center">
  <a href="#português">🇧🇷 Português</a> | <a href="#english">🇺🇸 English</a>
</p>

---

<a name="português"></a>
## 🇧🇷 Português

### Sobre o Projeto

Este é um **projeto educacional** que simula, de ponta a ponta, como funciona o streaming de tokens em aplicações modernas de GenAI (o efeito "máquina de escrever" que você vê em produtos como ChatGPT ou Claude). O objetivo não é entregar um LLM real, mas sim demonstrar de forma simples e reproduzível a arquitetura por trás desse tipo de sistema: fila de mensagens, processamento assíncrono, chamada a um provedor externo e entrega incremental da resposta ao cliente final.

É indicado para quem quer aprender, na prática, conceitos como: filas de mensagens com Kafka, streaming de dados em tempo real com Redis, Server-Sent Events (SSE) com FastAPI, e como orquestrar múltiplos serviços com Docker Compose.

Nenhum modelo de linguagem real é usado. Um serviço fictício (`fake-model-provider`) simula o comportamento de um provedor de LLM de terceiro (como OpenAI ou Anthropic), gerando tokens aleatórios com atraso artificial, apenas para fins de demonstração do fluxo.

### Arquitetura

```
Cliente → FastAPI (produtor) → Kafka (fila) → Worker (consumidor)
   → Fake Model Provider (HTTP streaming, simula um terceiro)
   → Worker → Redis (streams) → FastAPI (webhook SSE) → Cliente
```

| Serviço | Papel |
|---|---|
| `api` | Expõe os endpoints HTTP: dispara a geração e faz o streaming da resposta via SSE |
| `worker` | Consome o Kafka, chama o provedor do modelo, republica os tokens no Redis |
| `fake-model-provider` | Simula um LLM de terceiro, retornando tokens em streaming HTTP |
| `kafka` + `zookeeper` | Fila de mensagens entre a API e o worker |
| `redis` | Armazena e distribui os tokens em tempo real (Redis Streams) |
| `sqlite` | Persiste o histórico das conversas (arquivo em volume) |

### Estrutura do Repositório

```
genai-streaming-pipeline/
├── docker-compose.yml
├── .env.example
├── README.md
├── api/
├── worker/
├── fake-model-provider/
└── data/sqlite/
```

### Pré-requisitos

- Docker Desktop instalado, com WSL2 habilitado (recomendado no Windows)
- Docker Compose (já incluso no Docker Desktop)

### Configuração

Copie o arquivo de exemplo de variáveis de ambiente e ajuste se necessário:


```powershell 
copy .env.example .env
```

### Executando o projeto


```powershell 
docker compose up --build -d
```

Para escalar o worker horizontalmente (múltiplos consumidores do mesmo grupo Kafka):

```powershell 
docker compose up -d --scale worker=3
```


### Exemplo de Uso

Disparando uma geração de resposta:


```powershell 
$body = @{ prompt = "Explique o que e streaming de tokens"; max_tokens = 30 } | ConvertTo-Json
Invoke-RestMethod -Uri "http://localhost:8000/generate" -Method Post -Body $body -ContentType "application/json"
```



Isso retorna um `request_id` e a URL de streaming. Consumindo os tokens em tempo real:


```powershell 
curl.exe -N http://localhost:8000/stream/{request_id}
```


Consultando o histórico persistido no SQLite:


```powershell 
curl.exe http://localhost:8000/conversation/{request_id}
```




Também é possível explorar e testar todos os endpoints via Swagger, em `http://localhost:8000/docs`.

### Escalabilidade

O Kafka desacopla a API do processamento pesado, permitindo que ambos escalem de forma independente. O worker pode ser replicado horizontalmente (respeitando o número de partições do tópico), a API pode rodar atrás de um load balancer por ser stateless, e o Redis pode evoluir para um cluster caso o volume de streams simultâneos cresça. O SQLite, usado aqui por simplicidade, deve ser substituído por um banco como PostgreSQL antes de qualquer uso em produção real.

### Manutenção e Boas Práticas

Recomenda-se, para evolução do projeto: adicionar uma dead letter queue para mensagens que falham repetidamente, implementar observabilidade (logs estruturados, métricas e tracing), adotar um circuit breaker nas chamadas ao provedor do modelo, e nunca versionar o arquivo `.env` com segredos reais (use `.env.example` como referência).

### Aviso

Este projeto tem finalidade exclusivamente didática. O `fake-model-provider` não realiza nenhuma geração real de linguagem natural; ele apenas simula, de forma simplificada, o comportamento de streaming de um provedor real de LLM.

---

<a name="english"></a>
## 🇺🇸 English

### About the Project

This is an **educational project** that simulates, end-to-end, how token streaming works in modern GenAI applications (the "typewriter" effect you see in products like ChatGPT or Claude). The goal is not to deliver a real LLM, but to demonstrate, in a simple and reproducible way, the architecture behind this kind of system: message queues, asynchronous processing, calls to an external provider, and incremental delivery of the response to the end client.

It's aimed at anyone who wants to learn, hands-on, concepts such as: message queues with Kafka, real-time data streaming with Redis, Server-Sent Events (SSE) with FastAPI, and how to orchestrate multiple services with Docker Compose.

No real language model is used. A fictional service (`fake-model-provider`) simulates the behavior of a third-party LLM provider (like OpenAI or Anthropic), generating random tokens with artificial delay, purely for demonstration purposes.

### Architecture

```
Client → FastAPI (producer) → Kafka (queue) → Worker (consumer)
   → Fake Model Provider (HTTP streaming, simulates a third party)
   → Worker → Redis (streams) → FastAPI (SSE webhook) → Client
```

| Service | Role |
|---|---|
| `api` | Exposes the HTTP endpoints: triggers generation and streams the response via SSE |
| `worker` | Consumes from Kafka, calls the model provider, republishes tokens to Redis |
| `fake-model-provider` | Simulates a third-party LLM, returning tokens via HTTP streaming |
| `kafka` + `zookeeper` | Message queue between the API and the worker |
| `redis` | Stores and distributes tokens in real time (Redis Streams) |
| `sqlite` | Persists conversation history (file on a mounted volume) |

### Repository Structure

```
genai-streaming-pipeline/
├── docker-compose.yml
├── .env.example
├── README.md
├── api/
├── worker/
├── fake-model-provider/
└── data/sqlite/
```

### Prerequisites

- Docker Desktop installed, with WSL2 enabled (recommended on Windows)
- Docker Compose (already included with Docker Desktop)

### Setup

Copy the example environment file and adjust it if needed:


```powershell 
copy .env.example .env
```

### Running the Project

```powershell 
docker compose up --build -d
```

To scale the worker horizontally (multiple consumers in the same Kafka group):

```powershell 
docker compose up -d --scale worker=3
```

### Usage Example

Triggering a response generation:

```powershell 
$body = @{ prompt = "Explain what token streaming is"; max_tokens = 30 } | ConvertTo-Json
Invoke-RestMethod -Uri "http://localhost:8000/generate" -Method Post -Body $body -ContentType "application/json"
```

This returns a `request_id` and the streaming URL. Consuming tokens in real time:

```powershell 
curl.exe -N http://localhost:8000/stream/{request_id}
```

Checking the persisted history in SQLite:


```powershell 
curl.exe http://localhost:8000/conversation/{request_id}
```

You can also explore and test all endpoints via Swagger, at `http://localhost:8000/docs`.

### Scalability

Kafka decouples the API from the heavy processing, allowing both to scale independently. The worker can be horizontally replicated (respecting the topic's partition count), the API can run behind a load balancer since it's stateless, and Redis can evolve into a cluster if the volume of concurrent streams grows. SQLite, used here for simplicity, should be replaced with a database like PostgreSQL before any real production use.

### Maintenance and Best Practices

For further evolution of the project, it's recommended to: add a dead letter queue for repeatedly failing messages, implement observability (structured logs, metrics, and tracing), adopt a circuit breaker for calls to the model provider, and never commit the `.env` file with real secrets to version control (use `.env.example` as a reference instead).

### Disclaimer

This project is for educational purposes only. The `fake-model-provider` does not perform any real natural language generation; it merely simulates, in a simplified way, the streaming behavior of a real LLM provider.