# Event-Driven RAG Pipeline

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat&logo=fastapi&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green.svg)

An asynchronous Retrieval-Augmented Generation (RAG) pipeline that decouples document ingestion, chunking, and vector indexing from real-time LLM querying using an event-driven architecture.

---

## Overview

Traditional synchronous RAG pipelines run file parsing, text splitting, and embedding generation inside the HTTP request cycle. On large or concurrent uploads, this causes request timeouts, high tail latency, and tight coupling between ingestion and search.

This pipeline separates the **write path** (event-driven ingestion and indexing) from the **read path** (low-latency semantic retrieval and generation):

- **Non-Blocking Ingestion:** Document uploads publish an event and return `202 Accepted` immediately while background workers process the file.
- **Independent Scaling:** Embedding and indexing workers scale horizontally based on queue depth without impacting query API latency.
- **Fault Tolerance & Retries:** Transient parsing or embedding errors retry with backoff and route persistent failures to a Dead-Letter Queue (DLQ).
- **Idempotent Indexing:** Deterministic chunk hashing prevents duplicate vectors when events are replayed.

---

## Architecture

```mermaid
flowchart LR
    Client[Client / Webhook] -->|POST /ingest| API[Ingestion & Query API]
    API -->|Store Raw File| Storage[(Object / Local Storage)]
    API -->|Publish document.uploaded| Broker[[Event Broker / Queue]]
    Broker -->|Consume Event| Worker[Async Indexing Worker]
    Worker -->|Extract & Chunk| Chunker[Text Splitter & Embedder]
    Chunker -->|Upsert Vectors| VectorDB[(Vector Database)]
    Client -->|POST /query| API
    API -->|Semantic Search| VectorDB
    API -->|Context + Prompt| LLM[LLM Provider]
    LLM -->|Grounded Answer| Client
```

### Pipeline Stages

1. **Ingestion Producer (`POST /ingest`):** Validates incoming files, persists raw payloads, and publishes a `document.uploaded` event with document metadata.
2. **Event Broker:** Buffers ingestion events and distributes tasks across consumer workers (`Redis Streams` / `Kafka` / `RabbitMQ`).
3. **Indexing Consumer:** Consumes events asynchronously, parses documents, splits text into overlapping chunks, generates embeddings, and upserts vectors into the vector database.
4. **Retrieval & Generation Service (`POST /query`):** Embeds user queries, retrieves top-$k$ relevant chunks with metadata filters, and synthesizes grounded answers via the LLM.

---

## Tech Stack

| Component | Technology | Role |
| :--- | :--- | :--- |
| **Backend API** | FastAPI (Python 3.11+) | Async ingestion & query endpoints |
| **Event Broker** | Redis Streams / Apache Kafka | Asynchronous event decoupling & buffering |
| **Background Workers** | Python Async Workers / Celery | Document parsing, chunking & embedding |
| **Vector Database** | Qdrant / pgvector / Chroma | Dense vector storage & similarity search |
| **Embeddings & LLM** | OpenAI / Gemini / Ollama | Embedding generation & grounded synthesis |
| **Containerization** | Docker & Docker Compose | Multi-service local orchestration |

---

## Project Structure

```text
event-driven-rag-pipeline/
├── src/
│   ├── api/                 # FastAPI routes (/ingest, /query, /health)
│   ├── producers/           # Event schemas and broker publishers
│   ├── consumers/           # Background ingestion & embedding workers
│   ├── processing/          # Document loaders, chunkers, and embedders
│   ├── retrieval/           # Vector search, context assembly, and LLM client
│   └── core/                # Config, logging, and shared dependencies
├── tests/                   # Unit and integration tests
├── docker-compose.yml       # API, worker, broker, and vector DB services
├── Dockerfile               # Application container definition
├── requirements.txt         # Python dependencies
├── .env.example             # Environment variable template
└── README.md
```

---

## Getting Started

### Prerequisites

- Docker and Docker Compose (or Python 3.11+ for local development)
- An API key for your LLM/embedding provider (or a local Ollama instance)

### 1. Clone the Repository

```bash
git clone [https://github.com/Parthnvm/event-driven-rag-pipeline.git](https://github.com/Parthnvm/event-driven-rag-pipeline.git)
cd event-driven-rag-pipeline
```

### 2. Configure Environment Variables

```bash
cp .env.example .env
```

Update `.env` with your configuration:

```env
# LLM & Embeddings
LLM_PROVIDER=openai
OPENAI_API_KEY=your_api_key_here
EMBEDDING_MODEL=text-embedding-3-small
LLM_MODEL=gpt-4o-mini

# Event Broker
BROKER_URL=redis://redis:6379/0
INGESTION_STREAM=document.events

# Vector Database
VECTOR_DB_URL=http://qdrant:6333
COLLECTION_NAME=documents
```

### 3. Start Services with Docker Compose

```bash
docker compose up --build -d
```

Verify that all services are running:

```bash
curl http://localhost:8000/health
```

---

## Usage

### Ingest a Document (Asynchronous)

```bash
curl -X POST "http://localhost:8000/ingest" \
  -F "file=@./docs/sample.pdf"
```

**Response (`202 Accepted`):**
```json
{
  "status": "queued",
  "document_id": "doc_8f92a1b4",
  "event": "document.uploaded"
}
```

### Query the Knowledge Base

```bash
curl -X POST "http://localhost:8000/query" \
  -H "Content-Type: application/json" \
  -d '{
    "question": "What are the core architectural trade-offs described in the document?",
    "top_k": 5
  }'
```

**Response (`200 OK`):**
```json
{
  "answer": "The document highlights decoupling write-heavy ingestion from read-heavy retrieval to avoid request timeouts and allow independent worker scaling.",
  "sources": [
    {
      "document_id": "doc_8f92a1b4",
      "chunk_index": 2,
      "score": 0.89
    }
  ]
}
```

---

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/ingest` | Uploads a document and publishes an indexing event (`202 Accepted`) |
| `POST` | `/query` | Retrieves relevant chunks and generates a grounded answer (`200 OK`) |
| `GET` | `/documents/{id}` | Checks ingestion and indexing status for a document |
| `GET` | `/health` | Returns health status for the API, broker, and vector store |

---

## Engineering Highlights

- **Idempotent Vector Upserts:** Each chunk ID is derived from a deterministic hash of `(document_id, chunk_index, content_hash)`, enabling safe event replays without duplicate records.
- **Metadata-Preserving Chunking:** Overlapping text splitting retains `document_id`, `page`, and `timestamp` metadata for verifiable source citations.
- **At-Least-Once Delivery & DLQ:** Workers acknowledge broker messages (`ACK`) only after vector upserts succeed, routing repeated failures to a Dead-Letter Queue.

---

## License

Distributed under the MIT License. See `LICENSE` for more information.