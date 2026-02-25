# nlp-pdf-extractor-cursor
An automated extraction pipeline for data points from PDF using NLP using Cursor using Codex 5.3 High

# dev time 
11m 47s

## Components 

End-to-end MVP for automated PDF data point extraction with:

1. **Svelte UI** (`/frontend`) for upload + review
2. **Go gRPC service** (`/grpc-service`) for document intake + status API
3. **Kafka** for asynchronous messaging
4. **Go Sarama consumer** (`/consumer`) for event-driven extraction orchestration
5. **Python NLP service** (`/nlp-service`) for PDF text extraction + heuristic field parsing

## Architecture

1. User uploads a PDF and requested data points from the **Svelte UI**.
2. The **Go gRPC service** persists the PDF and emits `document.uploaded` to Kafka.
3. The **Go consumer** reads `document.uploaded`, calls the **Python NLP service**, then emits `extraction.completed`.
4. The **Go gRPC service** consumes `extraction.completed` and updates in-memory status/results.
5. UI polls the HTTP gateway for extraction status and rendered key/value outputs.

## Repository layout

```text
.
├── consumer/             # Go Sarama worker (Kafka consumer + producer)
├── frontend/             # Svelte + Vite frontend
├── grpc-service/         # Go gRPC service + HTTP gateway
├── nlp-service/          # Python FastAPI NLP extraction service
├── docker-compose.yml    # Full-stack orchestration with Kafka
└── Makefile              # Convenience commands
```

## Run the MVP (recommended)

Prerequisites:
- Docker + Docker Compose

Start all services:

```bash
docker compose up --build
```

Then open:
- Frontend UI: `http://localhost:5173`
- HTTP gateway: `http://localhost:8080`
- gRPC endpoint: `localhost:50051`

Stop everything:

```bash
docker compose down --volumes
```

## Service contracts

### gRPC API

Proto file: `grpc-service/proto/extractor/v1/extraction.proto`

Methods:
- `SubmitDocument(SubmitDocumentRequest) returns (SubmitDocumentResponse)`
- `GetDocumentResult(GetDocumentResultRequest) returns (GetDocumentResultResponse)`

### HTTP gateway (for frontend)

- `POST /api/documents`
  - multipart form:
    - `file`: uploaded PDF
    - `data_points`: JSON array or comma-separated list
- `GET /api/documents/{document_id}`
  - returns status + extracted data payload

### Kafka topics

- `documents.uploaded`
  - emitted by gRPC service on upload
- `extraction.completed`
  - emitted by consumer after NLP processing

## Local component development

### gRPC service

```bash
cd grpc-service
go run ./cmd/server
```

### Consumer

```bash
cd consumer
go run ./cmd/consumer
```

### NLP service

```bash
cd nlp-service
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app:app --reload --host 0.0.0.0 --port 8000
```

### Frontend

```bash
cd frontend
npm install
npm run dev
```

## Notes and MVP limitations

- Results are stored in-memory in `grpc-service` (not yet persisted in a database).
- NLP extraction is heuristic pattern matching over extracted PDF text.
- Kafka topic creation is automatic in the Compose Kafka config.
- The HTTP gateway is included for UI compatibility; the gRPC API is available in parallel.
