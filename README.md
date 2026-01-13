# PulseStream

A high-performance, real-time event ingestion and streaming pipeline designed for multiplayer game backends.

## Architecture

```
HTTP /ingest → Pipeline Dispatcher → Match Workers → Storage + PubSub Hub → gRPC Streams
```

**Flow:** HTTP ingestion → per-match workers (ordered processing) → storage persistence → pub/sub fan-out → gRPC streaming

## Quick Start

### Prerequisites

- Docker & Docker Compose
- Go 1.23+ (optional, for local development)

### Docker Compose (Recommended)

```bash
cd pulsestream/deployments
docker-compose up --build
```

Services:
- PulseStream: HTTP :8080, gRPC :50051, Metrics :9090
- Prometheus UI: http://localhost:9091

### Local Build

```bash
cd pulsestream
go mod tidy
go build -o pulsestream ./cmd/pulsestream
HTTP_PORT=8080 GRPC_PORT=50051 ./pulsestream
```

### Test Ingestion

```bash
# macOS/Linux compatible timestamp generation
TIMESTAMP=$(python3 -c "import time; print(int(time.time() * 1000))")
curl -X POST http://localhost:8080/ingest \
  -H "Content-Type: application/json" \
  -d "[{\"match_id\": \"test-match-1\", \"timestamp\": $TIMESTAMP, \"payload\": {\"test\": \"data\"}}]"
```

Expected: `202 Accepted`

**Note:** On macOS, `date +%s%3N` doesn't work. Use Python (or Node.js: `node -e "console.log(Date.now())"`) instead.

## Testing

### Unit Tests

```bash
# Run all tests
go test ./...

# With race detector
go test -race ./...

# Test coverage
go test -cover ./...
```

### Integration Tests

```bash
go test -tags=integration ./...
```

### Load Testing

**Build load test tool:**
```bash
go build -o scripts/loadtest ./scripts/loadtest.go
```

**Run load test:**
```bash
# Default: 10 concurrent workers, 30s duration, 100 events/batch
./scripts/loadtest

# Custom configuration
./scripts/loadtest -c 20 -d 60s -b 200
```

**Options:** `-url` (endpoint URL), `-c` (concurrent workers, default: 10), `-d` (duration, default: 30s), `-b` (events per batch, default: 100), `-gzip` (use compression, default: true)

## Load Test Results

Results on MacBook Pro (M1, 16GB RAM) after performance optimizations:

### Short Duration Tests (30-60s)

| Scenario | RPS | Events/sec | Avg Latency | Error Rate |
|---------|-----|-----------|-------------|------------|
| 10 concurrent, 100 events/batch | 754 | 75,434 | 2.81 ms | 0.00% |
| 15 concurrent, 100 events/batch | 835 | 83,535 | 6.94 ms | 0.73% |

**Performance:** ~75K events/sec with < 3ms latency under normal load. Error rate < 1% under normal load.

### Soak Test (10 minutes)

**Configuration:** 20 concurrent workers, 100 events/batch, GZIP enabled

| Metric | Value |
|--------|-------|
| **Duration** | 10 minutes |
| **Total Events** | 33.8M |
| **Throughput** | 56,379 events/sec |
| **Error Rate** | 1.25% |
| **Avg Latency** | 21.76 ms |

**Results:** System remains stable under sustained load. Error rate stays low (< 2%), demonstrating robust back-pressure handling and graceful degradation.

**Latency Analysis:**
- **Short tests**: Lower latency due to system not being fully loaded
- **Soak test**: Higher latency expected due to sustained load and queue depth
- **Error rate**: Low (< 2%) indicates system handles back-pressure gracefully

## API

### HTTP Ingestion

**Endpoint:** `POST /ingest`

**Headers:**
- `Content-Type: application/json`
- `Content-Encoding: gzip` (optional)

**Request Body:**
```json
[
  {
    "match_id": "match-123",
    "timestamp": 1733004063000,
    "payload": {
      "event_type": "kill",
      "player": "player-1"
    }
  }
]
```

**Response:** `202 Accepted`

**Limits:**
- Max 1000 events per batch
- Max 1MB request size
- Events must be within 7 days (retention window)
- Timestamp cannot be > 1 minute in future (clock skew protection)

### gRPC EventStream

**Service:** `pulsestream.v1.EventStream`

**RPC:** `StreamEvents(stream ClientMessage) returns (stream ServerMessage)`

**Client Operations:**
- `Subscribe`: Subscribe to match streams
- `Unsubscribe`: Unsubscribe from matches
- `Replay`: Request historical events by timestamp range

**Example (grpcurl):**
```bash
# Connect
grpcurl -plaintext localhost:50051 pulsestream.v1.EventStream/StreamEvents

# Subscribe
{"subscribe": {"match_ids": ["match-123"]}}

# Replay
{"replay": {"match_id": "match-123", "from_timestamp_ms": 0}}
```

## Metrics

Prometheus metrics exposed at `http://localhost:9090/metrics`:

**Event Metrics:**
- `pulsestream_events_ingested_total`: Total ingested events (by match_id)
- `pulsestream_events_processed_total`: Total processed events (by match_id)
- `pulsestream_events_delivered_total`: Total delivered to subscribers (by match_id)
- `pulsestream_ingest_batch_size`: Batch size histogram

**Performance Metrics:**
- `pulsestream_pipeline_latency_seconds`: Ingest-to-delivery latency (by match_id)
- `pulsestream_http_request_duration_seconds`: HTTP request duration
- `pulsestream_http_requests_total`: HTTP requests by status code

**System Metrics:**
- `pulsestream_active_workers`: Current active match workers
- `pulsestream_active_subscribers`: Current active gRPC subscribers
- `pulsestream_dropped_subscribers_total`: Dropped slow subscribers
- `pulsestream_storage_errors_total`: Storage operation errors

**View in Prometheus:** Open http://localhost:9091 and query `sum(pulsestream_events_ingested_total)`

## Configuration

Environment variables:
- `HTTP_PORT`: HTTP server port (default: `8080`)
- `GRPC_PORT`: gRPC server port (default: `50051`)
- `JAEGER_ENDPOINT`: Jaeger collector endpoint (optional)

## Docker Commands

```bash
# Start services
cd deployments
docker-compose up

# View logs
docker-compose logs -f pulsestream

# Stop services
docker-compose down

# Rebuild after code changes
docker-compose up --build
```
