#!/bin/bash

# Load test script for pulsestream

ENDPOINT="${1:-http://localhost:8080/events}"
RATE="${2:-100}"
DURATION="${3:-60}"

echo "Starting load test..."
echo "Endpoint: $ENDPOINT"
echo "Rate: $RATE req/s"
echo "Duration: ${DURATION}s"

# Generate test events
for i in $(seq 1 $DURATION); do
  for j in $(seq 1 $RATE); do
    curl -X POST "$ENDPOINT" \
      -H "Content-Type: application/json" \
      -d "{
        \"match_id\": \"match_$((RANDOM % 10))\",
        \"event_type\": \"test_event\",
        \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
        \"data\": {\"value\": $j}
      }" &
  done
  sleep 1
done

wait
echo "Load test completed"

