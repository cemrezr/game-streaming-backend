package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type RawEvent struct {
	MatchID     string         `json:"match_id"`
	TimestampMs int64          `json:"timestamp"`
	Payload     map[string]any `json:"payload"`
}

var (
	url        = flag.String("url", "http://localhost:8080/ingest", "Ingest endpoint URL")
	concurrent = flag.Int("c", 10, "Number of concurrent workers")
	duration   = flag.Duration("d", 30*time.Second, "Test duration")
	batchSize  = flag.Int("b", 100, "Events per batch")
	useGZIP    = flag.Bool("gzip", true, "Use GZIP compression")
	verbose    = flag.Bool("v", false, "Verbose output")
)

func main() {
	flag.Parse()

	fmt.Printf("Load Test Configuration:\n")
	fmt.Printf("  URL: %s\n", *url)
	fmt.Printf("  Concurrent workers: %d\n", *concurrent)
	fmt.Printf("  Duration: %v\n", *duration)
	fmt.Printf("  Batch size: %d events\n", *batchSize)
	fmt.Printf("  GZIP: %v\n", *useGZIP)
	fmt.Printf("\nStarting load test...\n\n")

	var (
		totalRequests int64
		totalEvents   int64
		totalErrors   int64
		totalLatency  int64 // microseconds
	)

	// Latency samples for percentile calculation
	var (
		latencyMu      sync.Mutex
		latencySamples []float64 // milliseconds
	)

	start := time.Now()
	var wg sync.WaitGroup

	// Start workers
	for i := 0; i < *concurrent; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			client := &http.Client{
				Timeout: 10 * time.Second,
			}

			for time.Since(start) < *duration {
				reqStart := time.Now()

				// Generate events
				events := generateEvents(*batchSize, workerID, time.Now().UnixMilli())
				body := createBody(events, *useGZIP)

				req, err := http.NewRequest("POST", *url, body)
				if err != nil {
					atomic.AddInt64(&totalErrors, 1)
					continue
				}

				req.Header.Set("Content-Type", "application/json")
				if *useGZIP {
					req.Header.Set("Content-Encoding", "gzip")
				}

				resp, err := client.Do(req)
				latency := time.Since(reqStart).Microseconds()

				if err != nil {
					atomic.AddInt64(&totalErrors, 1)
					if *verbose {
						fmt.Printf("Error: %v\n", err)
					}
					continue
				}

				resp.Body.Close()

				if resp.StatusCode == http.StatusAccepted {
					atomic.AddInt64(&totalRequests, 1)
					atomic.AddInt64(&totalEvents, int64(*batchSize))
					atomic.AddInt64(&totalLatency, latency)

					// Store latency sample for percentile calculation
					latencyMs := float64(latency) / 1000.0
					latencyMu.Lock()
					latencySamples = append(latencySamples, latencyMs)
					latencyMu.Unlock()
				} else {
					atomic.AddInt64(&totalErrors, 1)
					if *verbose {
						fmt.Printf("Status: %d\n", resp.StatusCode)
					}
				}

				// Small delay to avoid overwhelming the server
				time.Sleep(10 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Calculate statistics
	requests := atomic.LoadInt64(&totalRequests)
	events := atomic.LoadInt64(&totalEvents)
	errors := atomic.LoadInt64(&totalErrors)
	avgLatency := float64(atomic.LoadInt64(&totalLatency)) / float64(requests) / 1000.0 // ms
	rps := float64(requests) / elapsed.Seconds()
	eps := float64(events) / elapsed.Seconds()

	// Calculate percentiles
	latencyMu.Lock()
	sort.Float64s(latencySamples)
	var p50, p95, p99, minLatency, maxLatency float64
	if len(latencySamples) > 0 {
		minLatency = latencySamples[0]
		maxLatency = latencySamples[len(latencySamples)-1]
		p50 = latencySamples[len(latencySamples)*50/100]
		if len(latencySamples) >= 20 {
			p95 = latencySamples[len(latencySamples)*95/100]
			p99 = latencySamples[len(latencySamples)*99/100]
		} else {
			p95 = maxLatency
			p99 = maxLatency
		}
	}
	latencyMu.Unlock()

	// Print results
	separator := strings.Repeat("=", 60)
	fmt.Printf("\n%s\n", separator)
	fmt.Printf("Load Test Results\n")
	fmt.Printf("%s\n", separator)
	fmt.Printf("Duration:        %v\n", elapsed.Round(time.Second))
	fmt.Printf("Total Requests:  %d\n", requests)
	fmt.Printf("Total Events:    %d\n", events)
	fmt.Printf("Errors:          %d (%.2f%%)\n", errors, float64(errors)/float64(requests+errors)*100)
	fmt.Printf("\n")
	fmt.Printf("Throughput:\n")
	fmt.Printf("  Requests/sec:  %.2f\n", rps)
	fmt.Printf("  Events/sec:    %.2f\n", eps)
	fmt.Printf("\n")
	fmt.Printf("Latency:\n")
	if len(latencySamples) > 0 {
		fmt.Printf("  Min:           %.2f ms\n", minLatency)
		fmt.Printf("  Avg:           %.2f ms\n", avgLatency)
		fmt.Printf("  P50:           %.2f ms\n", p50)
		fmt.Printf("  P95:           %.2f ms\n", p95)
		fmt.Printf("  P99:           %.2f ms\n", p99)
		fmt.Printf("  Max:           %.2f ms\n", maxLatency)
	} else {
		fmt.Printf("  No successful requests to calculate latency\n")
	}
	fmt.Printf("%s\n", separator)
}

func generateEvents(count int, workerID int, baseTime int64) []RawEvent {
	events := make([]RawEvent, count)
	for i := 0; i < count; i++ {
		events[i] = RawEvent{
			MatchID:     fmt.Sprintf("match-%d", (workerID*count+i)%100), // 100 different matches
			TimestampMs: baseTime + int64(i*10),
			Payload: map[string]any{
				"worker": workerID,
				"seq":    i,
				"type":   "test_event",
				"data":   fmt.Sprintf("event-%d-%d", workerID, i),
			},
		}
	}
	return events
}

func createBody(events []RawEvent, useGZIP bool) io.Reader {
	var buf bytes.Buffer

	if useGZIP {
		gz := gzip.NewWriter(&buf)
		if err := json.NewEncoder(gz).Encode(events); err != nil {
			panic(err)
		}
		gz.Close()
	} else {
		if err := json.NewEncoder(&buf).Encode(events); err != nil {
			panic(err)
		}
	}

	return &buf
}
