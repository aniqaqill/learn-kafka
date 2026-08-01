package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type result struct {
	Requests    int     `json:"requests"`
	Concurrency int     `json:"concurrency"`
	Succeeded   int64   `json:"succeeded"`
	Failed      int64   `json:"failed"`
	ElapsedMS   float64 `json:"elapsed_ms"`
	RequestsSec float64 `json:"requests_per_second"`
	P50MS       float64 `json:"http_p50_ms"`
	P95MS       float64 `json:"http_p95_ms"`
	P99MS       float64 `json:"http_p99_ms"`
	MaxMS       float64 `json:"http_max_ms"`
}

func main() {
	url := flag.String("url", "http://localhost:8081/v1/orders", "order API URL")
	requests := flag.Int("requests", 60, "number of orders")
	concurrency := flag.Int("concurrency", 20, "parallel requests")
	delay := flag.Int("processing-delay-ms", 40, "worker delay embedded in each order")
	failure := flag.String("failure-mode", "none", "none, transient, or permanent")
	flag.Parse()
	if *requests < 1 || *concurrency < 1 {
		fmt.Fprintln(os.Stderr, "requests and concurrency must be positive")
		os.Exit(2)
	}

	jobs := make(chan int)
	latencies := make([]time.Duration, 0, *requests)
	var latencyMu sync.Mutex
	var succeeded, failed atomic.Int64
	client := &http.Client{Timeout: 15 * time.Second}
	started := time.Now()
	var workers sync.WaitGroup
	for range *concurrency {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				payload := map[string]any{
					"customer_id": fmt.Sprintf("customer-%04d", index%100), "sku": fmt.Sprintf("SKU-%02d", index%20),
					"quantity": 1, "amount_cents": 2599, "failure_mode": *failure, "processing_delay_ms": *delay,
				}
				body, _ := json.Marshal(payload)
				requestStarted := time.Now()
				response, err := client.Post(*url, "application/json", bytes.NewReader(body))
				latency := time.Since(requestStarted)
				latencyMu.Lock()
				latencies = append(latencies, latency)
				latencyMu.Unlock()
				if err != nil {
					failed.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
				if response.StatusCode == http.StatusAccepted {
					succeeded.Add(1)
				} else {
					failed.Add(1)
				}
			}
		}()
	}
	for index := range *requests {
		jobs <- index
	}
	close(jobs)
	workers.Wait()
	elapsed := time.Since(started)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	output := result{
		Requests: *requests, Concurrency: *concurrency, Succeeded: succeeded.Load(), Failed: failed.Load(),
		ElapsedMS: ms(elapsed), RequestsSec: float64(*requests) / elapsed.Seconds(),
		P50MS: ms(percentile(latencies, 0.50)), P95MS: ms(percentile(latencies, 0.95)),
		P99MS: ms(percentile(latencies, 0.99)), MaxMS: ms(latencies[len(latencies)-1]),
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(output)
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	index := int(float64(len(sorted)-1)*p + 0.5)
	return sorted[index]
}

func ms(duration time.Duration) float64 { return float64(duration) / float64(time.Millisecond) }
