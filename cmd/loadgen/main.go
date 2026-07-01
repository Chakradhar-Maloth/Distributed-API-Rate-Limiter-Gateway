package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	target := flag.String("url", "http://localhost:8080/v1/orders", "URL to load test")
	tenant := flag.String("tenant", "pro", "tenant id header")
	rps := flag.Int("rps", 1000, "target requests per second")
	duration := flag.Duration("duration", 20*time.Second, "test duration")
	concurrency := flag.Int("concurrency", 256, "worker count")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        4096,
			MaxIdleConnsPerHost: 4096,
			IdleConnTimeout:     90 * time.Second,
		},
		Timeout: 3 * time.Second,
	}

	jobs := make(chan struct{}, *concurrency*2)
	var sent atomic.Uint64
	var ok atomic.Uint64
	var limited atomic.Uint64
	var failed atomic.Uint64
	latencies := make([]time.Duration, 0, *rps*int(duration.Seconds()))
	var latMu sync.Mutex

	var workers sync.WaitGroup
	for i := 0; i < *concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range jobs {
				start := time.Now()
				req, err := http.NewRequest(http.MethodGet, *target, nil)
				if err != nil {
					failed.Add(1)
					continue
				}
				req.Header.Set("X-Tenant-ID", *tenant)
				resp, err := client.Do(req)
				elapsed := time.Since(start)
				if err != nil {
					failed.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				switch {
				case resp.StatusCode == http.StatusTooManyRequests:
					limited.Add(1)
				case resp.StatusCode >= 200 && resp.StatusCode < 300:
					ok.Add(1)
				default:
					failed.Add(1)
				}
				latMu.Lock()
				latencies = append(latencies, elapsed)
				latMu.Unlock()
			}
		}()
	}

	interval := time.Second / time.Duration(*rps)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			select {
			case jobs <- struct{}{}:
				sent.Add(1)
			default:
				failed.Add(1)
			}
		}
	}
	close(jobs)
	workers.Wait()

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	fmt.Printf("sent=%d ok=%d limited=%d failed=%d\n", sent.Load(), ok.Load(), limited.Load(), failed.Load())
	if len(latencies) > 0 {
		fmt.Printf("p50=%s p95=%s p99=%s max=%s\n",
			percentile(latencies, 0.50),
			percentile(latencies, 0.95),
			percentile(latencies, 0.99),
			latencies[len(latencies)-1],
		)
	}
}

func percentile(values []time.Duration, q float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	index := int(float64(len(values)-1) * q)
	return values[index]
}
