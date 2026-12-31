// Command bench-ingest sends authenticated standard HTTP batches to a test deployment.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://127.0.0.1:18082/api/v1/ingest/batch", "test endpoint")
	size := flag.Int("batch", 500, "messages per batch")
	workers := flag.Int("workers", 4, "concurrent clients")
	rate := flag.Int("rate", 5000, "target messages per second")
	duration := flag.Duration("duration", 10*time.Second, "load duration")
	alarm := flag.Int("alarm-every", 0, "insert a test alarm every N messages, 0 disables")
	flag.Parse()
	type credential struct {
		AccessKey string `json:"accessKey"`
		Secret    string `json:"secret"`
	}
	var keys []credential
	if json.Unmarshal([]byte(os.Getenv("FP_BENCH_DEVICES")), &keys) != nil || len(keys) == 0 || *size < 1 || *size > 1000 || *workers < 1 || *workers > 512 || *rate < 1 || *rate > 1000000 || *duration <= 0 {
		fmt.Fprintln(os.Stderr, "set FP_BENCH_DEVICES to a JSON array of test credentials and check flags")
		os.Exit(2)
	}
	client := http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	jobs := make(chan int)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var latency []time.Duration
	failed := 0
	for range *workers {
		wg.Go(func() {
			for i := range jobs {
				key := keys[i%len(keys)]
				now := time.Now()
				var b bytes.Buffer
				z, _ := gzip.NewWriterLevel(&b, gzip.BestSpeed)
				fmt.Fprint(z, "[")
				for j := 0; j < *size; j++ {
					if j != 0 {
						fmt.Fprint(z, ",")
					}
					k := i*(*size) + j + 1
					kind := "property"
					temp := 24
					if *alarm > 0 && k%*alarm == 0 {
						kind = "alarm"
						temp = 82
					}
					fmt.Fprintf(z, `{"kind":"%s","payload":{"id":"bench-%d-%d","timestamp":%d,"data":{"temperature":%d,"test":true}}}`, kind, start.UnixNano(), k, now.UnixMilli(), temp)
				}
				fmt.Fprint(z, "]")
				z.Close()
				req, err := http.NewRequest(http.MethodPost, *url, &b)
				if err != nil {
					panic(err)
				}
				req.Header.Set("Content-Encoding", "gzip")
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Device-Key", key.AccessKey)
				req.Header.Set("X-Device-Secret", key.Secret)
				resp, err := client.Do(req)
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				mu.Lock()
				if err != nil || resp.StatusCode != 202 {
					failed++
				} else {
					latency = append(latency, time.Since(now))
				}
				mu.Unlock()
			}
		})
	}
	tick := time.NewTicker(time.Second * time.Duration(*size) / time.Duration(*rate))
	defer tick.Stop()
loop:
	for i := 0; ; i++ {
		select {
		case <-ctx.Done():
			break loop
		case <-tick.C:
		}
		select {
		case jobs <- i:
		case <-ctx.Done():
			break loop
		}
	}
	close(jobs)
	wg.Wait()
	slices.Sort(latency)
	accepted := len(latency) * (*size)
	fmt.Printf("accepted=%d failed_batches=%d accepted_per_sec=%.1f", accepted, failed, float64(accepted)/time.Since(start).Seconds())
	if len(latency) > 0 {
		fmt.Printf(" batch_ack_p99=%s", latency[(len(latency)*99-1)/100])
	}
	fmt.Println()
	if failed > 0 || accepted == 0 {
		os.Exit(1)
	}
}
