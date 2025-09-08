package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

const (
	CONNECTION_POOL_SIZE    = 20
	DEFAULT_ACQUIRE_LOCK_MS = 20
	DEFAULT_OPERATION_MS    = 200
	SERVER_PORT             = ":8090"
)

type SimulationConfig struct {
	ConnectionPool         chan struct{}
	AcquireLockTime        time.Duration
	ConnectionTimeout      time.Duration
	AddToCartOperationTime time.Duration
}

var (
	simConf SimulationConfig
	server  *http.Server
)

func addToCart(w http.ResponseWriter, req *http.Request) {
	_ = req.PathValue("orderID")

	if err := acquireLock(); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintf(w, "error on acquire lock")
		return
	}
	defer releaseLock()

	time.Sleep(simConf.AcquireLockTime)
	time.Sleep(simConf.AddToCartOperationTime)
	fmt.Fprintf(w, "operation succeeded")
}

func acquireLock() error {
	select {
	case <-simConf.ConnectionPool:
		return nil
	case <-time.After(simConf.ConnectionTimeout):
		return fmt.Errorf("connection timeout")
	}
}

func releaseLock() {
	simConf.ConnectionPool <- struct{}{}
}

func startServer(acquireLockMs, operationMs int) {
	simConf = SimulationConfig{
		ConnectionPool:         make(chan struct{}, CONNECTION_POOL_SIZE),
		AcquireLockTime:        time.Duration(acquireLockMs) * time.Millisecond,
		ConnectionTimeout:      2 * time.Second,
		AddToCartOperationTime: time.Duration(operationMs) * time.Millisecond,
	}

	for i := 0; i < CONNECTION_POOL_SIZE; i++ {
		simConf.ConnectionPool <- struct{}{}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /order/{orderID}/add-to-cart", addToCart)

	server = &http.Server{
		Addr:    SERVER_PORT,
		Handler: mux,
	}

	go func() {
		log.Printf("Starting server with lock time: %dms, operation time: %dms", acquireLockMs, operationMs)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("error starting server %v", err)
		}
	}()

	time.Sleep(100 * time.Millisecond)
}

func stopServer() {
	if server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(ctx)
		time.Sleep(50 * time.Millisecond)
	}
}

type LoadTestConfig struct {
	TotalRequests   int
	ConcurrentUsers int
	RetryAttempts   int
}

type TestResults struct {
	ServerConfigLockTime      int
	ServerConfigOpTime        int
	SuccessCount              int
	TimeoutCount              int
	ErrorCount                int
	TotalRetries              int
	AvgResponseTime           float64
	TotalDuration             time.Duration
	RequestsPerSecond         float64
	SuccessRate               float64
	RetryAmplification        float64
	ConnectionPoolUtilization float64
}

func generateOrderID() string {
	return fmt.Sprintf("order_%d_%d", time.Now().UnixNano(), rand.Int())
}

func makeRequest(orderID string) (statusCode int, responseTime time.Duration, err error) {
	client := &http.Client{Timeout: 6 * time.Second}
	start := time.Now()
	res, err := client.Post(
		fmt.Sprintf("http://localhost%s/order/%s/add-to-cart", SERVER_PORT, orderID),
		"application/json",
		nil,
	)

	if err != nil {
		return 0, time.Since(start), err
	}

	defer res.Body.Close()
	return res.StatusCode, time.Since(start), nil
}

func runLoadTest(config LoadTestConfig, lockTimeMs, opTimeMs int) TestResults {
	startServer(lockTimeMs, opTimeMs)
	defer stopServer()

	requestsPerWorker := config.TotalRequests / config.ConcurrentUsers
	results := make(chan TestResults, config.ConcurrentUsers)
	var wg sync.WaitGroup
	startTime := time.Now()

	for i := 0; i < config.ConcurrentUsers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localResults := TestResults{}
			var totalResponseTime time.Duration

			for i := 0; i < requestsPerWorker; i++ {
				orderID := generateOrderID()
				for attempt := 0; attempt <= config.RetryAttempts; attempt++ {
					status, duration, err := makeRequest(orderID)
					totalResponseTime += duration

					if err != nil {
						localResults.ErrorCount++
						break
					} else if status == 200 {
						localResults.SuccessCount++
						break
					} else if status == 503 {
						if attempt < config.RetryAttempts {
							localResults.TotalRetries++
							time.Sleep(time.Duration(attempt*100) * time.Millisecond)
						} else {
							localResults.TimeoutCount++
						}
					} else {
						localResults.ErrorCount++
						break
					}
				}
			}

			totalRequests := localResults.SuccessCount + localResults.TimeoutCount +
				localResults.ErrorCount
			if totalRequests > 0 {
				localResults.AvgResponseTime = float64(totalResponseTime) / float64(totalRequests)
			}
			results <- localResults
		}()
	}

	wg.Wait()
	close(results)

	aggregatedResults := TestResults{
		ServerConfigLockTime: lockTimeMs,
		ServerConfigOpTime:   opTimeMs,
	}
	for result := range results {
		aggregatedResults.SuccessCount += result.SuccessCount
		aggregatedResults.TimeoutCount += result.TimeoutCount
		aggregatedResults.ErrorCount += result.ErrorCount
		aggregatedResults.TotalRetries += result.TotalRetries
		aggregatedResults.AvgResponseTime += result.AvgResponseTime
	}

	totalDuration := time.Since(startTime)
	aggregatedResults.TotalDuration = totalDuration
	totalRequests := aggregatedResults.SuccessCount + aggregatedResults.TimeoutCount +
		aggregatedResults.ErrorCount

	if totalRequests > 0 {
		aggregatedResults.RequestsPerSecond = float64(totalRequests) / totalDuration.Seconds()
		aggregatedResults.SuccessRate = float64(aggregatedResults.SuccessCount) / float64(totalRequests) * 100
		aggregatedResults.RetryAmplification = float64(aggregatedResults.TotalRetries) / float64(config.TotalRequests)
		aggregatedResults.ConnectionPoolUtilization = float64(aggregatedResults.SuccessCount) /
			(float64(CONNECTION_POOL_SIZE) * totalDuration.Seconds()) * 100
	}

	return aggregatedResults
}

func main() {
	lockTimes := []int{10, 20, 50, 100}
	opTimes := []int{100, 200, 500}

	loadTestConfig := LoadTestConfig{
		TotalRequests:   2000,
		ConcurrentUsers: 200,
		RetryAttempts:   3,
	}

	file, err := os.Create("simulation_results.csv")
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	header := []string{
		"LockTimeMs", "OpTimeMs", "SuccessCount", "TimeoutCount", "ErrorCount",
		"TotalRetries", "AvgResponseTimeMs", "TotalDurationMs", "RequestsPerSecond",
		"SuccessRate", "RetryAmplification", "PoolUtilization",
	}
	writer.Write(header)

	for _, lockTime := range lockTimes {
		for _, opTime := range opTimes {
			result := runLoadTest(loadTestConfig, lockTime, opTime)

			record := []string{
				strconv.Itoa(result.ServerConfigLockTime),
				strconv.Itoa(result.ServerConfigOpTime),
				strconv.Itoa(result.SuccessCount),
				strconv.Itoa(result.TimeoutCount),
				strconv.Itoa(result.ErrorCount),
				strconv.Itoa(result.TotalRetries),
				fmt.Sprintf("%.2f", result.AvgResponseTime/float64(time.Millisecond)),
				fmt.Sprintf("%.2f", float64(result.TotalDuration.Milliseconds())),
				fmt.Sprintf("%.2f", result.RequestsPerSecond),
				fmt.Sprintf("%.2f", result.SuccessRate),
				fmt.Sprintf("%.2f", result.RetryAmplification),
				fmt.Sprintf("%.2f", result.ConnectionPoolUtilization),
			}
			writer.Write(record)
			log.Printf("Completed test: Lock=%dms, Op=%dms, Success=%d, RPS=%.2f",
				lockTime, opTime, result.SuccessCount, result.RequestsPerSecond)
		}
	}

	fmt.Println("simulation complete check file on disk")
}
