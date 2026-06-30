package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

func main() {
	host := env("LOAD_HOST", "192.168.49.2")
	port := envInt("LOAD_PORT", 30900)
	totalQps := envInt("LOAD_QPS", 50000)
	connections := max(1, envInt("LOAD_CONNECTIONS", 20))
	payloadBytes := max(1, envInt("LOAD_PAYLOAD_BYTES", 64))
	connectTimeoutMs := max(200, envInt("LOAD_CONNECT_TIMEOUT_MS", 3000))

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	var sentTotal, errorTotal atomic.Int64
	runID := fmt.Sprintf("raw-load-%d", time.Now().UnixMilli())

	fmt.Println("启动 RAW 压测客户端")
	fmt.Printf("目标: %s:%d\n", host, port)
	fmt.Printf("总 QPS: %d, 连接数: %d, payload bytes: %d\n", totalQps, connections, payloadBytes)
	fmt.Printf("批次ID: %s\n", runID)
	fmt.Println("按 Ctrl+C 手动停止。")
	fmt.Println()

	baseQps := totalQps / connections
	remainder := totalQps % connections

	for i := 0; i < connections; i++ {
		workerQps := baseQps
		if i < remainder {
			workerQps++
		}
		go runWorker(ctx, host, port, workerQps, payloadBytes, connectTimeoutMs, runID, i, &sentTotal, &errorTotal)
	}

	// report every second
	reportCtx, reportCancel := context.WithCancel(context.Background())
	defer reportCancel()
	go reporter(reportCtx, &sentTotal, &errorTotal)

	<-ctx.Done()
	reportCancel()
	fmt.Println("\n停止发送，正在退出...")
	fmt.Printf("发送总数: %d, 错误总数: %d\n", sentTotal.Load(), errorTotal.Load())
}

func runWorker(ctx context.Context, host string, port int, qps, payloadBytes, connectTimeoutMs int, runID string, workerID int, sentTotal, errorTotal *atomic.Int64) {
	if qps <= 0 {
		return
	}
	interval := time.Duration(1_000_000_000/qps) * time.Nanosecond
	addr := fmt.Sprintf("%s:%d", host, port)

	var conn net.Conn
	var writer *bufio.Writer
	var seq int64
	timeout := time.Duration(connectTimeoutMs) * time.Millisecond

	for ctx.Err() == nil {
		started := time.Now()

		if conn == nil {
			dialer := net.Dialer{Timeout: timeout}
			var err error
			conn, err = dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				errorTotal.Add(1)
				time.Sleep(time.Second)
				continue
			}
			if tcpConn, ok := conn.(*net.TCPConn); ok {
				tcpConn.SetNoDelay(true)
				tcpConn.SetLinger(0)
			}
			writer = bufio.NewWriterSize(conn, 256*1024)
		}

		msg := buildMessage(runID, workerID, seq, payloadBytes)
		seq++

		_, err := writer.WriteString(msg)
		if err == nil {
			err = writer.Flush()
		}
		if err != nil {
			errorTotal.Add(1)
			conn.Close()
			conn = nil
			writer = nil
		} else {
			sentTotal.Add(1)
		}

		elapsed := time.Since(started)
		if elapsed < interval {
			time.Sleep(interval - elapsed)
		}
	}

	if conn != nil {
		conn.Close()
	}
}

func buildMessage(runID string, workerID int, seq int64, payloadBytes int) string {
	prefix := fmt.Sprintf("%s-w%d-%d-", runID, workerID, seq)
	fillerLen := max(0, payloadBytes-len(prefix)-1)

	var sb strings.Builder
	sb.Grow(len(prefix) + fillerLen + 1)
	sb.WriteString(prefix)
	for i := 0; i < fillerLen; i++ {
		sb.WriteByte(byte('a' + (i % 26)))
	}
	sb.WriteByte('\n')
	return sb.String()
}

func reporter(ctx context.Context, sentTotal, errorTotal *atomic.Int64) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var lastSent, lastErrors int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		nowSent := sentTotal.Load()
		nowErrors := errorTotal.Load()
		deltaSent := nowSent - lastSent
		deltaErrors := nowErrors - lastErrors
		lastSent = nowSent
		lastErrors = nowErrors
		fmt.Printf("当前发送QPS=%d, 当前错误QPS=%d, 累计发送=%d\n", deltaSent, deltaErrors, nowSent)
	}
}

func env(name, defaultValue string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return defaultValue
}

func envInt(name string, defaultValue int) int {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return defaultValue
}
