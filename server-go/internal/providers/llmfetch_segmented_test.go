package providers

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func withLLMPhases(t *testing.T, stall, total, requestTotal time.Duration) {
	t.Helper()
	oldStall, oldTotal, oldRequest := llmUploadStall, llmUploadTotal, llmRequestTotal
	llmUploadStall, llmUploadTotal, llmRequestTotal = stall, total, requestTotal
	t.Cleanup(func() { llmUploadStall, llmUploadTotal, llmRequestTotal = oldStall, oldTotal, oldRequest })
}

// A model provider whose TCP connection stops draining the request body:
// the upload-stall timer must abort within its window (T-558), not wait for
// the 5-minute header timeout.
func TestLLMFetchUploadStallAborts(t *testing.T) {
	withLLMPhases(t, 150*time.Millisecond, 5*time.Second, 20*time.Second)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetReadBuffer(4096)
			}
			// Accept and never read: the kernel send buffer fills and the
			// writer blocks.
			go func(c net.Conn) { time.Sleep(20 * time.Second); c.Close() }(c)
		}
	}()
	body := bytes.Repeat([]byte("a"), 4<<20)
	req, _ := http.NewRequest(http.MethodPost, "http://"+ln.Addr().String()+"/v1/chat/completions", bytes.NewReader(body))
	f := LLMFetch(LLMFetchOptions{DB: llmDB(t, `{"llmTimeout":10000}`)})
	start := time.Now()
	_, err = f(req)
	if err == nil {
		t.Fatal("want an upload error, got nil")
	}
	if !strings.Contains(err.Error(), "upload stalled") {
		t.Fatalf("err = %v, want upload stalled", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("upload error took %v", d)
	}
}

// A body that trickles but cannot finish inside the upload budget.
func TestLLMFetchUploadTotalTimeout(t *testing.T) {
	withLLMPhases(t, 2*time.Second, 250*time.Millisecond, 20*time.Second)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 512)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
					time.Sleep(30 * time.Millisecond)
				}
			}(c)
		}
	}()
	body := bytes.Repeat([]byte("b"), 20<<20)
	req, _ := http.NewRequest(http.MethodPost, "http://"+ln.Addr().String()+"/v1/chat/completions", bytes.NewReader(body))
	f := LLMFetch(LLMFetchOptions{DB: llmDB(t, `{"llmTimeout":10000}`)})
	_, err = f(req)
	if err == nil || !strings.Contains(err.Error(), "upload timed out") {
		t.Fatalf("err = %v, want upload timed out", err)
	}
}

// The hard request-body cap fails before anything is sent.
func TestLLMFetchRequestTooLarge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	body := bytes.Repeat([]byte("c"), maxLLMRequestBodyBytes+1)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", bytes.NewReader(body))
	f := LLMFetch(LLMFetchOptions{DB: llmDB(t, `{"llmTimeout":10000}`)})
	_, err := f(req)
	if err == nil || !strings.Contains(err.Error(), "Request too large") {
		t.Fatalf("err = %v, want Request too large", err)
	}
}

// The total-request cap fires while a response body is still streaming.
func TestLLMFetchTotalRequestTimeout(t *testing.T) {
	withLLMPhases(t, 20*time.Second, 120*time.Second, 250*time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader("{}"))
	f := LLMFetch(LLMFetchOptions{DB: llmDB(t, `{"llmTimeout":10000}`)})
	resp, err := f(req)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err == nil || !strings.Contains(err.Error(), "total limit") {
		t.Fatalf("err = %v, want total limit", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("total timeout took %v", d)
	}
}

// Canceling the request (the turn's stop / watchdog) must close the
// upstream connection — the provider's handler sees its context end.
func TestLLMFetchCallerCancelClosesUpstream(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	f := LLMFetch(LLMFetchOptions{DB: llmDB(t, `{"llmTimeout":60000}`)})
	errCh := make(chan error, 1)
	go func() {
		_, err := f(req)
		errCh <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream request never started")
	}
	cancel()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("want an error after cancel")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fetch did not return after cancel")
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream connection was not closed by cancel")
	}
}

func TestEffectiveLLMHeaderTimeout(t *testing.T) {
	if ms, _ := effectiveLLMHeaderTimeout(0, false); ms != llmHeaderDefaultMs {
		t.Fatalf("0 remote = %v, want %v", ms, llmHeaderDefaultMs)
	}
	if ms, _ := effectiveLLMHeaderTimeout(0, true); ms != llmLocalHeaderMaxMs {
		t.Fatalf("0 local = %v, want %v", ms, llmLocalHeaderMaxMs)
	}
	if ms, _ := effectiveLLMHeaderTimeout(10_000, false); ms != 10_000 {
		t.Fatalf("explicit = %v", ms)
	}
	if ms, _ := effectiveLLMHeaderTimeout(300_000, true); ms != llmLocalHeaderMaxMs {
		t.Fatalf("default local = %v, want %v", ms, llmLocalHeaderMaxMs)
	}
	if ms, _ := effectiveLLMHeaderTimeout(3_600_000, false); ms != llmHeaderMaxMs {
		t.Fatalf("huge remote = %v, want %v", ms, llmHeaderMaxMs)
	}
	if ms, _ := effectiveLLMHeaderTimeout(3_600_000, true); ms != llmLocalHeaderMaxMs {
		t.Fatalf("huge local = %v, want %v", ms, llmLocalHeaderMaxMs)
	}
}
