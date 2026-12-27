package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"prefill-lab/internal/replayapi"
)

func TestLoopbackOnly(t *testing.T) {
	for _, a := range []string{"0.0.0.0:8080", "[::]:8080", ":8080", "localhost:8080", "127.0.0.1:bad", "127.0.0.1:65536"} {
		if err := run(context.Background(), []string{"-listen", a}, "test-only-nonsecret-api-token-000001", io.Discard); err == nil {
			t.Fatalf("accepted invalid listen address %q", a)
		}
	}
	for _, a := range []string{"127.0.0.1:8080", "[::1]:0"} {
		if err := loopbackAddress(a); err != nil {
			t.Fatalf("rejected loopback %q: %v", a, err)
		}
	}
	if err := run(context.Background(), []string{"-listen", "127.0.0.1:0"}, "", io.Discard); err == nil {
		t.Fatal("accepted empty token")
	}
}

func TestRealHTTPListenerAndShutdown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	const token = "test-only-nonsecret-api-token-000001"
	h, err := replayapi.New(token, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, listener, h) }()
	client := &http.Client{Timeout: 5*time.Second, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	url := "http://" + listener.Addr().String()
	resp, err := client.Get(url+"/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatal("health returned", resp.StatusCode)
	}
	payload := `{"trace":[{"arrival_us":0,"tenant":"demo","prompt_tokens":4,"output_tokens":1}],"policies":["balanced"]}`
	req, err := http.NewRequest(http.MethodPost, url+"/v1/replay", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(b), "virtual_clock_simulation") {
		t.Fatalf("HTTP replay failed: %d %s %v", resp.StatusCode, b, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(6*time.Second):
		t.Fatal("server did not shut down")
	}
}
