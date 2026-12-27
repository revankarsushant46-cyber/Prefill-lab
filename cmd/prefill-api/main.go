// Command prefill-api hosts the local authenticated replay API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"prefill-lab/internal/replayapi"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv("PREFILL_LAB_API_TOKEN"), os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "prefill-api:", err)
		os.Exit(1)
	}
}

func loopbackAddress(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	ip := net.ParseIP(host)
	if err != nil || ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address must be a numeric loopback IP and port (127.0.0.1 or ::1)")
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 0 || number > 65535 {
		return fmt.Errorf("listen port must be between 0 and 65535")
	}
	return nil
}

func run(ctx context.Context, args []string, token string, stderr io.Writer) error {
	flags := flag.NewFlagSet("prefill-api", flag.ContinueOnError)
	flags.SetOutput(stderr)
	addr := flags.String("listen", "127.0.0.1:8080", "numeric loopback listen IP and port")
	concurrent := flags.Int("concurrent", 2, "maximum concurrent replays (1–4)")
	deadline := flags.Duration("deadline", 15*time.Second, "per-replay deadline (up to 30s)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	if err := loopbackAddress(*addr); err != nil {
		return err
	}
	handler, err := replayapi.New(token, *concurrent, *deadline)
	if err != nil {
		return fmt.Errorf("set PREFILL_LAB_API_TOKEN and valid limits: %w", err)
	}
	l, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	defer l.Close()
	fmt.Fprintf(stderr, "Prefill Lab local replay API listening on http://%s\n", l.Addr())
	return serve(ctx, l, handler)
}

func serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	server := &http.Server{
		Handler: handler,
		ReadHeaderTimeout: 5*time.Second,
		ReadTimeout: 10*time.Second,
		WriteTimeout: 45*time.Second,
		IdleTimeout: 30*time.Second,
		MaxHeaderBytes: 16*1024,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	// Cancellation reaches in-flight requests through BaseContext. Finish
	// gracefully with a bounded wait; force-close remaining connections.
	shutdown := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			deadline, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := server.Shutdown(deadline)
			if err != nil {
				_ = server.Close()
			}
			shutdown <- err
		case <-done:
			shutdown <- nil
		}
	}()
	err := server.Serve(listener)
	close(done)
	shutdownErr := <-shutdown
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return shutdownErr
}
