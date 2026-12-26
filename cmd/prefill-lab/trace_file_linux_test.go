//go:build linux

package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Exercise the real CLI runner in a child test process, so a regression
// opening a pipe without a writer cannot hang the CI job indefinitely.
func TestTraceRejectsNamedPipe(t *testing.T) {
	const envKey = "PREFILL_LAB_TEST_FIFO_PATH"
	if path := os.Getenv(envKey); path != "" {
		for _, sweep := range []bool{false, true} {
			var stdout, stderr bytes.Buffer
			args := []string{"-trace", path, "-format", "json", "-policies", "round-robin"}
			if sweep {
				args = append(args, "-sweep-batches", "1,2")
			}
			err := run(context.Background(), args, &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "trace must be a regular file") || stdout.Len() != 0 {
				t.Fatalf("sweep=%t: expected regular-file rejection, got %v; report=%s", sweep, err, stdout.String())
			}
		}
		return
	}
	path := filepath.Join(t.TempDir(), "trace.fifo")
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	symlink := path + ".jsonl"
	if err := os.Symlink(path, symlink); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{path, symlink} {
		t.Run(filepath.Base(input), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, executable, "-test.run=^TestTraceRejectsNamedPipe$")
			cmd.Env = append(os.Environ(), envKey+"="+input)
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("CLI did not reject the named pipe promptly: %v; context=%v; %s", err, ctx.Err(), output)
			}
		})
	}
}
