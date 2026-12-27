package workload

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"

	"prefill-lab/internal/sim"
)

const ReplayHashScope = "prefill-lab/replay-input/v1 (ordered normalized requests and block tokens)"

func NormalizeExpectedFingerprint(input string) (string, error) {
	if len(input) != sha256.Size*2 {
		return "", fmt.Errorf("expected replay SHA-256 must be a 64-character hexadecimal SHA-256")
	}
	if _, err := hex.DecodeString(input); err != nil {
		return "", fmt.Errorf("expected replay SHA-256 must be a 64-character hexadecimal SHA-256")
	}
	return strings.ToLower(input), nil
}

// Hash the ordered, normalized simulator input, not the textual source file.
// Fixed-width values and lengths distinguish requests and reusable prefixes.
func ReplayFingerprint(ctx context.Context, blocks int, requests []sim.Request) (string, error) {
	h := sha256.New()
	h.Write([]byte("prefill-lab/replay-input/v1\x00"))
	var encoded [8]byte
	write := func(n uint64) {
		binary.BigEndian.PutUint64(encoded[:], n)
		h.Write(encoded[:])
	}
	write(uint64(blocks))
	write(uint64(len(requests)))
	for i, request := range requests {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		write(uint64(request.At))
		write(uint64(request.Prompt))
		write(uint64(request.Output))
		write(uint64(len(request.Blocks)))
		for j, block := range request.Blocks {
			if j%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return "", err
				}
			}
			write(block)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), ctx.Err()
}
