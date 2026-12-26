// Package workload prepares immutable request traces for the simulator.
package workload

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"strings"

	"prefill-lab/internal/sim"
)

type prefixEdge struct{ parent, block uint64 }

type compiler struct {
	roots map[string]uint64
	edges map[prefixEdge]uint64
	next  uint64
}

func newCompiler() compiler {
	return compiler{roots: make(map[string]uint64), edges: make(map[prefixEdge]uint64)}
}

func (c *compiler) compile(tenant string, blocks []uint64) []uint64 {
	if len(blocks) == 0 {
		return nil
	}
	parent := c.roots[tenant]
	if parent == 0 {
		c.next++
		parent = c.next
		c.roots[tenant] = parent
	}
	ids := make([]uint64, len(blocks))
	for i, block := range blocks {
		key := prefixEdge{parent, block}
		id := c.edges[key]
		if id == 0 {
			c.next++
			id = c.next
			c.edges[key] = id
		}
		ids[i], parent = id, id
	}
	return ids
}

type traceRow struct {
	Arrival *int64
	Tenant  string
	Blocks  traceBlocks
	Prompt  int
	Output  int
}

type traceBlocks []uint64

func (b *traceBlocks) UnmarshalJSON(data []byte) error {
	// encoding/json silently decodes null array elements into zero-valued
	// uint64s. Zero is a valid prefix ID, so that would fabricate cache hits.
	if bytes.Contains(data, []byte("null")) {
		return fmt.Errorf("prefix_blocks must contain integer IDs, not null")
	}
	var ids []uint64
	if err := json.Unmarshal(data, &ids); err != nil {
		return err
	}
	*b = ids
	return nil
}

// Decode the documented field names exactly once rather than allowing
// encoding/json's case-insensitive matching and last-write-wins duplicate keys.
func decodeTraceRow(data []byte) (traceRow, error) {
	var row traceRow
	dec := json.NewDecoder(bytes.NewReader(data))
	start, err := dec.Token()
	if err != nil || start != json.Delim('{') {
		return row, fmt.Errorf("expected one JSON object")
	}
	seen := make(map[string]bool, 5)
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return row, err
		}
		key, ok := token.(string)
		if !ok {
			return row, fmt.Errorf("expected a field name")
		}
		if seen[key] {
			return row, fmt.Errorf("duplicate trace field %q", key)
		}
		seen[key] = true
		var target any
		switch key {
		case "arrival_us":
			target = &row.Arrival
		case "tenant":
			target = &row.Tenant
		case "prefix_blocks":
			target = &row.Blocks
		case "prompt_tokens":
			target = &row.Prompt
		case "output_tokens":
			target = &row.Output
		default:
			return row, fmt.Errorf("unknown trace field %q", key)
		}
		if err := dec.Decode(target); err != nil {
			return row, fmt.Errorf("%s: %w", key, err)
		}
	}
	if _, err := dec.Token(); err != nil {
		return row, err
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return row, fmt.Errorf("expected one JSON object")
	}
	return row, nil
}

// Read parses arrival-ordered JSON Lines. A prefix block only matches within
// the same tenant and when every preceding block also matches.
func Read(ctx context.Context, input io.Reader, blockTokens int) ([]sim.Request, error) {
	if blockTokens < 1 || blockTokens > 4096 {
		return nil, fmt.Errorf("block tokens must be between 1 and 4096")
	}
	var requests []sim.Request
	var previous int64
	ids := newCompiler()
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	line := 0
	for scanner.Scan() {
		line++
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data := bytes.TrimSpace(scanner.Bytes())
		if len(data) == 0 {
			continue
		}
		row, err := decodeTraceRow(data)
		if err != nil {
			return nil, fmt.Errorf("trace line %d: %w", line, err)
		}
		if row.Arrival == nil || *row.Arrival < previous || *row.Arrival > sim.MaxArrivalUS {
			return nil, fmt.Errorf("trace line %d: arrival_us must be nonnegative and nondecreasing", line)
		}
		if strings.TrimSpace(row.Tenant) == "" {
			return nil, fmt.Errorf("trace line %d: tenant must be a nonempty identifier", line)
		}
		if row.Prompt < 1 || row.Prompt > sim.MaxPromptTokens || row.Output < 1 ||
			row.Output > sim.MaxOutputTokens || len(row.Blocks) > row.Prompt/blockTokens {
			return nil, fmt.Errorf("trace line %d: invalid prompt_tokens, output_tokens, or prefix_blocks", line)
		}
		requests = append(requests, sim.Request{
			At: *row.Arrival, Blocks: ids.compile(row.Tenant, row.Blocks), Prompt: row.Prompt, Output: row.Output,
		})
		previous = *row.Arrival
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read trace near line %d: %w", line+1, err)
	}
	if len(requests) == 0 {
		return nil, fmt.Errorf("trace contains no requests")
	}
	return requests, nil
}

type Synthetic struct {
	Requests int     `json:"requests"`
	Rate     float64 `json:"requests_per_second"`
	Profile  string  `json:"profile"`
	Seed     int64   `json:"seed"`
}

func Generate(ctx context.Context, options Synthetic, blockTokens int) ([]sim.Request, error) {
	if options.Requests < 1 || options.Requests > 5_000_000 {
		return nil, fmt.Errorf("requests must be between 1 and 5000000")
	}
	if math.IsNaN(options.Rate) || options.Rate < 0.1 || options.Rate > 1_000_000 {
		return nil, fmt.Errorf("rate must be between 0.1 and 1000000")
	}
	if options.Profile != "steady" && options.Profile != "burst" {
		return nil, fmt.Errorf("profile must be steady or burst")
	}
	if blockTokens < 1 || blockTokens > 4096 {
		return nil, fmt.Errorf("block tokens must be between 1 and 4096")
	}
	rng := rand.New(rand.NewSource(options.Seed))
	const families, commonBlocks, burstPeriod = 256, 24, 2048
	zipf := rand.NewZipf(rng, 1.35, 2, families-1)
	prefixes := make([][]uint64, families)
	ids := newCompiler()
	for family := range prefixes {
		blocks := make([]uint64, 48+rng.Intn(113))
		for i := range blocks {
			blocks[i] = uint64(i + 1)
			if i >= commonBlocks {
				blocks[i] += uint64(family+1) * 1000
			}
		}
		prefixes[family] = ids.compile(fmt.Sprintf("tenant-%d", family%8), blocks)
	}
	requests := make([]sim.Request, options.Requests)
	var clock float64
	for i := range requests {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		rate := options.Rate
		family := int(zipf.Uint64())
		if options.Profile == "burst" {
			if i%burstPeriod < burstPeriod/4 {
				rate *= 4
				if rng.Float64() < 0.75 {
					family = (i / burstPeriod) % 32
				}
			} else {
				rate *= 0.8
			}
		}
		if i != 0 {
			clock += rng.ExpFloat64() * 1_000_000 / rate
		}
		blocks := prefixes[family]
		output := 16 + rng.Intn(64)
		if rng.Intn(10) == 0 {
			output += 80
		}
		requests[i] = sim.Request{
			At: int64(clock), Blocks: blocks, Prompt: len(blocks)*blockTokens + 128 + rng.Intn(576), Output: output,
		}
	}
	return requests, nil
}
