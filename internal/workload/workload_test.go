package workload

import (
	"context"
	"io"
	"reflect"
	"strings"
	"testing"

	"prefill-lab/internal/sim"
)

func TestReadCompilesTenantScopedPrefixChains(t *testing.T) {
	const input = `{"arrival_us":0,"tenant":"a","prefix_blocks":[1,2],"prompt_tokens":32,"output_tokens":3}
{"arrival_us":5,"tenant":"a","prefix_blocks":[1,3],"prompt_tokens":32,"output_tokens":3}
{"arrival_us":8,"tenant":"a","prefix_blocks":[0,2],"prompt_tokens":32,"output_tokens":3}
{"arrival_us":9,"tenant":"b","prefix_blocks":[1,2],"prompt_tokens":32,"output_tokens":3}`
	requests, err := Read(context.Background(), strings.NewReader(input), 16)
	if err != nil {
		t.Fatal(err)
	}
	first := requests[0].Blocks
	if requests[1].Blocks[0] != first[0] || requests[1].Blocks[1] == first[1] ||
		requests[2].Blocks[1] == first[1] || requests[3].Blocks[0] == first[0] {
		t.Fatalf("incorrect prefix identities: %+v", requests)
	}
}

func TestReadRejectsInvalidRecords(t *testing.T) {
	for _, input := range []string{
		"",
		`{"tenant":"a","prompt_tokens":16,"output_tokens":1}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1} {}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1,"prefix_blocks":[1,2]}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1,"extra":5}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1}
{"arrival_us":0,"tenant":"a","prompt_tokens":16,"output_tokens":1}`,
	} {
		if _, err := Read(context.Background(), strings.NewReader(input), 16); err == nil {
			t.Errorf("expected an error for %q", input)
		}
	}
}

func TestReadRejectsAmbiguousTraceFields(t *testing.T) {
	for _, tc := range []struct {
		name, input, want string
	}{
		{"null block", `{"arrival_us":1,"tenant":"a","prompt_tokens":32,"output_tokens":1,"prefix_blocks":[null,2]}`, "not null"},
		{"null array", `{"arrival_us":1,"tenant":"a","prompt_tokens":32,"output_tokens":1,"prefix_blocks":null}`, "not null"},
		{"duplicate tenant", `{"arrival_us":1,"tenant":"a","tenant":"b","prompt_tokens":32,"output_tokens":1}`, "duplicate trace field"},
		{"duplicate prefix", `{"arrival_us":1,"tenant":"a","prompt_tokens":32,"output_tokens":1,"prefix_blocks":[1],"prefix_blocks":[0]}`, "duplicate trace field"},
		{"case variant", `{"arrival_us":1,"tenant":"a","Tenant":"b","prompt_tokens":32,"output_tokens":1}`, "unknown trace field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const valid = `{"arrival_us":0,"tenant":"a","prompt_tokens":32,"output_tokens":1,"prefix_blocks":[0,2]}`
			requests, err := Read(context.Background(), strings.NewReader(valid+"\n"+tc.input), 16)
			if err == nil || !strings.Contains(err.Error(), "trace line 2:") || !strings.Contains(err.Error(), tc.want) || requests != nil {
				t.Fatalf("expected line-specific %q error and no partial trace; got %v, %v", tc.want, err, requests)
			}
		})
	}
}

func TestReadAllowsZeroBlockAndEmptyOrOmittedPrefixes(t *testing.T) {
	const input = `{"arrival_us":0,"tenant":"a","prompt_tokens":16,"output_tokens":1,"prefix_blocks":[0]}
{"arrival_us":0,"tenant":"a","prefix_blocks":[0],"prompt_tokens":16,"output_tokens":1}
{"arrival_us":1,"tenant":"a","prefix_blocks":[],"prompt_tokens":16,"output_tokens":1}
{"arrival_us":2,"tenant":"a","prompt_tokens":16,"output_tokens":1}`
	requests, err := Read(context.Background(), strings.NewReader(input), 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 4 || len(requests[0].Blocks) != 1 || requests[0].Blocks[0] != requests[1].Blocks[0] ||
		len(requests[2].Blocks) != 0 || len(requests[3].Blocks) != 0 {
		t.Fatalf("unexpected prefix identities: %+v", requests)
	}
}

func TestGenerateIsRepeatable(t *testing.T) {
	options := Synthetic{Requests: 4096, Rate: 160, Profile: "burst", Seed: 19}
	first, err := Generate(context.Background(), options, 16)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Generate(context.Background(), options, 16)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("the same seed should generate an identical trace")
	}
}

func BenchmarkReplayBalanced(b *testing.B) {
	config := sim.DefaultConfig()
	requests, err := Generate(b.Context(), Synthetic{Requests: 10_000, Rate: 160, Profile: "burst", Seed: 42}, config.BlockTokens)
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		result, err := sim.Replay(b.Context(), config, requests, sim.Balanced)
		if err != nil {
			b.Fatal(err)
		}
		if result.Requests != len(requests) {
			b.Fatalf("completed %d of %d requests", result.Requests, len(requests))
		}
	}
}

func TestTraceRejectsAmbiguousUnicodeTenantIDs(t *testing.T) {
	const begin = `{"arrival_us":0,"tenant":`
	const end = `,"prompt_tokens":16,"output_tokens":1,"prefix_blocks":[1]}`
	for _, tc := range []struct{ raw, want string }{
		{`"\uD800"`, "unpaired UTF-16"},
		{`"\uD801"`, "unpaired UTF-16"},
		{`"\uDC00"`, "unpaired UTF-16"},
		{`"\uD800\u0041"`, "unpaired UTF-16"},
		{`"\uD800x"`, "unpaired UTF-16"},
		{`"\uD800\\uDC00"`, "unpaired UTF-16"},
		{"\"" + string([]byte{0xff}) + "\"", "valid UTF-8"},
		{"\"" + string([]byte{0xfe}) + "\"", "valid UTF-8"},
	} {
		if got, err := Read(context.Background(), strings.NewReader(begin+tc.raw+end), 16); err == nil || !strings.Contains(err.Error(), tc.want) || got != nil {
			t.Fatalf("want %s error and no trace for %q, got %v %v", tc.want, tc.raw, got, err)
		}
	}
	// A literal supplementary character and its paired UTF-16 serialization
	// denote the same identifier. Literal backslash-u and valid U+FFFD are
	// distinct identifiers and must not accidentally reuse that prefix.
	var rows []string
	for _, raw := range []string{`"😀"`, `"\uD83D\uDE00"`, `"\\uD800"`, `"�"`, `"\uFFFD"`, `"escaped\"quote"`} {
		rows = append(rows, begin+raw+end)
	}
	got, err := Read(context.Background(), strings.NewReader(strings.Join(rows, "\n")), 16)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Blocks[0] != got[1].Blocks[0] || got[3].Blocks[0] != got[4].Blocks[0] ||
		got[0].Blocks[0] == got[2].Blocks[0] || got[2].Blocks[0] == got[3].Blocks[0] ||
		got[0].Blocks[0] == got[3].Blocks[0] || got[5].Blocks[0] == got[0].Blocks[0] {
		t.Fatalf("incorrect Unicode cache identities: %+v", got)
	}
}

// Supply one row per Read so an incremental rejection can be distinguished
// from eager parsing of the entire stream.
type rowReader struct {
	row   string
	calls int
}

func (r *rowReader) Read(p []byte) (int, error) {
	r.calls++
	if r.calls > 3 {
		return 0, io.ErrUnexpectedEOF
	}
	return copy(p, r.row), nil
}

func TestReadLimitedStopsAtRequestAndPrefixBounds(t *testing.T) {
	const row = `{"arrival_us":0,"tenant":"x","prompt_tokens":32,"output_tokens":1,"prefix_blocks":[1,2]}` + "\n"
	for _, tc := range []struct {
		limits TraceLimits
		want   string
	}{
		{TraceLimits{Requests: 2}, "2 request limit"},
		{TraceLimits{PrefixBlocks: 4}, "4 prefix-entry limit"},
	} {
		r := &rowReader{row: row}
		got, err := ReadLimited(context.Background(), r, 16, tc.limits)
		if err == nil || !strings.Contains(err.Error(), tc.want) || got != nil || r.calls != 3 {
			t.Fatalf("expected early rejection on row 3 for %s, got %v %v with %d reads", tc.want, got, err, r.calls)
		}
	}
	input := row + "\n" + row + "\n"
	limits := TraceLimits{Requests: 2, PrefixBlocks: 4, Bytes: int64(len(input))}
	got, err := ReadLimited(context.Background(), strings.NewReader(input), 16, limits)
	if err != nil || len(got) != 2 || !reflect.DeepEqual(got[0].Blocks, got[1].Blocks) {
		t.Fatalf("exact limits and blank rows should succeed, got %v %v", got, err)
	}
	limits.Bytes--
	if got, err := ReadLimited(context.Background(), strings.NewReader(input), 16, limits); err == nil || !strings.Contains(err.Error(), "encoded-byte limit") || got != nil {
		t.Fatalf("byte overflow must reject rather than silently truncate: %v %v", got, err)
	}
	limits.Bytes = -1
	if _, err := ReadLimited(context.Background(), strings.NewReader(input), 16, limits); err == nil {
		t.Fatal("negative byte limit must fail")
	}
}
