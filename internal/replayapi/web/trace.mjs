// Local metadata-only trace preparation. Original tenant names and prefix IDs
// are replaced before the HTTP request is assembled. Nothing is persisted.
export const MAX_RECORDS = 1024;
export const MAX_BYTES = 2 * 1024 * 1024;
const FIELDS = new Set(["arrival_us", "tenant", "prefix_blocks", "prompt_tokens", "output_tokens"]);

function rejectDuplicateKeys(line, n) {
  // JSON.parse validates syntax first. Inspect strings at the top-level
  // object depth before a colon, including escaped field names.
  const seen = new Set();
  let depth = 0;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (c === "{" || c === "[") depth++;
    if (c === "}" || c === "]") depth--;
    if (c !== '"') continue;
    const start = i++;
    while (i < line.length) {
      if (line[i] === "\\") { i += 2; continue; }
      if (line[i] === '"') break;
      i++;
    }
    let j = i + 1;
    while (j < line.length && /\s/.test(line[j])) j++;
    if (depth === 1 && line[j] === ":") {
      const key = JSON.parse(line.slice(start, i + 1));
      if (seen.has(key)) throw new Error("Duplicate field on line " + n + ".");
      seen.add(key);
    }
  }
}

function validTenant(value) {
  if (typeof value !== "string" || !value.trim()) return false;
  for (const c of value) {
    const n = c.codePointAt(0);
    if (n >= 0xd800 && n <= 0xdfff) return false;
  }
  return true;
}
function integer(value, minimum, maximum) {
  return Number.isSafeInteger(value) && value >= minimum && value <= maximum;
}

export function parseAndAnonymize(text) {
  if (typeof text !== "string" || text.length > MAX_BYTES) throw new Error("Trace exceeds the browser input limit.");
  const out = [];
  const tenants = new Map();
  let previous = 0, prefixes = 0;
  for (const [i, raw] of text.split(/\r?\n/).entries()) {
    const line = raw.trim();
    if (!line) continue;
    if (out.length >= MAX_RECORDS) throw new Error("Use at most 1,024 trace records.");
    let r;
    try { r = JSON.parse(line); } catch { throw new Error("Malformed JSON on line " + (i + 1) + "."); }
    if (!r || typeof r !== "object" || Array.isArray(r) || Object.keys(r).some(k => !FIELDS.has(k)))
      throw new Error("Unsupported metadata on line " + (i + 1) + ". Only the documented trace fields are allowed.");
    rejectDuplicateKeys(line, i + 1);
    if (!integer(r.arrival_us, previous, 1_000_000_000_000_000) ||
        !validTenant(r.tenant) || !integer(r.prompt_tokens, 1, 1_048_576) ||
        !integer(r.output_tokens, 1, 65_536)) throw new Error("Invalid arrival, tenant or token counts on line " + (i + 1) + ".");
    const blocks = Object.hasOwn(r, "prefix_blocks") ? r.prefix_blocks : [];
    if (!Array.isArray(blocks) || blocks.length > Math.floor(r.prompt_tokens / 16) ||
        blocks.some(b => !integer(b, 0, Number.MAX_SAFE_INTEGER)))
      throw new Error("Invalid or unsafe prefix block ID on line " + (i + 1) + ". Use exact JSONL CLI/API for IDs beyond the browser's safe integer range.");
    prefixes += blocks.length;
    if (prefixes > 65_536) throw new Error("Use at most 65,536 prefix entries.");
    previous = r.arrival_us;
    let t = tenants.get(r.tenant);
    if (!t) { t = { id: "tenant-" + (tenants.size + 1), blocks: new Map() }; tenants.set(r.tenant, t); }
    const ids = blocks.map(b => {
      if (!t.blocks.has(b)) t.blocks.set(b, t.blocks.size + 1);
      return t.blocks.get(b);
    });
    out.push({arrival_us:r.arrival_us, tenant:t.id, prefix_blocks:ids, prompt_tokens:r.prompt_tokens, output_tokens:r.output_tokens});
  }
  if (!out.length) throw new Error("Trace contains no usable records.");
  return out;
}

export function demoTrace() {
  let time = 0;
  const records = [];
  for (let i = 0; i < 96; i++) {
    if (i) time += i >= 24 && i < 60 ? 350 : 8000;
    const tenant = i >= 24 && i < 60 ? 0 : i % 3;
    records.push({arrival_us:time,tenant:"demo-"+tenant,prefix_blocks:[1,2,3,4+(i%2)],prompt_tokens:128+(i%4)*32,output_tokens:8+i%9});
  }
  return records;
}

export function traceStats(trace) {
  let prompt = 0, output = 0;
  for (const r of trace) { prompt += r.prompt_tokens; output += r.output_tokens; }
  return {requests:trace.length, prompt, output, spanUS:trace.at(-1).arrival_us-trace[0].arrival_us};
}
