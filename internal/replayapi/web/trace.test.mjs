import {test} from "node:test";
import assert from "node:assert/strict";
import {parseAndAnonymize,demoTrace,traceStats} from "./trace.mjs";

const row = (tenant, ids, arrival=0) => JSON.stringify({arrival_us:arrival,tenant,prefix_blocks:ids,prompt_tokens:32,output_tokens:2});
test("anonymization preserves equality within a tenant and ordered prefixes",()=>{
  const original=[row("alice-private",[5000,7000]),row("alice-private",[5000,8000],3),row("bob-private",[5000,7000],3)].join("\n");
  const out=parseAndAnonymize(original);
  assert.deepEqual(out.map(r=>r.tenant),["tenant-1","tenant-1","tenant-2"]);
  assert.deepEqual(out.map(r=>r.prefix_blocks),[[1,2],[1,3],[1,2]]);
  assert.equal(JSON.stringify(out).includes("alice-private"),false);
  assert.equal(JSON.stringify(out).includes("5000"),false);
  assert.deepEqual(traceStats(out),{requests:3,prompt:96,output:6,spanUS:3});
});
test("browser importer rejects duplicate fields, unsafe ids and unsupported metadata",()=>{
  for(const input of [
    row("t",[1]).replace('"tenant":"t"','"tenant":"t","tenant":"other"'),
    row("t",[1]).replace('"tenant":"t"','"tenant":"t","\\u0074enant":"other"'),
    row("t",[9007199254740992]),
    row("t",[1]).replace('"tenant":"t"','"tenant":"\\ud800"'),
    row("t",[1]).replace('"output_tokens":2','"output_tokens":2,"prompt":"private actual text"'),
    row("t",[1],9)+"\n"+row("t",[1],3),
    row("t",[]).replace('"prefix_blocks":[]','"prefix_blocks":null'),
  ]) assert.throws(()=>parseAndAnonymize(input));
});
test("demo is deterministic and trace bounds are enforced",()=>{
  assert.deepEqual(demoTrace(),demoTrace());
  assert.equal(traceStats(demoTrace()).requests,96);
  assert.throws(()=>parseAndAnonymize(Array(1025).fill(row("t",[1])).join("\n")));
});
