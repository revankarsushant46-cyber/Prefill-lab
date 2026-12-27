// A dedicated worker owns the whole simulator. Abort terminates the worker;
// each experiment receives a fresh engine and bounded, immutable JSON.
importScripts("/assets/wasm_exec.js");
const ready=(async()=>{
  const go=new Go();
  const response=await fetch("/assets/prefill.wasm");
  if(!response.ok)throw new Error("Simulation runtime unavailable.");
  const bytes=await response.arrayBuffer();
  const {instance}=await WebAssembly.instantiate(bytes,go.importObject);
  go.run(instance).catch(error=>{self.postMessage({error:"Simulation runtime stopped."})});
  if(typeof self.prefillRun!=="function")throw new Error("Simulation runtime did not initialize.");
})();
self.onmessage=async({data})=>{
  try{
    await ready;
    if(typeof data?.body!=="string"||data.body.length>2*1024*1024)throw new Error("Request too large.");
    self.postMessage(JSON.parse(self.prefillRun(data.path,data.body)));
  }catch(error){self.postMessage({error:error.message||"Simulation worker failed."})}
};
