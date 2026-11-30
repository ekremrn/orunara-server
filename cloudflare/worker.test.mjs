import test from "node:test";
import assert from "node:assert/strict";
import worker from "./worker.mjs";

test("refused API requests stop at the edge, static files bypass counters", async () => {
  const calls = [];
  const binding = name => ({
    async limit({key}) { calls.push([name, key]); return {success: false}; },
  });
  const env = {
    SELECTION_LIMIT: binding("select"), API_LIMIT: binding("api"),
    ORUNARA_WEB: { fetch() { calls.push("origin"); return new Response("asset"); } },
  };
  for (const [path, method] of [["/api/scenarios/select?style=swing","POST"], ["/api/live","GET"]]) {
    const req = new Request("https://example.com" + path, {method, headers: {"CF-Connecting-IP": "192.0.2.1"}});
    const response = await worker.fetch(req, env);
    assert.equal(response.status, 429);
    assert.equal(response.headers.get("Retry-After"), "60");
  }
  assert.equal((await worker.fetch(new Request("https://example.com/assets/app.js"), env)).status, 200);
  assert.deepEqual(calls, [["select","192.0.2.1"],["api","192.0.2.1"],"origin"]);
});
