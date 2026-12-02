const assert = require("node:assert/strict");
const { generateKeyPairSync, sign } = require("node:crypto");
const fs = require("node:fs");
const { createRequire } = require("node:module");
const path = require("node:path");
const requireWranglerDependency = createRequire(require.resolve("wrangler/package.json"));
const { Miniflare, convertV4MiniflareOptions } = requireWranglerDependency("miniflare");

// Run the deployed Worker module and intercept only its public-key request.
async function verify(bundle) {
  const issuer = "https://hogflare-test.cloudflareaccess.com";
  const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const jwk = { ...publicKey.export({format: "jwk"}), kid: "test", alg: "RS256" };
  const encode = data => Buffer.from(JSON.stringify(data)).toString("base64url");
  function token(email) {
    const now = Math.floor(Date.now() / 1000);
    const claims = { iss: issuer, aud: ["admin-app"], type: "app", sub: "user", email, iat: now - 1, exp: now + 120 };
    const signed = encode({alg: "RS256", kid: "test"}) + "." + encode(claims);
    return signed + "." + sign("RSA-SHA256", Buffer.from(signed), privateKey).toString("base64url");
  }
  const scriptPath = path.resolve(bundle);
  const modulesRoot = path.dirname(scriptPath);
  const script = fs.readFileSync(scriptPath, "utf8").replace(/^import source wasmModule from/, "import wasmModule from");
  const modules = [{type: "ESModule", path: scriptPath, contents: script}];
  for (const name of fs.readdirSync(modulesRoot, {recursive: true})) {
    const file = path.join(modulesRoot, name);
    if (file === scriptPath) continue;
    if (name.endsWith(".wasm")) modules.push({type: "CompiledWasm", path: file, contents: fs.readFileSync(file)});
    else if (name.endsWith(".js")) modules.push({type: "ESModule", path: file, contents: fs.readFileSync(file, "utf8")});
  }
  let certRequests = 0;
  const worker = new Miniflare(convertV4MiniflareOptions({
    modules, modulesRoot,
    compatibilityDate: "2025-01-09",
    bindings: {
      CLOUDFLARE_PIPELINE_ENDPOINT: "https://pipeline.invalid",
      POSTHOG_API_KEY: "test", HOGFLARE_ACCESS_TEAM_DOMAIN: "hogflare-test.cloudflareaccess.com",
      HOGFLARE_ACCESS_AUD: "admin-app", HOGFLARE_ACCESS_PUBLISHERS: "editor@example.org",
    },
    outboundService: async request => {
      assert.equal(request.url, issuer + "/cdn-cgi/access/certs");
      certRequests++;
      return Response.json({keys: [jwk]});
    },
  }));
  try {
    function request(path, email, method = "GET") {
      return worker.dispatchFetch("https://admin.example.org" + path, {
        method, headers: email ? {"cf-access-jwt-assertion": token(email)} : {},
      });
    }
    assert.equal((await request("/analytics")).status, 401);
    for (const [email, role] of [["user@example.org", "viewer"], ["editor@example.org", "publisher"]]) {
      const response = await request("/admin/api/session", email);
      const body = await response.text();
      assert.equal(response.status, 200, body);
      assert.deepEqual(JSON.parse(body), {role});
    }
    assert.equal((await request("/analytics/api/dashboards", "user@example.org", "POST")).status, 403);
    assert.equal(certRequests, 1);
  } finally {
    await worker.dispose();
  }
}

verify(process.argv[2] || "build/index.js").catch(error => {
  console.error(error);
  process.exitCode = 1;
});
