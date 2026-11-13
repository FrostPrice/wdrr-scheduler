#!/usr/bin/env python3
"""Derive local Postman v3 requests and assertions from the authoritative OpenAPI.

Uses only Python's standard library. Files are YAML; JSON scalars preserve exact
quoting and block scalars keep the shared assertions readable. No network I/O.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "crates/wdrr-scheduler-management/openapi.json"
DEST = ROOT / "postman/collections/partition-management"

def encode(value):
    return json.dumps(value, ensure_ascii=False)

def schema(value):
    if isinstance(value, list):
        return [schema(v) for v in value]
    if not isinstance(value, dict):
        return value
    converted = {k: schema(v) for k, v in value.items() if k not in ("nullable", "example", "description")}
    if "$ref" in converted:
        converted["$ref"] = converted["$ref"].replace("#/components/schemas/", "#/definitions/")
    return {"anyOf": [converted, {"type": "null"}]} if value.get("nullable") else converted

def write_request(name, order, method, url, body=None, auth=None, query=None):
    lines = ["$kind: http-request", f"order: {order}", f"method: {method}", f"url: {encode(url)}"]
    if auth:
        lines.append("auth: " + encode(auth))
    if query:
        lines.append("queryParams: " + encode(query))
    if body is not None:
        lines += ['headers: [{key: Content-Type, value: application/json}]', "body:", "  type: json", "  content: " + encode(encode(body))]
    (DEST / f"{name}.request.yaml").write_text("\n".join(lines) + "\n")

def main():
    spec = json.loads(SPEC.read_text())
    DEST.mkdir(parents=True, exist_ok=True)
    (DEST / ".resources").mkdir(exist_ok=True)
    # Only files owned by this generator are replaced.
    for existing in DEST.glob("*.request.yaml"):
        existing.unlink()
    names = {}
    base = "{{baseUrl}}/v1/partitions/{{namespace}}/{{tenant}}/{{provider}}"
    for index, (path, methods) in enumerate(spec["paths"].items(), 1):
        for method, operation in methods.items():
            name = operation["operationId"]
            names[name] = operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"].split("/")[-1]
            url = "{{baseUrl}}" + path
            for param in ["namespace", "tenant", "provider", "effective_user"]:
                url = url.replace("{" + param + "}", "{{" + ("effectiveUser" if param == "effective_user" else param) + "}}")
            body = operation.get("requestBody", {}).get("content", {}).get("application/json", {}).get("example")
            if body is not None:
                body = dict(body)
                # Safe repeatable desired states for the dedicated fixture.
                for flag in ("paused", "draining", "held"):
                    if flag in body:
                        body[flag] = False
            write_request(name, index * 1000, method.upper(), url, body)
    write_request("missingBearer", 11000, "GET", base + "/health", auth={"type": "noauth"})
    write_request("readOnlyCannotPause", 12000, "PUT", base + "/pause", {"paused": True, "reason": "contract-check"}, auth={"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]})
    write_request("actorSpoofRejected", 13000, "PUT", base + "/pause", {"paused": True, "reason": "contract-check", "actor": "spoofed"})
    write_request("invalidPageRejected", 14000, "GET", base + "/queues?limit=101", query=[{"key": "limit", "value": "101"}])
    statuses = {"missingBearer": 401, "readOnlyCannotPause": 403, "actorSpoofRejected": 400, "invalidPageRejected": 400}
    code = "const definitions = " + json.dumps(schema(spec["components"]["schemas"]), indent=2) + ";\n"
    code += "const contracts = " + encode(names) + ";\nconst statuses = " + encode(statuses) + ";\n"
    code += '''const expected = statuses[pm.info.requestName] || 200;
pm.test("contract status", () => pm.response.to.have.status(expected));
pm.test("response is non-cacheable JSON", () => {
  pm.expect(pm.response.headers.get("Cache-Control")).to.eql("no-store");
  pm.expect(pm.response.headers.get("Content-Type")).to.include("application/json");
});
pm.test("response conforms to OpenAPI schema", () => {
  const type = expected === 200 ? contracts[pm.info.requestName] : "Error";
  pm.response.to.have.jsonSchema({$ref: "#/definitions/" + type, definitions});
});
if (expected === 401) pm.test("Bearer challenge", () => pm.expect(pm.response.headers.get("WWW-Authenticate")).to.eql("Bearer"));
pm.test("no payloads or mutation tokens", () => {
  const forbidden = ["payload", "payload_bytes", "lease_token", "coordinator_token", "bearerToken"];
  function inspect(value) {
    if (!value || typeof value !== "object") return;
    Object.keys(value).forEach(key => {
      pm.expect(forbidden).not.to.include(key);
      inspect(value[key]);
    });
  }
  inspect(pm.response.json());
});
'''
    variables = [{"key": k, "value": v} for k, v in {"baseUrl": "http://127.0.0.1:3000", "bearerToken": "", "readerToken": "", "namespace": "sample", "tenant": "tenant", "provider": "provider", "effectiveUser": "user"}.items()]
    lines = ["$kind: collection", "description: Local PostgreSQL fixture contract checks derived from openapi.json. Supply synthetic fixture tokens at runtime.", "variables: " + encode(variables), 'auth: {type: bearer, credentials: [{key: token, value: "{{bearerToken}}"}]}', "scripts:", "  - type: http:afterResponse", "    language: text/javascript", "    code: |"]
    lines += ["      " + line for line in code.splitlines()]
    (DEST / ".resources/definition.yaml").write_text("\n".join(lines) + "\n")

if __name__ == "__main__":
    main()
