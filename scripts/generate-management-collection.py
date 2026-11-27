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
            for param in ["namespace", "tenant", "provider", "effective_user", "job_id"]:
                url = url.replace("{" + param + "}", "{{" + ({"effective_user": "effectiveUser", "job_id": "jobId"}.get(param, param)) + "}}")
            body = operation.get("requestBody", {}).get("content", {}).get("application/json", {}).get("example")
            if body is not None:
                body = dict(body)
                if name == "wakeRetry":
                    body["expected_transition_version"] = "{{retryTransitionVersion}}"
                # Desired partition settings for the dedicated fixture.
                for flag in ("paused", "draining", "held"):
                    if flag in body:
                        body[flag] = False
            write_request(name, index * 1000, method.upper(), url, body)
    write_request("missingBearer", 21000, "GET", base + "/health", auth={"type": "noauth"})
    write_request("readOnlyCannotPause", 22000, "PUT", base + "/pause", {"paused": True, "reason": "contract-check"}, auth={"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]})
    write_request("actorSpoofRejected", 23000, "PUT", base + "/pause", {"paused": True, "reason": "contract-check", "actor": "spoofed"})
    write_request("invalidPageRejected", 24000, "GET", base + "/queues?limit=101", query=[{"key": "limit", "value": "101"}])
    job = base + "/queues/{{effectiveUser}}/jobs/{{jobId}}"
    names.update({key: "JobDeliveries" for key in ["firstDeliveryPage", "lastDeliveryPage", "emptyDeliveryPage"]})
    write_request("firstDeliveryPage", 15000, "GET", job + "/deliveries?limit=1", query=[{"key": "limit", "value": "1"}])
    write_request("lastDeliveryPage", 16000, "GET", job + "/deliveries?limit=1&after_transition_version={{deliveryCursor}}", query=[{"key": "limit", "value": "1"}, {"key": "after_transition_version", "value": "{{deliveryCursor}}"}])
    write_request("emptyDeliveryPage", 17000, "GET", job + "/deliveries?after_transition_version=9223372036854775807", query=[{"key": "after_transition_version", "value": "9223372036854775807"}])
    write_request("wrongUserJob", 25000, "GET", job.replace("{{effectiveUser}}", "other"))
    write_request("wrongUserDeliveries", 26000, "GET", job.replace("{{effectiveUser}}", "other") + "/deliveries")
    write_request("wrongProviderJob", 27000, "GET", job.replace("{{provider}}", "other"))
    write_request("missingScopedJob", 28000, "GET", job.replace("{{jobId}}", "missing-job"))
    write_request("invalidDeliveryCursor", 29000, "GET", job + "/deliveries?after_transition_version=01", query=[{"key": "after_transition_version", "value": "01"}])
    write_request("missingJobBearer", 30000, "GET", job, auth={"type": "noauth"})
    wake = job + "/retry-wake"
    wake_body = {"expected_transition_version": "{{retryTransitionVersion}}", "reason": "provider-recovered"}
    names.update({"repeatRetryWake": "RetryWakeResult", "inspectWokenJob": "Job"})
    write_request("repeatRetryWake", 14000, "POST", wake, wake_body)
    write_request("staleRetryWake", 14500, "POST", wake, {"expected_transition_version": "1", "reason": "contract-check"})
    write_request("inspectWokenJob", 14600, "GET", job)
    write_request("wrongUserWake", 31000, "POST", wake.replace("{{effectiveUser}}", "other"), wake_body)
    write_request("wrongProviderWake", 32000, "POST", wake.replace("{{provider}}", "other"), wake_body)
    write_request("readOnlyCannotWake", 33000, "POST", wake, wake_body, auth={"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]})
    write_request("actorSpoofWakeRejected", 34000, "POST", wake, dict(wake_body, actor="spoofed"))
    write_request("invalidRetryVersion", 35000, "POST", wake, {"expected_transition_version": "01", "reason": "contract-check"})
    write_request("missingRetryBearer", 36000, "POST", wake, wake_body, auth={"type": "noauth"})
    statuses = {"missingBearer": 401, "readOnlyCannotPause": 403, "actorSpoofRejected": 400, "invalidPageRejected": 400}
    statuses.update({"wrongUserJob": 404, "wrongUserDeliveries": 404, "wrongProviderJob": 404, "missingScopedJob": 404, "invalidDeliveryCursor": 400, "missingJobBearer": 401})
    statuses.update({"staleRetryWake": 409, "wrongUserWake": 404, "wrongProviderWake": 404, "readOnlyCannotWake": 403, "actorSpoofWakeRejected": 400, "invalidRetryVersion": 400, "missingRetryBearer": 401})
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
if (pm.info.requestName === "inspectJob") pm.test("scoped job identity and observed retry cycle", () => {
  pm.expect(pm.response.json().id).to.eql(pm.variables.get("jobId"));
  pm.expect(pm.response.json().state).to.eql("retry_wait");
  pm.expect(pm.response.json().transition_version).to.eql("3");
  pm.collectionVariables.set("retryTransitionVersion", pm.response.json().transition_version);
});
if (pm.info.requestName === "wakeRetry") pm.test("wake changes readiness without consuming the cycle", () => {
  const result = pm.response.json();
  pm.expect(result.outcome).to.eql("woken");
  pm.expect(Date.parse(result.previous_ready_at)).to.be.above(Date.parse(result.ready_at));
  pm.collectionVariables.set("wokenReadyAt", result.ready_at);
});
if (pm.info.requestName === "repeatRetryWake") pm.test("repeat is an already-ready no-op", () => {
  const result = pm.response.json();
  pm.expect(result.outcome).to.eql("already_ready");
  pm.expect(result.previous_ready_at).to.eql(null);
  pm.expect(result.ready_at).to.eql(pm.collectionVariables.get("wokenReadyAt"));
});
if (pm.info.requestName === "staleRetryWake") pm.test("stale retry reports its current wide version", () => {
  pm.expect(pm.response.json().error.code).to.eql("stale_transition_version");
  pm.expect(pm.response.json().error.details.current_transition_version).to.eql(pm.collectionVariables.get("retryTransitionVersion"));
});
if (pm.info.requestName === "inspectWokenJob") pm.test("wake preserves lifecycle version and lease state", () => {
  const job = pm.response.json();
  pm.expect(job.state).to.eql("retry_wait");
  pm.expect(job.transition_version).to.eql(pm.collectionVariables.get("retryTransitionVersion"));
  pm.expect(job.ready_at).to.eql(pm.collectionVariables.get("wokenReadyAt"));
  pm.expect(job.lease).to.eql(null);
});
if (pm.info.requestName === "firstDeliveryPage") pm.test("bounded first page carries continuation", () => {
  const page = pm.response.json();
  pm.expect(page.deliveries).to.have.lengthOf(1);
  pm.expect(page.next_after_transition_version).to.eql("1");
  pm.collectionVariables.set("deliveryCursor", page.next_after_transition_version);
});
if (pm.info.requestName === "lastDeliveryPage") pm.test("exact final page closes continuation", () => {
  const page = pm.response.json();
  pm.expect(page.deliveries).to.have.lengthOf(1);
  pm.expect(page.deliveries[0].transition_version).to.eql("3");
  pm.expect(page.next_after_transition_version).to.eql(null);
});
if (pm.info.requestName === "emptyDeliveryPage") pm.test("known job empty history remains successful", () => {
  pm.expect(pm.response.json().deliveries).to.have.lengthOf(0);
  pm.expect(pm.response.json().next_after_transition_version).to.eql(null);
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
    variables = [{"key": k, "value": v} for k, v in {"baseUrl": "http://127.0.0.1:3000", "bearerToken": "", "readerToken": "", "namespace": "sample", "tenant": "tenant", "provider": "provider", "effectiveUser": "user", "jobId": "sample-job", "deliveryCursor": "", "retryTransitionVersion": "", "wokenReadyAt": ""}.items()]
    lines = ["$kind: collection", "description: Local PostgreSQL fixture contract checks derived from openapi.json. Supply synthetic fixture tokens at runtime.", "variables: " + encode(variables), 'auth: {type: bearer, credentials: [{key: token, value: "{{bearerToken}}"}]}', "scripts:", "  - type: http:afterResponse", "    language: text/javascript", "    code: |"]
    lines += ["      " + line for line in code.splitlines()]
    (DEST / ".resources/definition.yaml").write_text("\n".join(lines) + "\n")

if __name__ == "__main__":
    main()
