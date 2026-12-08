#!/usr/bin/env python3
"""Derive local Postman requests and assertions from generated OpenAPI 3.1.

Uses only Python's standard library. Files are YAML; JSON scalars preserve exact
quoting and block scalars keep the shared assertions readable. No network I/O.
"""
import argparse
from functools import partial
import json
import tempfile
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
    # The generated subset uses ordinary objects, enums, arrays and explicit
    # null unions, all supported by the collection validator. OpenAPI 3.1 also
    # permits $ref siblings: preserve their validation meaning for older engines
    # by composing them with allOf rather than letting a draft-04 engine ignore them.
    converted = {k: schema(v) for k, v in value.items()
                 if k not in ("example", "examples", "description", "$schema")}
    # OpenAPI integer formats are annotations not understood by the older
    # collection JSON Schema validator. Bounds and integer types remain intact.
    if converted.get("format") in ("int32", "int64"):
        converted.pop("format")
    if "$ref" in converted:
        reference = converted.pop("$ref").replace("#/components/schemas/", "#/definitions/")
        return {"allOf": [{"$ref": reference}, converted]} if converted else {"$ref": reference}
    return converted

def write_request(destination, name, order, method, url, body=None, auth=None, query=None):
    lines = ["$kind: http-request", f"order: {order}", f"method: {method}", f"url: {encode(url)}"]
    if auth:
        lines.append("auth: " + encode(auth))
    if query:
        lines.append("queryParams: " + encode(query))
    if body is not None:
        lines += ['headers: [{key: Content-Type, value: application/json}]', "body:", "  type: json", "  content: " + encode(encode(body))]
    (destination / f"{name}.request.yaml").write_text("\n".join(lines) + "\n")

def generate(destination):
    spec = json.loads(SPEC.read_text())
    if not spec.get("openapi", "").startswith("3.1."):
        raise ValueError("expected code-generated OpenAPI 3.1")
    writer = partial(write_request, destination)
    # OpenAPI objects have no execution order. Fixture workflows do.
    operation_order = {name: index * 1000 for index, name in enumerate([
        "inspectPartitionHealth", "listActiveQueues", "inspectQueueDispatch",
        "setPartitionPause", "setPartitionDrain", "setQueueHold", "setQueueWeight",
        "setProviderRate", "setProviderConcurrency", "setUnstartedCapacity",
        "inspectJob", "inspectJobDeliveries", "wakeRetry",
    ], 1)}
    operation_order.update({"cancelJob": 37000, "expireJob": 38000, "listUnpublishedDeliveries": 51000, "inspectOutboxHealth": 52000})
    operation_order.update({"checkPartitionConsistency":69000,"checkQueueConsistency":70000,"repairQueue":75000,"repairPartitionCounters":76000})
    operation_order.update({"checkGlobalCapacity":110000,"repairGlobalCapacity":115000})
    operation_order.update({"inspectPartitionEligibility":123000})
    operation_order.update({"scrapeOperationalMetrics":129000})
    operation_order.update({name: 140000 + i * 1000 for i, name in enumerate([
        "inspectNamespaceUserRate", "setNamespaceUserRate", "inspectTenantUserRate",
        "setTenantUserRate", "inspectProviderUserRate", "setProviderUserRate"])} )
    destination.mkdir(parents=True, exist_ok=True)
    (destination / ".resources").mkdir(exist_ok=True)
    # Only files owned by this generator are replaced.
    for existing in destination.glob("*.request.yaml"):
        existing.unlink()
    names = {}
    base = "{{baseUrl}}/v1/partitions/{{namespace}}/{{tenant}}/{{provider}}"
    for index, (path, methods) in enumerate(spec["paths"].items(), 1):
        for method, operation in methods.items():
            name = operation["operationId"]
            success_content = operation["responses"]["200"]["content"]
            names[name] = ("PrometheusText" if "text/plain" in success_content else
                           success_content["application/json"]["schema"]["$ref"].split("/")[-1])
            url = "{{baseUrl}}" + path
            for param in ["namespace", "tenant", "provider", "effective_user", "job_id"]:
                url = url.replace("{" + param + "}", "{{" + ({"effective_user": "effectiveUser", "job_id": "jobId"}.get(param, param)) + "}}")
            body = operation.get("requestBody", {}).get("content", {}).get("application/json", {}).get("example")
            if body is not None:
                body = dict(body)
                if name in ("setNamespaceUserRate", "setTenantUserRate", "setProviderUserRate"):
                    body["start_interval_us"] = "2000"
                if name == "wakeRetry":
                    body["expected_transition_version"] = "{{retryTransitionVersion}}"
                # Desired partition settings for the dedicated fixture.
                for flag in ("paused", "draining", "held"):
                    if flag in body:
                        body[flag] = False
            if name == "expireJob":
                url = url.replace("{{jobId}}", "due-job")
            if name in ("checkQueueConsistency", "repairQueue"):
                url = url.replace("{{effectiveUser}}", "repair-user")
            auth = None
            if name in ("listUnpublishedDeliveries", "inspectOutboxHealth"):
                url += "?limit=1"
                auth = {"type": "bearer", "credentials": [{"key": "token", "value": "{{globalReaderToken}}"}]}
            elif name in ("inspectNamespaceUserRate", "inspectTenantUserRate", "inspectProviderUserRate", "setNamespaceUserRate", "setTenantUserRate", "setProviderUserRate"):
                token = "userRateReaderToken" if method == "get" else "userRateOperatorToken"
                auth = {"type":"bearer","credentials":[{"key":"token","value":"{{"+token+"}}"}]}
            elif name == "scrapeOperationalMetrics":
                auth = {"type":"bearer","credentials":[{"key":"token","value":"{{metricsToken}}"}]}
            elif name in ("checkGlobalCapacity", "repairGlobalCapacity"):
                token = "capacityReaderToken" if name == "checkGlobalCapacity" else "capacityOperatorToken"
                auth = {"type":"bearer","credentials":[{"key":"token","value":"{{"+token+"}}"}]}
            elif name in ("checkPartitionConsistency", "checkQueueConsistency", "inspectPartitionEligibility"):
                auth = {"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]}
            writer(name, operation_order[name], method.upper(), url, body, auth)
    writer("missingBearer", 21000, "GET", base + "/health", auth={"type": "noauth"})
    writer("readOnlyCannotPause", 22000, "PUT", base + "/pause", {"paused": True, "reason": "contract-check"}, auth={"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]})
    writer("actorSpoofRejected", 23000, "PUT", base + "/pause", {"paused": True, "reason": "contract-check", "actor": "spoofed"})
    writer("invalidPageRejected", 24000, "GET", base + "/queues?limit=101", query=[{"key": "limit", "value": "101"}])
    job = base + "/queues/{{effectiveUser}}/jobs/{{jobId}}"
    names.update({key: "JobDeliveries" for key in ["firstDeliveryPage", "lastDeliveryPage", "emptyDeliveryPage"]})
    writer("firstDeliveryPage", 15000, "GET", job + "/deliveries?limit=1", query=[{"key": "limit", "value": "1"}])
    writer("lastDeliveryPage", 16000, "GET", job + "/deliveries?limit=1&after_transition_version={{deliveryCursor}}", query=[{"key": "limit", "value": "1"}, {"key": "after_transition_version", "value": "{{deliveryCursor}}"}])
    writer("emptyDeliveryPage", 17000, "GET", job + "/deliveries?after_transition_version=9223372036854775807", query=[{"key": "after_transition_version", "value": "9223372036854775807"}])
    writer("wrongUserJob", 25000, "GET", job.replace("{{effectiveUser}}", "other"))
    writer("wrongUserDeliveries", 26000, "GET", job.replace("{{effectiveUser}}", "other") + "/deliveries")
    writer("wrongProviderJob", 27000, "GET", job.replace("{{provider}}", "other"))
    writer("missingScopedJob", 28000, "GET", job.replace("{{jobId}}", "missing-job"))
    writer("invalidDeliveryCursor", 29000, "GET", job + "/deliveries?after_transition_version=01", query=[{"key": "after_transition_version", "value": "01"}])
    writer("missingJobBearer", 30000, "GET", job, auth={"type": "noauth"})
    wake = job + "/retry-wake"
    wake_body = {"expected_transition_version": "{{retryTransitionVersion}}", "reason": "provider-recovered"}
    names.update({"repeatRetryWake": "RetryWakeResult", "inspectWokenJob": "Job"})
    writer("repeatRetryWake", 14000, "POST", wake, wake_body)
    writer("staleRetryWake", 14500, "POST", wake, {"expected_transition_version": "1", "reason": "contract-check"})
    writer("inspectWokenJob", 14600, "GET", job)
    writer("wrongUserWake", 31000, "POST", wake.replace("{{effectiveUser}}", "other"), wake_body)
    writer("wrongProviderWake", 32000, "POST", wake.replace("{{provider}}", "other"), wake_body)
    writer("readOnlyCannotWake", 33000, "POST", wake, wake_body, auth={"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]})
    writer("actorSpoofWakeRejected", 34000, "POST", wake, dict(wake_body, actor="spoofed"))
    writer("invalidRetryVersion", 35000, "POST", wake, {"expected_transition_version": "01", "reason": "contract-check"})
    writer("missingRetryBearer", 36000, "POST", wake, wake_body, auth={"type": "noauth"})
    names["inspectEmptyQueueDispatch"] = "QueueDispatch"
    writer("inspectEmptyQueueDispatch", 18000, "GET", base + "/queues/empty/dispatch")
    lifecycle_body = {"reason": "operator-request"}
    cancel_url = job + "/cancel"
    expire_url = job.replace("{{jobId}}", "due-job") + "/expire"
    for name, order, url in [("repeatCancellation", 39000, cancel_url), ("repeatExpiry", 40000, expire_url)]:
        names[name] = "CancellationResult" if name == "repeatCancellation" else "JobExpiryResult"
        writer(name, order, "POST", url, lifecycle_body)
    lifecycle_statuses = {}
    for index, (name, url, kind, status) in enumerate([
        ("wrongUserCancel", cancel_url.replace("{{effectiveUser}}", "other"), "normal", 404),
        ("wrongUserExpire", expire_url.replace("{{effectiveUser}}", "other"), "normal", 404),
        ("readerCannotCancel", cancel_url, "reader", 403),
        ("readerCannotExpire", expire_url, "reader", 403),
        ("actorSpoofCancel", cancel_url, "spoof", 400),
        ("actorSpoofExpire", expire_url, "spoof", 400),
        ("missingCancelBearer", cancel_url, "missing", 401),
        ("missingExpireBearer", expire_url, "missing", 401),
        ("expireCancelledJob", job + "/expire", "normal", 409),
        ("cancelExpiredJob", job.replace("{{jobId}}", "due-job") + "/cancel", "normal", 409),
    ], 41):
        auth = {"type": "noauth"} if kind == "missing" else ({"type": "bearer", "credentials": [{"key": "token", "value": "{{readerToken}}"}]} if kind == "reader" else None)
        writer(name, index * 1000, "POST", url, dict(lifecycle_body, actor="spoofed") if kind == "spoof" else lifecycle_body, auth)
        lifecycle_statuses[name] = status
    statuses = {"missingBearer": 401, "readOnlyCannotPause": 403, "actorSpoofRejected": 400, "invalidPageRejected": 400}
    statuses.update({"wrongUserJob": 404, "wrongUserDeliveries": 404, "wrongProviderJob": 404, "missingScopedJob": 404, "invalidDeliveryCursor": 400, "missingJobBearer": 401})
    statuses.update(lifecycle_statuses)
    statuses.update({"staleRetryWake": 409, "wrongUserWake": 404, "wrongProviderWake": 404, "readOnlyCannotWake": 403, "actorSpoofWakeRejected": 400, "invalidRetryVersion": 400, "missingRetryBearer": 401})
    global_auth = {"type": "bearer", "credentials": [{"key": "token", "value": "{{globalReaderToken}}"}]}
    outbox = "{{baseUrl}}/v1/outbox"
    continuation = "after_created_at={{outboxCreatedAt}}&after_delivery_id={{outboxDeliveryId}}"
    for name, order, url, contract in [
        ("secondOutboxPage", 53000, outbox + "/unpublished?limit=1&" + continuation, "OutboxBacklog"),
        ("remainingOutboxPage", 54000, outbox + "/unpublished?limit=100&" + continuation, "OutboxBacklog"),
        ("emptyOutboxPage", 55000, outbox + "/unpublished?after_created_at=9999-12-31T23%3A59%3A59Z&after_delivery_id=z", "OutboxBacklog"),
        ("completeOutboxHealth", 56000, outbox + "/health?limit=1000", "OutboxHealth"),
    ]:
        names[name] = contract
        writer(name, order, "GET", url, auth=global_auth)
    for index, (name, url, token, status) in enumerate([
        ("partitionCannotListOutbox", outbox + "/unpublished?limit=bad", "readerToken", 403),
        ("operatorCannotInspectOutbox", outbox + "/health?limit=bad", "bearerToken", 403),
        ("missingOutboxBearer", outbox + "/health", None, 401),
        ("pagesCannotInspectOutboxHealth", outbox + "/health?limit=bad", "outboxPagesToken", 403),
        ("healthCannotListOutbox", outbox + "/unpublished?limit=bad", "outboxHealthToken", 403),
        ("invalidOutboxPageLimit", outbox + "/unpublished?limit=101", "globalReaderToken", 400),
        ("invalidOutboxHealthLimit", outbox + "/health?limit=1001", "globalReaderToken", 400),
        ("partialOutboxCursor", outbox + "/unpublished?after_delivery_id=id", "globalReaderToken", 400),
        ("submicroOutboxCursor", outbox + "/unpublished?after_created_at=1970-01-01T00%3A00%3A00.000000001Z&after_delivery_id=id", "globalReaderToken", 400),
        ("duplicateOutboxLimit", outbox + "/unpublished?limit=1&limit=2", "globalReaderToken", 400),
        ("unknownOutboxQuery", outbox + "/health?actor=spoofed", "globalReaderToken", 400),
        ("invalidOutboxTimestamp", outbox + "/unpublished?after_created_at=invalid&after_delivery_id=id", "globalReaderToken", 400),
    ], 57):
        auth = {"type": "noauth"} if token is None else {"type": "bearer", "credentials": [{"key": "token", "value": "{{" + token + "}}"}]}
        writer(name, index * 1000, "GET", url, auth=auth)
        statuses[name] = status
    checks = [("Partition", base + "/reconciliation", "PartitionReconciliation"), ("Queue", base + "/queues/repair-user/reconciliation", "QueueReconciliation")]
    repairs = [("Partition", base + "/repair-counters", "PartitionRepairResult"), ("Queue", base + "/queues/repair-user/repair", "QueueRepairResult")]
    for index, (kind, url, contract) in enumerate(checks):
        for name, order, query in [("incomplete" + kind + "Check", 71000 + index * 1000, "?limit=1"), ("recheck" + kind, 77000 + index * 1000, "")]:
            names[name] = contract
            writer(name, order, "GET", url + query, auth={"type":"bearer","credentials":[{"key":"token","value":"{{readerToken}}"}]})
    for index, (kind, url, contract) in enumerate(repairs):
        writer("incomplete" + kind + "Repair", 73000 + index * 1000, "POST", url, {"limit":1,"reason":"operator-request"})
        statuses["incomplete" + kind + "Repair"] = 409
        name = "repeat" + kind + "Repair"
        names[name] = contract
        writer(name, 79000 + index * 1000, "POST", url, {"limit":100,"reason":"operator-request"})
    queue_check = base + "/queues/repair-user/reconciliation"
    queue_repair = base + "/queues/repair-user/repair"
    partition_check = base + "/reconciliation"
    partition_repair = base + "/repair-counters"
    repair_body = {"limit":100,"reason":"operator-request"}
    for index, (name, method, url, body, kind, status) in enumerate([
        ("readerCannotRepairQueue", "POST", queue_repair, repair_body, "reader", 403),
        ("readerCannotRepairPartition", "POST", partition_repair, repair_body, "reader", 403),
        ("spoofQueueRepairActor", "POST", queue_repair, dict(repair_body,actor="spoofed"), "normal", 400),
        ("spoofPartitionRepairActor", "POST", partition_repair, dict(repair_body,actor="spoofed"), "normal", 400),
        ("clientQueueCorrectionRejected", "POST", queue_repair, dict(repair_body,corrected={"pending":"0","head":None}), "normal", 400),
        ("clientPartitionCorrectionRejected", "POST", partition_repair, dict(repair_body,pending="0"), "normal", 400),
        ("invalidRepairBudget", "POST", queue_repair, dict(repair_body,limit=0), "normal", 400),
        ("invalidCheckBudget", "GET", partition_check + "?limit=1001", None, "normal", 400),
        ("wrongUserCheck", "GET", queue_check.replace("repair-user","missing"), None, "normal", 404),
        ("wrongUserRepair", "POST", queue_repair.replace("repair-user","missing"), repair_body, "normal", 404),
        ("wrongProviderCheck", "GET", partition_check.replace("{{provider}}","other"), None, "normal", 404),
        ("wrongProviderRepair", "POST", partition_repair.replace("{{provider}}","other"), repair_body, "normal", 404),
        ("missingCheckBearer", "GET", partition_check, None, "missing", 401),
        ("missingRepairBearer", "POST", queue_repair, repair_body, "missing", 401),
        ("duplicateCheckLimit", "GET", queue_check + "?limit=1&limit=2", None, "normal", 400),
        ("repairReasonRequired", "POST", queue_repair, {"limit":100}, "normal", 400),
        ("repairLimitRequired", "POST", partition_repair, {"reason":"operator-request"}, "normal", 400),
    ], 81):
        auth = {"type":"noauth"} if kind == "missing" else ({"type":"bearer","credentials":[{"key":"token","value":"{{readerToken}}"}]} if kind == "reader" else None)
        writer(name,index * 1000,method,url,body,auth)
        statuses[name] = status
    capacity = "{{baseUrl}}/v1/capacity"
    def capacity_auth(token):
        return {"type":"bearer","credentials":[{"key":"token","value":"{{"+token+"}}"}]}
    for name, order, method, suffix, body, token, status in [
        ("incompleteCapacityCheck",111000,"GET","/reconciliation?limit=1",None,"capacityReaderToken",200),
        ("incompleteCapacityRepair",112000,"POST","/repair",dict(repair_body,limit=1),"capacityOperatorToken",409),
        ("partitionCannotCheckCapacity",113000,"GET","/reconciliation?limit=bad",None,"readerToken",403),
        ("outboxCannotRepairCapacity",114000,"POST","/repair",repair_body,"globalReaderToken",403),
        ("recheckCapacity",116000,"GET","/reconciliation",None,"capacityReaderToken",200),
        ("repeatCapacityRepair",117000,"POST","/repair",repair_body,"capacityOperatorToken",200),
        ("readerCannotRepairCapacity",118000,"POST","/repair",repair_body,"capacityReaderToken",403),
        ("repairCannotCheckCapacity",119000,"GET","/reconciliation",None,"capacityOperatorToken",403),
        ("spoofCapacityActor",120000,"POST","/repair",dict(repair_body,actor="spoof"),"capacityOperatorToken",400),
        ("clientCapacityCorrection",121000,"POST","/repair",dict(repair_body,pending="0"),"capacityOperatorToken",400),
        ("invalidCapacityLimit",122000,"GET","/reconciliation?limit=1001",None,"capacityReaderToken",400),
    ]:
        writer(name,order,method,capacity+suffix,body,capacity_auth(token))
        statuses[name]=status
        if status==200:
            names[name]="GlobalCapacityRepairResult" if method=="POST" else "GlobalCapacityReconciliation"
    eligibility_url = base + "/eligibility"
    for name, order, suffix, token, status in [
        ("partialPartitionEligibility",36500,"?limit=1","readerToken",200),
        ("invalidEligibilityLimit",125000,"?limit=1001","readerToken",400),
        ("unknownEligibilityQuery",126000,"?actor=spoof","readerToken",400),
        ("duplicateEligibilityLimit",127000,"?limit=1&limit=2","readerToken",400),
        ("globalCannotInspectEligibility",128000,"?limit=bad","globalReaderToken",401),
    ]:
        writer(name,order,"GET",eligibility_url+suffix,auth=capacity_auth(token))
        statuses[name]=status
        if status==200:names[name]="PartitionEligibility"
    for name, order, token, suffix, status in [
        ("partitionCannotScrapeMetrics",130000,"readerToken","?limit=bad",403),
        ("outboxCannotScrapeMetrics",131000,"globalReaderToken","",403),
        ("metricsRejectQueryOverride",132000,"metricsToken","?limit=1000",400),
    ]:
        writer(name,order,"GET","{{baseUrl}}/metrics"+suffix,auth=capacity_auth(token))
        statuses[name]=status
    writer("missingMetricsBearer",133000,"GET","{{baseUrl}}/metrics",auth={"type":"noauth"})
    statuses["missingMetricsBearer"]=401
    shared_base = "{{baseUrl}}/v1/user-rates/namespaces/{{namespace}}"
    shared_body = {"start_interval_us":"2000", "reason":"maintenance"}
    for index, (scope, suffix) in enumerate([
        ("Namespace", "/users/{{effectiveUser}}"),
        ("Tenant", "/tenants/{{tenant}}/users/{{effectiveUser}}"),
        ("Provider", "/tenants/{{tenant}}/providers/{{provider}}/users/{{effectiveUser}}")
    ]):
        url = shared_base + suffix
        for name, offset, method, body, token, status in [
            ("repeat"+scope+"UserRate",0,"PUT",shared_body,"userRateOperatorToken",200),
            ("reinspect"+scope+"UserRate",100,"GET",None,"userRateReaderToken",200),
            ("readerCannotSet"+scope+"UserRate",200,"PUT",shared_body,"userRateReaderToken",403),
            ("partitionCannotSet"+scope+"UserRate",300,"PUT",shared_body,"bearerToken",403),
            ("globalCannotSet"+scope+"UserRate",400,"PUT",shared_body,"globalReaderToken",403),
            ("writerCannotInspect"+scope+"UserRate",500,"GET",None,"userRateOperatorToken",403),
            ("spoof"+scope+"UserRateActor",600,"PUT",dict(shared_body,actor="spoofed"),"userRateOperatorToken",400),
            ("invalid"+scope+"UserRateInterval",700,"PUT",dict(shared_body,start_interval_us="01"),"userRateOperatorToken",400),
        ]:
            writer(name,146000+index*1000+offset,method,url,body,auth={"type":"bearer","credentials":[{"key":"token","value":"{{"+token+"}}"}]})
            statuses[name]=status
            if status == 200: names[name] = "RatePolicy" if method == "GET" else "RateOutcome"
        for method in ["GET","PUT"]:
            name = "missing"+scope+"UserRate"+method
            token = "userRateReaderToken" if method == "GET" else "userRateOperatorToken"
            writer(name,150000+index*1000+(0 if method == "GET" else 100),method,url.replace("{{effectiveUser}}","missing"),None if method == "GET" else shared_body,auth={"type":"bearer","credentials":[{"key":"token","value":"{{"+token+"}}"}]})
            statuses[name]=404
        name="forbidden"+scope+"UserRate"
        writer(name,154000+index*100,"GET",url.replace("{{effectiveUser}}","forbidden"),auth={"type":"bearer","credentials":[{"key":"token","value":"{{userRateReaderToken}}"}]})
        statuses[name]=403
    for name, order, body, auth, status in [
        ("oversizedNamespaceUserRate",155000,dict(shared_body,reason="x"*5000),{"type":"bearer","credentials":[{"key":"token","value":"{{userRateOperatorToken}}"}]},413),
        ("deniedOversizedNamespaceUserRate",155100,dict(shared_body,reason="x"*5000),{"type":"bearer","credentials":[{"key":"token","value":"{{userRateReaderToken}}"}]},403),
        ("missingBearerNamespaceUserRate",155200,dict(shared_body,reason="x"*5000),{"type":"noauth"},401),
        ("unsupportedMediaNamespaceUserRate",155300,None,{"type":"bearer","credentials":[{"key":"token","value":"{{userRateOperatorToken}}"}]},415),
    ]:
        writer(name,order,"PUT",shared_base+"/users/{{effectiveUser}}",body,auth=auth)
        statuses[name]=status
    code = "const definitions = " + json.dumps(schema(spec["components"]["schemas"]), indent=2) + ";\n"
    code += "const contracts = " + encode(names) + ";\nconst statuses = " + encode(statuses) + ";\n"
    code += '''const expected = statuses[pm.info.requestName] || 200;
pm.test("contract status", () => pm.response.to.have.status(expected));
const textSuccess=expected === 200 && contracts[pm.info.requestName] === "PrometheusText";
pm.test("response is non-cacheable with documented content type", () => {
  pm.expect(pm.response.headers.get("Cache-Control")).to.eql("no-store");
  pm.expect(pm.response.headers.get("Content-Type")).to.include(textSuccess ? "text/plain; version=0.0.4" : "application/json");
});
pm.test("response conforms to OpenAPI schema", () => {
  if (textSuccess) {
    pm.expect(pm.response.text()).to.be.a("string");
    pm.expect(pm.response.text().endsWith("\\n")).to.eql(true);
    return;
  }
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
if (pm.info.requestName === "inspectEmptyQueueDispatch") pm.test("empty queue has a documented null head", () => {
  pm.expect(pm.response.json().queue.head).to.eql(null);
  pm.expect(pm.response.json().queue.pending_count).to.eql("0");
  pm.expect(pm.response.json().blockers).to.include("empty");
});
const lifecycleOutcomes = {cancelJob: "cancelled", expireJob: "expired", repeatCancellation: "already_cancelled", repeatExpiry: "already_expired"};
if (lifecycleOutcomes[pm.info.requestName]) pm.test("terminal outcome and stable delivery identity", () => {
  const body = pm.response.json();
  pm.expect(body.outcome).to.eql(lifecycleOutcomes[pm.info.requestName]);
  const key = ["cancelJob", "repeatCancellation"].includes(pm.info.requestName) ? "cancelDelivery" : "expiryDelivery";
  if (pm.info.requestName.startsWith("repeat")) pm.expect(body.delivery_id).to.eql(pm.collectionVariables.get(key));
  else pm.collectionVariables.set(key, body.delivery_id);
  pm.expect(body.transition_version).to.eql(key === "cancelDelivery" ? "4" : "1");
});
if (["listUnpublishedDeliveries", "secondOutboxPage"].includes(pm.info.requestName)) pm.test("global continuation preserves timestamp ties and microseconds", () => {
  const body = pm.response.json();
  const id = pm.info.requestName === "listUnpublishedDeliveries" ? "synthetic-delivery-1" : "synthetic-delivery-3";
  pm.expect(body.deliveries).to.have.lengthOf(1);
  pm.expect(body.deliveries[0].id).to.eql(id);
  pm.expect(body.next_after).to.eql({created_at: "1969-12-31T23:59:59.999999Z", delivery_id: id});
  pm.collectionVariables.set("outboxCreatedAt", encodeURIComponent(body.next_after.created_at));
  pm.collectionVariables.set("outboxDeliveryId", encodeURIComponent(body.next_after.delivery_id));
});
if (["remainingOutboxPage", "emptyOutboxPage"].includes(pm.info.requestName)) pm.test("short and empty global pages close continuation", () => {
  pm.expect(pm.response.json().deliveries).to.have.lengthOf(pm.info.requestName === "remainingOutboxPage" ? 2 : 0);
  pm.expect(pm.response.json().next_after).to.eql(null);
});
if (["inspectOutboxHealth", "completeOutboxHealth"].includes(pm.info.requestName)) pm.test("outbox health states sample completeness explicitly", () => {
  const h = pm.response.json();
  const complete = pm.info.requestName === "completeOutboxHealth";
  pm.expect(h.complete).to.eql(complete);
  pm.expect(h.sampled_count).to.eql(complete ? 4 : 1);
  pm.expect(h.ready_to_claim).to.eql(complete ? 2 : 0);
  pm.expect(h.claimed).to.eql(1);
  pm.expect(h.generation_exhausted).to.eql(complete ? 1 : 0);
  pm.expect(h.oldest_created_at).to.eql("1969-12-31T23:59:59.999999Z");
});
if (["checkPartitionConsistency", "checkQueueConsistency"].includes(pm.info.requestName)) pm.test("bounded checks detect stored drift", () => {
  const r = pm.response.json();
  pm.expect(r.stored_pending).to.eql("3");
  pm.expect(r.observed_pending).to.eql(2);
  pm.expect(r.complete).to.eql(true);
  pm.expect(r.pending_matches).to.eql(false);
  pm.expect(r.is_consistent).to.eql(false);
  if (pm.info.requestName === "checkQueueConsistency") pm.expect(r.head_matches).to.eql(false);
});
if (["incompletePartitionCheck", "incompleteQueueCheck"].includes(pm.info.requestName)) pm.test("incomplete checks cannot verify exact counts", () => {
  const r = pm.response.json();
  pm.expect(r.limit).to.eql(1);
  pm.expect(r.observed_pending).to.eql(2);
  pm.expect(r.complete).to.eql(false);
  pm.expect(r.pending_matches).to.eql(null);
  pm.expect(r.is_consistent).to.eql(false);
});
if (["incompletePartitionRepair", "incompleteQueueRepair"].includes(pm.info.requestName)) pm.test("incomplete repair is explicitly refused", () => pm.expect(pm.response.json().error.code).to.eql("incomplete"));
if (["repairQueue", "repairPartitionCounters"].includes(pm.info.requestName)) pm.test("repair reports recounted previous and corrected values", () => {
  const r = pm.response.json();
  pm.expect(r.outcome).to.eql("repaired");
  pm.expect(r.previous.pending).to.eql("3");
  pm.expect(r.corrected.pending).to.eql("2");
  if (pm.info.requestName === "repairQueue") { pm.expect(r.previous.head).to.eql("2"); pm.expect(r.corrected.head).to.eql("1"); }
});
if (["recheckPartition", "recheckQueue"].includes(pm.info.requestName)) pm.test("recheck verifies the corrected scope", () => {
  pm.expect(pm.response.json().complete).to.eql(true);
  pm.expect(pm.response.json().pending_matches).to.eql(true);
  pm.expect(pm.response.json().is_consistent).to.eql(true);
});
if (["repeatPartitionRepair", "repeatQueueRepair"].includes(pm.info.requestName)) pm.test("repeat repair is a no-op", () => pm.expect(pm.response.json()).to.eql({outcome:"already_correct",previous:null,corrected:null}));
if (expected === 401) pm.test("Bearer challenge", () => pm.expect(pm.response.headers.get("WWW-Authenticate")).to.eql("Bearer"));
pm.test("no payloads or mutation tokens", () => {
  const forbidden = ["payload", "payload_bytes", "lease_token", "coordinator_token", "claim_generation", "claim_owner", "bearerToken"];
  function inspect(value) {
    if (!value || typeof value !== "object") return;
    Object.keys(value).forEach(key => {
      pm.expect(forbidden).not.to.include(key);
      inspect(value[key]);
    });
  }
  if (textSuccess) {
    forbidden.forEach(name => pm.expect(pm.response.text()).not.to.include(name));
  } else inspect(pm.response.json());
});
'''
    code += r'''if (["checkGlobalCapacity", "incompleteCapacityCheck", "recheckCapacity"].includes(pm.info.requestName)) pm.test("global counter observation is explicitly bounded", () => {
  const b=pm.response.json();
  pm.expect(b.complete).to.eql(pm.info.requestName !== "incompleteCapacityCheck");
  pm.expect(b.is_consistent).to.eql(pm.info.requestName === "recheckCapacity");
  pm.expect(b.pending_matches).to.eql(pm.info.requestName === "incompleteCapacityCheck" ? null : pm.info.requestName === "recheckCapacity");
  pm.expect(b.observed_pending).to.eql(2);
});
if (pm.info.requestName === "repairGlobalCapacity") pm.test("global repair recounts and reports actual correction", () => {
  pm.expect(pm.response.json()).to.eql({outcome:"repaired", previous:"3", corrected:"2"});
});
if (pm.info.requestName === "repeatCapacityRepair") pm.test("global repair repeat adds no correction", () => {
  pm.expect(pm.response.json()).to.eql({outcome:"already_correct",previous:null,corrected:null});
});
'''
    code += r'''if (["inspectPartitionEligibility","partialPartitionEligibility"].includes(pm.info.requestName)) pm.test("held active prefix has blockers and no eligible age", () => {
  const b=pm.response.json();
  const partial=pm.info.requestName === "partialPartitionEligibility";
  pm.expect(b.complete).to.eql(!partial);
  pm.expect(b.sampled_count).to.eql(1);
  pm.expect(b.eligible_count).to.eql(partial ? 1 : 0);
  if (partial) {
    pm.expect(b.oldest_eligible_ready_at).to.be.a("string");
    pm.expect(b.oldest_eligible_ready_age_us).to.match(/^[0-9]+$/);
    pm.expect(b.blockers).to.eql([]);
  } else {
    pm.expect(b.oldest_eligible_ready_at).to.eql(null);
    pm.expect(b.oldest_eligible_ready_age_us).to.eql(null);
    pm.expect(b.blockers).to.deep.include({blocker:"queue_held",count:1});
  }
});
'''
    code += r'''if (textSuccess) pm.test("metrics preserve partial samples and fixed labels", () => {
  const lines=pm.response.text().trim().split("\n");
  const types=new Set(), helps=new Set(), samples={};
  lines.forEach(line => {
    if (line.startsWith("# HELP ")) {const name=line.split(" ")[2];pm.expect(helps.has(name)).to.eql(false);helps.add(name);return;}
    if (line.startsWith("# TYPE ")) {const name=line.split(" ")[2];pm.expect(types.has(name)).to.eql(false);types.add(name);return;}
    const space=line.lastIndexOf(" "), name=line.slice(0,space), val=line.slice(space+1);
    const family=name.split("{")[0];
    pm.expect(types.has(family)).to.eql(true);pm.expect(helps.has(family)).to.eql(true);
    pm.expect(Number.isFinite(Number(val))).to.eql(true);pm.expect(Object.prototype.hasOwnProperty.call(samples,name)).to.eql(false);
    samples[name]=val;
  });
  pm.expect(samples['wdrr_partition_leased_jobs{target="provider_a"}']).to.eql("0");
  pm.expect(samples['wdrr_eligibility_sample_complete{target="provider_a"}']).to.eql("1");
  pm.expect(samples['wdrr_eligibility_eligible_queues{target="provider_a"}']).to.eql("0");
  pm.expect(samples['wdrr_eligibility_blocked_queues{target="provider_a",reason="queue_held"}']).to.eql("1");
  pm.expect(samples.wdrr_outbox_sample_complete).to.eql("0");
  pm.expect(samples.wdrr_outbox_claimed_deliveries).to.eql("1");
  pm.expect(samples.wdrr_outbox_ready_deliveries).to.eql("0");
  pm.expect(samples['wdrr_recovery_observed_transitions_total{category="handoff"}']).to.eql("0");
  pm.expect(pm.response.text()).not.to.include('target="user"');
});
'''
    code += r'''if (/^(inspect|set|repeat|reinspect)(Namespace|Tenant|Provider)UserRate$/.test(pm.info.requestName)) pm.test("shared policy flow retains anchor and expected desired state", () => {
  const name=pm.info.requestName, body=pm.response.json();
  const initial=name.startsWith("inspect"), repeat=name.startsWith("repeat");
  const p=body.policy || body;
  pm.expect(p.start_interval_us).to.eql(initial ? "1000" : "2000");
  pm.expect(p.version).to.eql(initial ? "1" : "2");
  pm.expect(p.last_authorized_start_at).to.eql("2020-01-01T00:00:00Z");
  if (body.policy) pm.expect(body.outcome).to.eql(repeat ? "already_in_requested_state" : "changed");
});
'''
    variables = [{"key": k, "value": v} for k, v in {"userRateReaderToken":"", "userRateOperatorToken":"", "metricsToken":"", "capacityReaderToken":"", "capacityOperatorToken":"", "baseUrl": "http://127.0.0.1:3000", "bearerToken": "", "readerToken": "", "globalReaderToken": "", "outboxPagesToken": "", "outboxHealthToken": "", "outboxCreatedAt": "", "outboxDeliveryId": "", "namespace": "sample", "tenant": "tenant", "provider": "provider", "effectiveUser": "user", "jobId": "sample-job", "deliveryCursor": "", "retryTransitionVersion": "", "wokenReadyAt": ""}.items()]
    lines = ["$kind: collection", "description: Local PostgreSQL fixture contract checks derived from openapi.json. Supply synthetic fixture tokens at runtime.", "variables: " + encode(variables), 'auth: {type: bearer, credentials: [{key: token, value: "{{bearerToken}}"}]}', "scripts:", "  - type: http:afterResponse", "    language: text/javascript", "    code: |"]
    lines += ["      " + line for line in code.splitlines()]
    (destination / ".resources/definition.yaml").write_text("\n".join(lines) + "\n")

def owned_files(root):
    paths = list(root.glob("*.request.yaml"))
    definition = root / ".resources/definition.yaml"
    if definition.exists():
        paths.append(definition)
    return {str(path.relative_to(root)): path.read_bytes() for path in paths}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail if generated requests or metadata are stale; do not modify them")
    args = parser.parse_args()
    if not args.check:
        generate(DEST)
        return
    with tempfile.TemporaryDirectory(prefix="wdrr-postman-") as temporary:
        destination = Path(temporary)
        generate(destination)
        expected, actual = owned_files(destination), owned_files(DEST)
        changed = sorted(name for name in expected.keys() | actual.keys() if expected.get(name) != actual.get(name))
        if changed:
            raise SystemExit("Generated collection is stale: " + ", ".join(changed) +
                             "\nRun python3 scripts/generate-management-collection.py")

if __name__ == "__main__":
    main()
