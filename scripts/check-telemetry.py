#!/usr/bin/env python3
"""Check telemetry assets; optionally run finite stdout or real Docker pipeline drills."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "examples" / "telemetry"
COMPOSE = ASSETS / "compose.yaml"
COUNT = "wdrr_runtime_span_duration_seconds_count"
OPERATIONS = {"partition_dispatch", "worker_execute", "handler", "recovery_cycle", "outbox_dispatch", "retention_pass"}


def run(arguments, *, env=None, input_text=None, timeout=300):
    result = subprocess.run(arguments, cwd=ROOT, env=env, input=input_text, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"command failed: {arguments[0]}\n{result.stderr[-4000:]}\n{result.stdout[-2000:]}")
    return result.stdout


def dashboards():
    return [json.loads(path.read_text()) for path in sorted((ASSETS / "grafana" / "dashboards").glob("*.json"))]


def check_assets():
    config = json.loads(run(["docker", "compose", "-f", str(COMPOSE), "config", "--format", "json"]))
    assert set(config["services"]) == {"collector", "prometheus", "grafana"}
    for name, service in config["services"].items():
        assert not service["image"].endswith(":latest"), name
        for port in service.get("ports", []):
            assert port["host_ip"] == "127.0.0.1", (name, port)
        for volume in service.get("volumes", []):
            assert volume["read_only"] and Path(volume["source"]).exists(), name
    source = (ROOT / "crates/wdrr-scheduler-management/src/metrics/mod.rs").read_text()
    names = set(re.findall(r'"(wdrr_[a-z_]+)"', source))
    names |= {"wdrr_runtime_span_duration_seconds_" + ending for ending in ["bucket", "count", "sum"]}
    seen_uids = set()
    queries = 0
    for dashboard in dashboards():
        assert dashboard["uid"] not in seen_uids
        seen_uids.add(dashboard["uid"])
        ids = [panel["id"] for panel in dashboard["panels"]]
        assert len(set(ids)) == len(ids)
        for panel in dashboard["panels"]:
            assert "thresholds" not in panel.get("fieldConfig", {}).get("defaults", {})
            assert "alert" not in panel
            for target in panel.get("targets", []):
                expr = target["expr"]
                assert set(re.findall(r'\bwdrr_[a-z_]+', expr)) <= names, expr
                assert not re.search(r'\b(job_id|effective_user|tenant|lease_token)\b', expr), expr
                queries += 1
    assert seen_uids == {"wdrr-runtime", "wdrr-management"}
    assert queries >= 18
    print(f"Telemetry assets: two dashboards, {queries} bounded-contract queries, pinned images and loopback ports")


def child_environment():
    # Fixture isolation: do not forward ambient OTLP credentials/targets or SDK flags.
    return {key: value for key, value in os.environ.items() if not key.startswith("OTEL_")}


def example_binary():
    run(["cargo", "build", "--locked", "-p", "wdrr-scheduler-runtime", "--features", "telemetry",
         "--example", "runtime_telemetry"])
    metadata = json.loads(run(["cargo", "metadata", "--format-version", "1", "--no-deps"]))
    return str(Path(metadata["target_directory"]) / "debug/examples/runtime_telemetry")


def check_stdout(binary):
    text = run([binary, "--stdout"], env=child_environment(), timeout=30)
    assert len(re.findall(r'Name\s*:\s*wdrr\.partition\.dispatch\b', text)) == 3
    assert "wdrr.runtime.span.duration" in text and "Type         : Histogram" in text
    counts = re.findall(r'Count\s*:\s*(\d+)', text)
    assert counts and set(counts) == {"3"}, counts
    assert "operation: partition_dispatch" in text
    assert not any(private in text for private in ["demo-token", "demo-worker", "demo-owner", "private-"])
    assert "no jobs claimed or provider calls made" in text
    print("Stdout exporter: three actual dispatch traces and cumulative histogram count 3; no input identities")


def get(url, *, as_json=True):
    # Every endpoint is a loopback address discovered from this fixture's project.
    assert urllib.parse.urlsplit(url).hostname == "127.0.0.1"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=3) as response:
        data = response.read().decode()
    return json.loads(data) if as_json else data


def wait_for(description, function, *, timeout=45):
    until = time.monotonic() + timeout
    last = None
    while time.monotonic() < until:
        try:
            value = function()
            if value:
                return value
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError, AssertionError) as error:
            last = type(error).__name__
        time.sleep(0.25)
    raise RuntimeError(f"timed out waiting for {description} ({last})")


def query(base, expression):
    result = get(base + "/api/v1/query?" + urllib.parse.urlencode({"query": expression}))
    assert result["status"] == "success", result
    return result["data"]["result"]


def check_pipeline(binary):
    project = "wdrr-telemetry-check-" + uuid.uuid4().hex[:10]
    env = child_environment()
    for name in ["OTLP", "COLLECTOR", "PROMETHEUS", "GRAFANA"]:
        env[f"WDRR_DEMO_{name}_PORT"] = "0"
    compose = ["docker", "compose", "-p", project, "-f", str(COMPOSE)]

    def command(*arguments, **kwargs):
        return run(compose + list(arguments), env=env, **kwargs)

    def address(service, port):
        mapped = command("port", service, str(port)).strip()
        host, number = mapped.rsplit(":", 1)
        assert host == "127.0.0.1", mapped
        return "http://127.0.0.1:" + str(int(number))

    # Keep the port reserved without listening: export cannot reach another app.
    with socket.socket() as closed:
        closed.bind(("127.0.0.1", 0))
        endpoint = "http://127.0.0.1:" + str(closed.getsockname()[1])
        failure = subprocess.run([binary, "--otlp", endpoint], cwd=ROOT, env=env,
                                 capture_output=True, text=True, timeout=30)
        assert failure.returncode != 0 and "telemetry flush or shutdown failed" in failure.stderr, failure
    print("Unavailable exporter: sanitized failure after application-owned teardown", flush=True)
    try:
        command("up", "--detach", timeout=300)
        print("Disposable telemetry stack started: " + project, flush=True)
        collector = address("collector", 8889)
        prometheus = address("prometheus", 9090)
        grafana = address("grafana", 3000)
        otlp = address("collector", 4318)
        wait_for("Collector exporter", lambda: get(collector + "/metrics", as_json=False) is not None)
        wait_for("Prometheus readiness", lambda: get(prometheus + "/-/ready", as_json=False))
        wait_for("Grafana health", lambda: get(grafana + "/api/health").get("database") == "ok", timeout=120)
        command("exec", "-T", "collector", "/otelcol-contrib", "validate", "--config=/etc/otelcol-contrib/config.yaml", timeout=30)
        command("exec", "-T", "prometheus", "promtool", "check", "config", "/etc/prometheus/prometheus.yml", timeout=30)
        run([binary, "--otlp", otlp], env=env, timeout=30)

        def count_is_three():
            values = query(prometheus, COUNT)
            if len(values) != 1 or float(values[0]["value"][1]) != 3:
                return None
            return values

        values = wait_for("OTLP cumulative histogram count 3 in Prometheus", count_is_three)
        labels = values[0]["metric"]
        assert labels["operation"] == "partition_dispatch"
        assert labels["service_name"] == "wdrr-scheduler-demo"
        assert labels["service_instance_id"] == "example-instance"
        assert labels["deployment_environment_name"] == "example"
        assert labels["exported_job"] == "wdrr-scheduler-demo"
        assert labels["exported_instance"] == "example-instance"
        assert set(labels) <= {"__name__", "job", "instance", "exported_job", "exported_instance", "operation", "service_name", "service_instance_id",
                               "deployment_environment_name", "otel_scope_name", "otel_scope_version", "otel_scope_schema_url"}, labels
        buckets = query(prometheus, "wdrr_runtime_span_duration_seconds_bucket")
        assert {float(point["metric"]["le"]) for point in buckets} == {0.001, 0.01, 0.1, 1.0, math.inf}
        ordered = sorted((float(point["metric"]["le"]), float(point["value"][1])) for point in buckets)
        assert len(ordered) == 5 and ordered[-1][1] == 3
        assert all(left[1] <= right[1] for left, right in zip(ordered, ordered[1:]))
        assert all(math.isfinite(float(point["value"][1])) for point in buckets)
        raw = get(collector + "/metrics", as_json=False)
        command("exec", "-T", "prometheus", "promtool", "check", "metrics", input_text=raw, timeout=30)
        queries = 0
        for dashboard in dashboards():
            loaded = wait_for("provisioned " + dashboard["uid"],
                              lambda: get(grafana + "/api/dashboards/uid/" + dashboard["uid"]))
            assert loaded["dashboard"]["uid"] == dashboard["uid"]
            assert loaded["meta"]["provisioned"]
            for panel in dashboard["panels"]:
                for target in panel.get("targets", []):
                    expression = target["expr"].replace("$runtime_instance", ".*").replace("$__rate_interval", "1m")
                    query(prometheus, expression)
                    queries += 1
        proxy = grafana + "/api/datasources/proxy/uid/wdrr-prometheus/api/v1/query?" + urllib.parse.urlencode({"query": COUNT})
        from_grafana = get(proxy)
        assert from_grafana["status"] == "success" and float(from_grafana["data"]["result"][0]["value"][1]) == 3
        logs = wait_for("three exported dispatch traces", lambda: trace_logs(command))
        assert not any(private in logs for private in ["demo-token", "demo-worker", "demo-owner", "private-"])
        print(f"OTLP → Collector → Prometheus → Grafana: count 3, exact buckets/resources, three traces, two provisioned dashboards and {queries} valid queries")
    except BaseException:
        try:
            print(command("logs", "--no-color", "--tail", "25")[-6000:])
        except (RuntimeError, subprocess.SubprocessError):
            pass
        raise
    finally:
        # Unique project created above; remove only its disposable containers/data.
        command("down", "--volumes", "--remove-orphans", timeout=60)


def trace_logs(command):
    logs = command("logs", "--no-color", "collector")
    return logs if len(re.findall(r'Name\s*:\s*wdrr\.partition\.dispatch\b', logs)) == 3 else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stdout", action="store_true", help="build and validate the real stdout exporter")
    parser.add_argument("--docker", action="store_true", help="validate real OTLP/Collector/Prometheus/Grafana integration")
    args = parser.parse_args()
    check_assets()
    if args.stdout or args.docker:
        binary = example_binary()
        check_stdout(binary)
        if args.docker:
            check_pipeline(binary)


if __name__ == "__main__":
    main()
