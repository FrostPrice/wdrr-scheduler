#!/usr/bin/env python3
"""Exercise the actual application example, optionally against disposable stores."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]


class Failure(Exception):
    pass


def command(args, *, env=None, timeout=30, success=True):
    result = subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True, timeout=timeout)
    if (result.returncode == 0) != success:
        raise Failure("command did not return its expected success/refusal")
    return result.stdout + result.stderr


def check(condition, message):
    if not condition:
        raise Failure(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker", action="store_true", help="run the real two-store CLI and SIGTERM workflow")
    args = parser.parse_args()
    command(["cargo", "build", "-p", "wdrr-scheduler-runtime", "--example", "audit_reporting"], timeout=300)
    metadata = json.loads(command(["cargo", "metadata", "--no-deps", "--format-version", "1"]))
    binary = str(Path(metadata["target_directory"]) / "debug/examples/audit_reporting")
    env = {key: value for key, value in os.environ.items() if not key.startswith(("WDRR_REPORTING_", "WDRR_AUDIT_", "WDRR_SOURCE_"))}
    help_text = command([binary, "--help"], env=env)
    check(all(mode in help_text for mode in ["migrate-source", "init-sink", "configure", "once", "run"]), "help omitted a command")
    command([binary, "unknown"], env=env, success=False)
    command([binary, "run"], env=env, success=False)
    env.update({
        "WDRR_REPORTING_POOL_CONNECTIONS": "2",
        "WDRR_REPORTING_CONNECT_TIMEOUT_MS": "3000",
        "WDRR_REPORTING_DB_TIMEOUT_MS": "10000",
        "WDRR_AUDIT_SOURCE_ID": "synthetic-source",
        "WDRR_AUDIT_DESTINATION_ID": "synthetic-reporting",
        "WDRR_REPORTING_ACTOR": "synthetic-operator",
        "WDRR_REPORTING_REASON": "synthetic-enable",
        "WDRR_REPORTING_BACKFILL_LIMIT": "2",
        "WDRR_REPORTING_RECORD_BYTES": "65536",
        "WDRR_REPORTING_LEASE_MS": "10000",
        "WDRR_REPORTING_OPERATION_TIMEOUT_MS": "2000",
        "WDRR_REPORTING_BUSY_MS": "10",
        "WDRR_REPORTING_IDLE_MS": "20",
        "WDRR_REPORTING_RETRY_MS": "30",
    })
    invalid = env | {"WDRR_SOURCE_DATABASE_URL": "synthetic-private-url", "WDRR_REPORTING_DATABASE_URL": "synthetic-private-url"}
    output = command([binary, "once"], env=invalid, success=False)
    check("synthetic-private-url" not in output, "refusal exposed configuration")
    for key, value, refusal in [
        ("WDRR_REPORTING_POOL_CONNECTIONS", "0", "database limits must be positive"),
        ("WDRR_REPORTING_DB_TIMEOUT_MS", "0", "database limits must be positive"),
        ("WDRR_REPORTING_BUSY_MS", "0", "durations must be positive"),
        ("WDRR_REPORTING_BACKFILL_LIMIT", "0", "invalid backfill limit"),
        ("WDRR_REPORTING_RECORD_BYTES", "1048577", "invalid record byte limit"),
        ("WDRR_REPORTING_OPERATION_TIMEOUT_MS", "10000", "invalid reporting timing settings"),
    ]:
        refusal_output = command([binary, "once"], env=invalid | {key: value}, success=False)
        check(refusal in refusal_output, f"{key} did not produce its specific refusal")
    print("reporting CLI guard checks passed", flush=True)
    if not args.docker:
        return
    names = []
    running = None
    output = ""

    def sql(name, statement):
        return command(["docker", "exec", name, "psql", "-U", "postgres", "-d", "synthetic", "-v", "ON_ERROR_STOP=1", "-At", "-c", statement]).strip()

    def wait_for(predicate, message, seconds=30):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.1)
        raise Failure(message)

    try:
        suffix = uuid.uuid4().hex[:12]
        for role in ["source", "sink"]:
            name = f"wdrr-reporting-{role}-{suffix}"
            names.append(name)
            command(["docker", "run", "--detach", "--rm", "--name", name,
                     "--publish", "127.0.0.1::5432", "--env", "POSTGRES_DB=synthetic",
                     "--env", "POSTGRES_PASSWORD=synthetic-fixture-only", "postgres:17-alpine"])
            # The initialization server is socket-only; wait for final TCP readiness.
            wait_for(lambda: subprocess.run(["docker", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "synthetic"], capture_output=True, timeout=5).returncode == 0, "disposable database not ready")
            port = command(["docker", "port", name, "5432/tcp"]).strip().rsplit(":", 1)[1]
            env["WDRR_SOURCE_DATABASE_URL" if role == "source" else "WDRR_REPORTING_DATABASE_URL"] = f"postgres://postgres:synthetic-fixture-only@127.0.0.1:{port}/synthetic"
        source, sink = names
        output += command([binary, "migrate-source"], env=env)
        output += command([binary, "migrate-source"], env=env)
        output += command([binary, "init-sink"], env=env)
        output += command([binary, "init-sink"], env=env)
        output += command([binary, "configure"], env=env)
        output += command([binary, "configure"], env=env)
        check(sql(source, "SELECT count(*) FROM scheduler_audit WHERE action='audit-reporting-configured' AND actor='synthetic-operator' AND reason='synthetic-enable'") == "1", "binding repeat changed audit")
        output += command([binary, "once"], env=env)
        check(sql(source, "SELECT count(*) FROM scheduler_audit_reporting_deliveries WHERE published_at IS NOT NULL") == "1", "one-step source receipt absent")
        check(sql(sink, "SELECT count(*) FROM application_audit_records") == "1", "one-step durable sink record absent")
        idle = command([binary, "once"], env=env)
        check("not a drain proof" in idle, "idle output claimed completion")
        output += idle
        sql(source, "INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','operator','synthetic-continuous')")
        running = subprocess.Popen([binary, "run"], cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        wait_for(lambda: sql(source, "SELECT count(*) FROM scheduler_audit_reporting_deliveries WHERE published_at IS NOT NULL") == "2", "continuous runner did not acknowledge")
        check(sql(sink, "SELECT count(*) FROM application_audit_records") == "2", "continuous sink acceptance absent")
        running.send_signal(signal.SIGTERM)
        stdout, stderr = running.communicate(timeout=10)
        check(running.returncode == 0, "SIGTERM did not drain successfully")
        output += stdout + stderr
        running = None
        conflict_output = command([binary, "configure"], env=env | {"WDRR_AUDIT_SOURCE_ID": "other-source"}, success=False)
        check("source binding conflicts" in conflict_output, "binding conflict category absent")
        output += conflict_output
        check(sql(source, "SELECT count(*) FROM scheduler_audit") == "2", "binding conflict added audit")
        audit_id = sql(source, "INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','operator','synthetic-conflict') RETURNING audit_id").splitlines()[0]
        check(audit_id.isdecimal(), "invalid synthetic audit ID")
        sql(sink, f"INSERT INTO application_audit_records VALUES('synthetic-source',{audit_id},1,0,convert_to('{{}}','UTF8'))")
        conflict_output = command([binary, "run"], env=env, success=False)
        check("reporting sink refused conflicting immutable data" in conflict_output, "immutable conflict category absent")
        output += conflict_output
        check(sql(source, f"SELECT generation::text || ':' || (published_at IS NULL)::text FROM scheduler_audit_reporting_deliveries WHERE audit_id={audit_id}") == "1:true", "conflict was acknowledged or repeatedly claimed")
        check(sql(sink, f"SELECT convert_from(body,'UTF8') FROM application_audit_records WHERE audit_id={audit_id}") == "{}", "conflicting record overwritten")
        for private in [env["WDRR_SOURCE_DATABASE_URL"], env["WDRR_REPORTING_DATABASE_URL"], "synthetic-fixture-only", "synthetic-operator", "synthetic-enable"]:
            check(private not in output, "application output exposed protected configuration or audit data")
        print("reporting two-store CLI, replay-safe setup, binding, delivery, SIGTERM and conflict checks passed", flush=True)
    finally:
        cleanup_failed = False
        if running is not None and running.poll() is None:
            try:
                running.terminate()
                try:
                    running.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    running.kill()
                    running.communicate(timeout=5)
            except (subprocess.SubprocessError, OSError):
                cleanup_failed = True
        for name in reversed(names):
            try:
                removed = subprocess.run(["docker", "rm", "--force", name], capture_output=True, text=True, timeout=30)
                if removed.returncode != 0 and "No such container" not in removed.stderr:
                    cleanup_failed = True
            except (subprocess.SubprocessError, OSError):
                cleanup_failed = True
        if cleanup_failed:
            raise Failure("owned reporting process/container cleanup could not be confirmed")


if __name__ == "__main__":
    try:
        main()
    except Failure as error:
        print(f"audit reporting validation failed: {error}", file=sys.stderr)
        sys.exit(1)
    except (subprocess.SubprocessError, OSError, ValueError, KeyError):
        # Do not echo process arguments, credentials, SQL output or audit bodies.
        print("audit reporting validation failed", file=sys.stderr)
        sys.exit(1)
