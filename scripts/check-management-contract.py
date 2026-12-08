#!/usr/bin/env python3
"""Run the local Postman collection against an isolated PostgreSQL HTTP fixture.

Requires Cargo, Docker (or WDRR_TEST_DATABASE_URL), and Postman CLI. No cloud
results are published. Closing the fixture's stdin gracefully stops the server
and drops its database container, including when assertions fail.
"""
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]

def main():
    server = subprocess.Popen(
        ["cargo", "run", "-q", "-p", "wdrr-scheduler-management", "--example", "smoke_server"],
        cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        url = server.stdout.readline().strip()
        if not url.startswith("http://127.0.0.1:"):
            raise RuntimeError("local fixture failed to start")
        subprocess.run([
            "postman", "collection", "run", "postman/collections/partition-management",
            "--env-var", "baseUrl=" + url,
            "--env-var", "bearerToken=synthetic-operator",
            "--env-var", "readerToken=synthetic-reader",
            "--env-var", "globalReaderToken=synthetic-global-reader",
            "--env-var", "outboxPagesToken=synthetic-outbox-pages",
            "--env-var", "outboxHealthToken=synthetic-outbox-health",
            "--env-var", "capacityReaderToken=synthetic-capacity-reader",
            "--env-var", "capacityOperatorToken=synthetic-capacity-operator",
            "--env-var", "metricsToken=synthetic-metrics",
            "--env-var", "userRateReaderToken=synthetic-user-rate-reader",
            "--env-var", "userRateOperatorToken=synthetic-user-rate-operator",
            "--no-report-events",
            "--timeout", "60000",
            "--timeout-request", "10000",
        ], cwd=ROOT, check=True)
    finally:
        server.stdin.close()
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.terminate()
            server.wait(timeout=10)
    if server.returncode:
        raise RuntimeError("local fixture failed during shutdown")

if __name__ == "__main__":
    main()
