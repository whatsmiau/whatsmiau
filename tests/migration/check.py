"""Compare the public error contract and migrate synthetic legacy devices."""

import contextlib
import json
import os
import re
import socket
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

LAB = Path(os.environ["MIGRATION_LAB_DIR"])
KEY = "whatsmiau-migration-fixture"
ENGINE = os.environ["MIGRATION_CONTAINER_ENGINE"]


def session(binary, dialect, address, action, payload=None):
    return subprocess.check_output(
        [LAB / binary, dialect, address, action], input=payload, text=True, timeout=35
    ).strip()


def redis(*args):
    subprocess.run(
        [ENGINE, "exec", os.environ["MIGRATION_REDIS_CONTAINER"], "redis-cli", *args],
        check=True, stdout=subprocess.DEVNULL, timeout=5,
    )


def request(base_url, path, method="GET", body=None, api_key=KEY):
    headers = {"Content-Type": "application/json"} if body is not None else {}
    if api_key is not None:
        headers["apikey"] = api_key
    req = urllib.request.Request(base_url + path, body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        with error:
            return error.code, error.read()


@contextlib.contextmanager
def run_core(binary, dialect, address):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    base_url = f"http://127.0.0.1:{port}"
    env = {
        "PATH": os.environ["PATH"], "PORT": port, "API_KEY": KEY,
        "DIALECT_DB": dialect, "DB_URL": address, "CALLS_ENABLED": "true",
        "REDIS_URL": os.environ["MIGRATION_REDIS_ADDR"], "NO_PROXY": "127.0.0.1",
    }
    with (LAB / f"{binary}-{dialect}.log").open("w+") as log:
        proc = subprocess.Popen([LAB / binary], cwd=LAB, env=env, stdout=log, stderr=log)
        try:
            status = 0
            for _ in range(150):
                if proc.poll() is not None:
                    break
                try:
                    status, _ = request(base_url, "/v1/instance", api_key=None)
                    if status == 401:
                        break
                except (urllib.error.URLError, TimeoutError):
                    pass
                time.sleep(0.1)
            if proc.poll() is not None or status != 401:
                log.seek(0)
                raise RuntimeError(f"{binary} failed to start:\n{log.read()}")
            yield base_url
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=10)


def error_cases():
    paths = json.loads(Path("docs/swagger.json").read_text())["paths"]
    for path, operations in paths.items():
        # The root asks WhatsApp for its current version. Only exercise application routes.
        if not path.startswith("/v1/") or path.startswith("/v1/swagger."):
            continue
        route = re.sub(r"\{[^}]+\}", "compat-missing", path)
        for method in operations:
            if method.upper() not in {"GET", "POST", "PUT", "PATCH", "DELETE"}:
                continue
            yield method.upper(), route, None, None
            if method.upper() == "GET":
                yield method.upper(), route, None, KEY
            else:
                yield method.upper(), route, b"{", KEY
                yield method.upper(), route, b"{}", KEY


def capture_responses(url):
    return [request(url, path, method, body, key) for method, path, body, key in error_cases()]


def check_errors():
    old_db = f"file:{LAB / 'old-http.db'}?_foreign_keys=on"
    new_db = f"file:{LAB / 'new-http.db'}?_foreign_keys=on"
    with run_core("legacy-core", "sqlite3", old_db) as url:
        legacy = capture_responses(url)
    with run_core("core", "sqlite3", new_db) as url:
        candidate = capture_responses(url)
    checked = 0
    for case, expected, observed in zip(error_cases(), legacy, candidate, strict=True):
        # Successful responses can legitimately contain timestamps or generated IDs.
        if expected[0] >= 400 or observed[0] >= 400:
            assert observed == expected, f"{case[:3]}: expected {expected}, got {observed}"
            checked += 1
    assert checked, "no error contracts were exercised"
    print(f"HTTP contract: {checked} error responses match the legacy core", flush=True)


def check_migration(dialect, address):
    session("old-store", dialect, address, "seed")
    assert session("old-store", dialect, address, "schema") == "16"
    before = session("old-store", dialect, address, "snapshot")
    # Fast, deterministic socket failure. This core only uses synthetic devices.
    record = {
        "id": "compat",
        "remoteJID": json.loads(before)["device"],
        "proxyHost": "127.0.0.1",
        "proxyPort": "1",
        "proxyProtocol": "http",
        "proxyUsername": "local",
        "proxyPassword": "fixture",
    }
    redis("SET", "instance_compat", json.dumps(record))
    with run_core("core", dialect, address) as url:
        status, reply = request(url, "/v1/instance/compat/status")
        assert status == 200 and json.loads(reply)["id"] == "compat", (status, reply)
        status, _ = request(url, "/v1/instance/compat/contact", api_key=None)
        assert status == 401, status
        status, contacts = request(url, "/v1/instance/compat/contact")
        assert status == 200 and len(json.loads(contacts)) == 1, (status, contacts)
        assert json.loads(contacts)[0]["fullName"] == "Legacy contact", contacts
        case_env = dict(os.environ, TEST_BASE_URL=url, TEST_API_KEY=KEY, TEST_INSTANCE_ID="compat")
        subprocess.run(
            ["go", "test", "-count=1", "-tags=integration", "-run",
             "^(TestSaveMediaSurvivesUnrelatedUpdate|TestGroupStatusValidation)$", "./tests/integration"],
            env=case_env, check=True,
        )

    assert session("new-store", dialect, address, "schema") == "22"
    assert session("new-store", dialect, address, "snapshot") == before
    session("new-store", dialect, address, "write")
    assert session("old-store", dialect, address, "snapshot") == before
    first = session("old-store", dialect, address, "send-owner")
    session("new-store", dialect, address, "receive-peer", first)
    reply = session("new-store", dialect, address, "send-peer")
    session("old-store", dialect, address, "receive-owner", reply)
    redis("DEL", "instance_compat")
    print(f"{dialect}: migrated a legacy session and verified authenticated reads and rollback", flush=True)


check_errors()
check_migration("sqlite3", f"file:{LAB / 'legacy.db'}?_foreign_keys=on")
check_migration("postgres", os.environ["MIGRATION_POSTGRES_DSN"])
