"""End-to-end drill against a REAL uvicorn process over HTTP.

Scenarios covered (all driven through the public HTTP API, not in-process):
  1. v1/v2 reads of the same legacy row show the two different shapes.
  2. Both versions are writable during migration; storage stays v2.
  3. Decommission is refused (409) while legacy rows remain, names listed.
  4. Batched migration runs concurrently with v1/v2 writers and never
     clobbers a concurrently written new config (optimistic resource_version).
  5. The process is KILLED mid-migration; a fresh process resumes from
     SQLite state and finishes the remaining rows.
  6. Decommission then succeeds; a late v1 write is rejected (410) while
     v1 reads and v2 writes keep working.
  7. /docs and /openapi.json are served.

Usage: .venv/bin/python scripts/e2e_demo.py
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "data" / "e2e.db"
PORT = 8010
BASE = f"http://127.0.0.1:{PORT}"
VENV_PY = str(ROOT / ".venv" / "bin" / "python")

PASS = "\033[92mPASS\033[0m"
FAIL = "\033[91mFAIL\033[0m"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{PASS if ok else FAIL}] {name}" + (f" — {detail}" if detail else ""))
    if not ok:
        raise AssertionError(name)


def step(title: str) -> None:
    print("\n" + "=" * 72 + f"\n{title}\n" + "=" * 72)


def wait_healthy(timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{BASE}/healthz", timeout=1.0).status_code == 200:
                return
        except httpx.TransportError:
            time.sleep(0.2)
    raise RuntimeError("server did not become healthy")


def start_server(autostart: int) -> subprocess.Popen:
    env = dict(os.environ, DRAIN_DB_PATH=str(DB),
               MIGRATION_AUTOSTART=str(autostart),
               MIGRATION_INTERVAL="0.2", MIGRATION_BATCH_SIZE="2")
    log = open(f"/tmp/e2e-uvicorn-{autostart}.log", "w")
    proc = subprocess.Popen(
        [VENV_PY, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    wait_healthy()
    return proc


def stop_server(proc: subprocess.Popen) -> None:
    proc.send_signal(signal.SIGTERM)
    proc.wait(timeout=10)


def v1_payload(name: str, cap: int) -> dict:
    return {
        "apiVersion": "drain.platform.example.com/v1",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": {
            "nodeSelector": {"pool": "edge"},
            "maxWaitSeconds": cap,
            "drainConfig": {"gracePeriodSeconds": 30, "forceAfterGrace": False},
            "evictPVCs": True,
        },
    }


def v2_payload(name: str, cap: int) -> dict:
    return {
        "apiVersion": "drain.platform.example.com/v2",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": {
            "nodeSelector": {"pool": "gpu"},
            "drainConfig": {
                "maxWaitSeconds": cap,
                "gracePeriodSeconds": 45,
                "forceAfterGrace": False,
            },
            "evictPVCs": True,
        },
    }


def main() -> int:
    if DB.exists():
        DB.unlink()
    for suffix in ("-wal", "-shm"):
        p = Path(str(DB) + suffix)
        if p.exists():
            p.unlink()

    # Fresh seed: 6 legacy + 1 v2.
    subprocess.run([VENV_PY, "seed.py", "--reset", "--db", str(DB)],
                   cwd=ROOT, check=True, capture_output=True)

    step("1) 启动服务（后台迁移先关闭，便于手工演示分批）")
    proc = start_server(autostart=0)
    try:
        step("2) 双版本读：同一旧策略的 v1 / v2 形态")
        r1 = httpx.get(f"{BASE}/api/v1/nodedrainpolicies/drain-pool-edge").json()
        r2 = httpx.get(f"{BASE}/api/v2/nodedrainpolicies/drain-pool-edge").json()
        check("v1 读：等待上限在 spec 顶层",
              r1["spec"]["maxWaitSeconds"] == 120
              and "maxWaitSeconds" not in r1["spec"]["drainConfig"])
        check("v2 读：等待上限在 drainConfig 内（待迁行也输出 v2 形态）",
              "maxWaitSeconds" not in r2["spec"]
              and r2["spec"]["drainConfig"]["maxWaitSeconds"] == 120
              and r2["isLegacy"] is True)

        step("3) 迁移期两版都能写，落库统一 v2")
        r = httpx.post(f"{BASE}/api/v1/nodedrainpolicies",
                       json=v1_payload("written-via-v1", 222))
        check("v1 写入 201 且存储为 v2",
              r.status_code == 201
              and "maxWaitSeconds" not in r.json()["spec"]
              and r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 222
              and r.json()["isLegacy"] is False,
              f"status={r.status_code}")
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                       json=v2_payload("written-via-v2", 333))
        check("v2 写入 201", r.status_code == 201
              and r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 333)
        # v2 endpoint must reject the old top-level shape.
        bad = v2_payload("bad-shape", 1)
        bad["spec"]["maxWaitSeconds"] = 1
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies", json=bad)
        check("v2 拒绝顶层 maxWaitSeconds 旧形态", r.status_code == 422)

        step("4) 还有旧格式策略时，停用被拒绝并列出清单")
        r = httpx.post(f"{BASE}/admin/decommission/legacy")
        body = r.json()
        check("停用返回 409 且列出 6 条旧策略",
              r.status_code == 409 and body["count"] == 6
              and body["legacyPolicies"][0] == "drain-critical",
              json.dumps(body, ensure_ascii=False))
        check("闸口仍保持开启",
              httpx.get(f"{BASE}/admin/decommission/status").json()
              ["legacyWriteAllowed"] is True)

        step("5) 分批迁移 + 并发改写（资源版本乐观锁保护新配置）")
        # Start the background worker, then hammer the API while it batches.
        httpx.post(f"{BASE}/admin/migration/start", params={"batchSize": 2})
        stop_spinners = threading.Event()
        write_errors: list[str] = []

        def writer(version: str) -> None:
            i = 0
            while not stop_spinners.is_set():
                name = f"live-{version}-{i}"
                payload = (v1_payload if version == "v1" else v2_payload)(name, 400 + i)
                rr = httpx.post(f"{BASE}/api/{version}/nodedrainpolicies", json=payload)
                if rr.status_code != 201:
                    write_errors.append(f"{version} {name}: {rr.status_code} {rr.text}")
                i += 1
                time.sleep(0.01)

        threads = [threading.Thread(target=writer, args=("v1",)),
                   threading.Thread(target=writer, args=("v2",))]
        for t in threads:
            t.start()

        # Also keep re-writing a legacy row concurrently with the batches.
        def legacy_rewriter() -> None:
            cap = 900
            while not stop_spinners.is_set():
                rr = httpx.put(f"{BASE}/api/v2/nodedrainpolicies/drain-zone-a",
                               json=v2_payload("drain-zone-a", cap))
                if rr.status_code not in (200, 404):
                    write_errors.append(f"rewrite: {rr.status_code} {rr.text}")
                cap += 1
                time.sleep(0.01)
        threads.append(threading.Thread(target=legacy_rewriter))
        threads[-1].start()

        # Drive a couple of manual batches in parallel with the worker.
        time.sleep(0.4)
        rb = httpx.post(f"{BASE}/admin/migration/batch", params={"batchSize": 2})
        check("手工批次返回结构正确",
              rb.status_code == 200 and set(rb.json()) >=
              {"migrated", "conflicts", "remainingLegacy", "running"})
        time.sleep(0.6)
        stop_spinners.set()
        for t in threads:
            t.join(timeout=5)
        check("并发期间所有写入均成功", write_errors == [], str(write_errors[:3]))

        # The concurrently rewritten legacy row must keep the newest cap.
        zone = httpx.get(f"{BASE}/api/v2/nodedrainpolicies/drain-zone-a").json()
        check("并发改写的新配置未被迁移批次覆盖",
              zone["isLegacy"] is False and zone["spec"]["drainConfig"]
              ["maxWaitSeconds"] >= 900,
              f"final cap={zone['spec']['drainConfig']['maxWaitSeconds']}")

        legacy_left = httpx.get(f"{BASE}/admin/decommission/status").json()
        print(f"    当前剩余旧格式策略: {legacy_left['legacyPolicyCount']} "
              f"{legacy_left['legacyPolicies']}")

        step("6) 迁移未完成时杀掉进程，重启后续迁")
        # Pause the worker so some legacy rows survive the kill (if already
        # zero, seed a few more legacy rows to make the restart meaningful).
        httpx.post(f"{BASE}/admin/migration/pause")
        status = httpx.get(f"{BASE}/admin/decommission/status").json()
        if status["legacyPolicyCount"] == 0:
            for i in range(3):
                subprocess.run(
                    [VENV_PY, "scripts/add_legacy_policy.py",
                     f"extra-legacy-{i}", "500", "--db", str(DB)],
                    cwd=ROOT, check=True, capture_output=True)
        before = httpx.get(f"{BASE}/admin/decommission/status").json()
        check("重启前确有未迁旧策略", before["legacyPolicyCount"] > 0,
              f"{before['legacyPolicyCount']} 条")
        stop_server(proc)
        proc = None

        proc = start_server(autostart=1)  # fresh process, same DB file
        deadline = time.time() + 15
        remaining = -1
        while time.time() < deadline:
            remaining = httpx.get(f"{BASE}/admin/decommission/status").json()[
                "legacyPolicyCount"]
            if remaining == 0:
                break
            time.sleep(0.25)
        check("重启后自动续迁并清零旧格式策略", remaining == 0,
              f"remaining={remaining}")
        rows = httpx.get(f"{BASE}/api/v2/nodedrainpolicies").json()
        check("全部行存储均为 v2 形态",
              all("maxWaitSeconds" not in r["spec"]
                  and r["spec"]["drainConfig"]["maxWaitSeconds"] >= 1
                  for r in rows),
              f"{len(rows)} rows")
        check("迁移审计记录已落库",
              len(httpx.get(f"{BASE}/admin/migration/status").json()["runs"]) > 0)

        step("7) 清零后停用旧版入口")
        r = httpx.post(f"{BASE}/admin/decommission/legacy")
        check("停用成功", r.status_code == 200
              and r.json()["legacyWriteAllowed"] is False, r.text)

        step("8) 迟到的旧版写入被拒绝；v1 读 / v2 写照常")
        r = httpx.post(f"{BASE}/api/v1/nodedrainpolicies",
                       json=v1_payload("late-v1-write", 111))
        check("停用后 v1 POST 返回 410",
              r.status_code == 410
              and r.json()["error"] == "LegacyEntryDecommissioned", r.text)
        r = httpx.put(f"{BASE}/api/v1/nodedrainpolicies/drain-critical",
                      json=v1_payload("drain-critical", 111))
        check("停用后 v1 PUT 同样返回 410", r.status_code == 410)
        check("迟到写入确实未落库",
              httpx.get(f"{BASE}/api/v2/nodedrainpolicies/late-v1-write")
              .status_code == 404)
        check("v1 读仍然可用",
              httpx.get(f"{BASE}/api/v1/nodedrainpolicies/drain-critical")
              .status_code == 200)
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                       json=v2_payload("after-cutoff-v2", 555))
        check("v2 写仍然可用", r.status_code == 201
              and r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 555)

        step("9) /docs 与 OpenAPI 文档")
        check("/docs 可访问", httpx.get(f"{BASE}/docs").status_code == 200)
        spec = httpx.get(f"{BASE}/openapi.json").json()
        paths = set(spec["paths"])
        check("OpenAPI 包含 v1/v2 与 admin 路由",
              {"/api/v1/nodedrainpolicies", "/api/v2/nodedrainpolicies",
               "/admin/migration/batch", "/admin/decommission/legacy"} <= paths,
              f"{len(paths)} paths")
    finally:
        if proc is not None:
            stop_server(proc)

    step("实测汇总")
    for name, ok, detail in results:
        print(f"  [{PASS if ok else FAIL}] {name}")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
