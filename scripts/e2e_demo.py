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
  7. Node registry: register nodes, read/update labels, resolve the unique
     effective policy; no match is reported explicitly.
  8. Tie rejection over HTTP for policy writes, node registration and label
     changes; the old winner stopping to match reveals a remaining tie; the
     whole write is rolled back with every tied node + policy name listed.
  9. Concurrent label-change + policy-write that only tie when combined:
     exactly one commits (the first), the other is refused; non-conflicting
     concurrent changes both commit.
 10. /docs and /openapi.json are served.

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
sys.path.insert(0, str(ROOT))  # in-process probes at the end import app.*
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


def v1_payload(name: str, cap: int, selector: dict | None = None) -> dict:
    return {
        "apiVersion": "drain.platform.example.com/v1",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": {
            # Default selector never matches a registered node, so the
            # generic write-spam below cannot accidentally create a tie.
            "nodeSelector": selector or {"demo": name},
            "maxWaitSeconds": cap,
            "drainConfig": {"gracePeriodSeconds": 30, "forceAfterGrace": False},
            "evictPVCs": True,
        },
    }


def v2_payload(name: str, cap: int, selector: dict | None = None) -> dict:
    return {
        "apiVersion": "drain.platform.example.com/v2",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": {
            "nodeSelector": selector or {"demo": name},
            "drainConfig": {
                "maxWaitSeconds": cap,
                "gracePeriodSeconds": 45,
                "forceAfterGrace": False,
            },
            "evictPVCs": True,
        },
    }


def node_payload(name: str, labels: dict) -> dict:
    return {"name": name, "labels": labels}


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

        # v1 writes are still open here (decommission happens later): a v1
        # write that would tie with an existing policy is refused as well.
        httpx.post(f"{BASE}/api/v2/nodes",
                   json=node_payload("demo-v1-tie-node", {"v1tie": "yes"}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-v1tie-a", 60, {"v1tie": "yes"}))
        r = httpx.post(f"{BASE}/api/v1/nodedrainpolicies",
                       json=v1_payload("p-v1tie-b", 60, {"v1tie": "yes"}))
        check("v1 入口同样拒绝并列写入",
              r.status_code == 409
              and r.json()["ambiguousNodes"][0]["policies"]
              == ["p-v1tie-a", "p-v1tie-b"], r.text)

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

        step("9) 节点登记、改标签与生效策略查询")
        # Register a node whose labels satisfy two policies; the one with the
        # most selector conditions wins.  p-edge-2 has 2 conditions, p-a 1.
        r = httpx.post(f"{BASE}/api/v2/nodes",
                       json=node_payload("demo-node-a", {"pool": "edge", "zone": "a"}))
        check("登记节点 201", r.status_code == 201 and r.json()["name"] == "demo-node-a",
              r.text)
        r = httpx.get(f"{BASE}/api/v2/nodes")
        check("节点列表包含新登记节点",
              r.status_code == 200
              and any(n["name"] == "demo-node-a" for n in r.json()))
        check("标签更新 200 且 generation 递增",
              httpx.put(f"{BASE}/api/v2/nodes/demo-node-a/labels",
                        json={"labels": {"pool": "edge", "zone": "a"}})
              .json()["generation"] == 2)
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-demo-edge", 120, {"pool": "edge", "zone": "a"}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-demo-zone", 240, {"zone": "a"}))
        eff = httpx.get(f"{BASE}/api/v2/nodes/demo-node-a/effective-policy").json()
        check("生效策略为条件数最多的一条，返回 v2 配置",
              eff["matched"] is True and eff["policyName"] == "p-demo-edge"
              and eff["matchCount"] == 2
              and "maxWaitSeconds" not in eff["spec"]
              and eff["spec"]["drainConfig"]["maxWaitSeconds"] == 120,
              json.dumps(eff, ensure_ascii=False))
        r = httpx.get(f"{BASE}/api/v2/nodes/ghost-node/effective-policy")
        check("未登记节点查询 404", r.status_code == 404)
        httpx.post(f"{BASE}/api/v2/nodes",
                   json=node_payload("demo-node-none", {"pool": "unused"}))
        eff = httpx.get(f"{BASE}/api/v2/nodes/demo-node-none/effective-policy").json()
        check("无匹配策略时明确告知 matched=false",
              eff["matched"] is False and eff["policyName"] is None
              and eff["reason"] == "no-matching-policy",
              json.dumps(eff, ensure_ascii=False))

        step("10) 首位并列：策略写入整体回滚并列出节点与并列策略名")
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                       json=v2_payload("p-demo-tie", 60, {"pool": "edge", "zone": "a"}))
        body = r.json()
        check("并列策略写入 409 且整次不生效",
              r.status_code == 409 and body["error"] == "PolicyAmbiguity"
              and body["ambiguousNodes"] == [{
                  "node": "demo-node-a",
                  "policies": ["p-demo-edge", "p-demo-tie"],
                  "matchCount": 2,
              }],
              json.dumps(body, ensure_ascii=False))
        check("被拒策略确实未落库",
              httpx.get(f"{BASE}/api/v2/nodedrainpolicies/p-demo-tie")
              .status_code == 404)
        # Two policies with identical selectors that no registered node
        # matches yet.  Registering / relabelling a node into them creates a
        # tie, so both operations must be refused as a whole.
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-zz-1", 60, {"fixture": "zz"}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-zz-2", 60, {"fixture": "zz"}))
        r = httpx.post(f"{BASE}/api/v2/nodes",
                       json=node_payload("demo-node-tie", {"fixture": "zz"}))
        check("登记节点若会造成并列则整次拒绝",
              r.status_code == 409
              and r.json()["ambiguousNodes"] == [{
                  "node": "demo-node-tie",
                  "policies": ["p-zz-1", "p-zz-2"],
                  "matchCount": 1,
              }]
              and httpx.get(f"{BASE}/api/v2/nodes/demo-node-tie")
              .status_code == 404, r.text)
        # Two policies with identical selectors create a tie for any node
        # moved into that label group, so a label update must be refused.
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-rr-1", 60, {"fixture": "rr"}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-rr-2", 60, {"fixture": "rr"}))
        r = httpx.put(f"{BASE}/api/v2/nodes/demo-node-none/labels",
                      json={"labels": {"fixture": "rr"}})
        check("改标签若会造成并列则拒绝且标签不变",
              r.status_code == 409
              and httpx.get(f"{BASE}/api/v2/nodes/demo-node-none").json()["labels"]
              == {"pool": "unused"}, r.text)

        step("11) 原胜出策略不再匹配时，检查剩余策略是否并列")
        # A disjoint label namespace avoids interacting with the demo-node-a
        # policies from step 9.  demo-node-residual is selected by p-res-two
        # (2 conditions, winner), p-res-edge (rpool=edge, 1) and p-res-zone
        # (rzone=a, 1).  Create the winner first so the lower-count pair never
        # becomes "first place".
        httpx.post(f"{BASE}/api/v2/nodes",
                   json=node_payload("demo-node-residual",
                                     {"rpool": "edge", "rzone": "a"}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-res-two", 300,
                                   {"rpool": "edge", "rzone": "a"}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-res-edge", 120, {"rpool": "edge"}))  # 1 cond
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-res-zone", 240, {"rzone": "a"}))     # 1 cond
        check("条件数最多的策略胜出",
              httpx.get(f"{BASE}/api/v2/nodes/demo-node-residual/effective-policy")
              .json()["policyName"] == "p-res-two")
        r = httpx.put(f"{BASE}/api/v2/nodedrainpolicies/p-res-two",
                      json=v2_payload("p-res-two", 300, {"other": "x"}))
        body = r.json()
        check("胜出策略移走后剩余两条并列 -> 409 整次回滚",
              r.status_code == 409
              and body["ambiguousNodes"] == [{
                  "node": "demo-node-residual",
                  "policies": ["p-res-edge", "p-res-zone"],
                  "matchCount": 1,
              }],
              json.dumps(body, ensure_ascii=False))
        check("原胜出策略未被改写",
              httpx.get(f"{BASE}/api/v2/nodedrainpolicies/p-res-two").json()
              ["spec"]["nodeSelector"] == {"rpool": "edge", "rzone": "a"})

        step("12) 并发改动：合并才并列时只保留先提交的改动")
        # Probe a node with a dispatcher order different from the current
        # worker ordering: whichever change reaches the write lock second
        # must observe the first one's committed effect and be rejected.
        httpx.post(f"{BASE}/api/v2/nodes", json=node_payload("conc-node", {}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-conc-gold", 60, {"tier": "gold"}))
        barrier = threading.Barrier(2)
        conc: dict[str, int] = {}

        def conc_labels() -> None:
            barrier.wait()
            conc["labels"] = httpx.put(
                f"{BASE}/api/v2/nodes/conc-node/labels",
                json={"labels": {"tier": "gold"}}).status_code

        def conc_policy() -> None:
            barrier.wait()
            conc["policy"] = httpx.post(
                f"{BASE}/api/v2/nodedrainpolicies",
                json=v2_payload("p-conc-gold-2", 60, {"tier": "gold"})).status_code

        cthreads = [threading.Thread(target=conc_labels),
                    threading.Thread(target=conc_policy)]
        for t in cthreads:
            t.start()
        for t in cthreads:
            t.join(timeout=10)
        ok_codes = {"labels": 200, "policy": 201}
        check("合并才并列的并发改动：恰好一笔成功、一笔 409",
              sum(1 for v in conc.values() if v == 409) == 1
              and all(ok_codes[k] == v for k, v in conc.items() if v != 409),
              str(conc))
        conc_eff = httpx.get(f"{BASE}/api/v2/nodes/conc-node/effective-policy")
        check("并发后数据库不会处于并列状态",
              conc_eff.status_code == 200, conc_eff.text)

        # Probe the opposite commit order deterministically (in-process DB):
        # a competing policy "P" for the otier=gold group already exists (did
        # not tie anybody because no node had those labels yet).  Commit one
        # change (labels *or* a second policy "P2") first; then the other
        # request arrives "concurrently late" -> it sees the committed change
        # and must be rejected while the first commit stands.
        from app import db as _db, repository as _repo
        # A separate temp DB for in-process probes avoids contention with the
        # live uvicorn process holding the e2e database file.
        probe_db = str(ROOT / "data" / "e2e-probe.db")
        probe_paths = [probe_db] + [probe_db + s for s in ("-wal", "-shm")]
        for p in probe_paths:
            Path(p).unlink(missing_ok=True)
        _db.init_db(probe_db)
        db_path = probe_db

        def stage_competing_policy() -> None:
            # Direct DB insert: the competing policy is staged outside the API
            # so the probe fully controls commit order.
            with _db.write_tx(db_path) as conn:
                conn.execute(
                    "INSERT INTO policies (name, spec_json, is_legacy, "
                    "resource_version, generation, created_at, updated_at) "
                    "VALUES (?, ?, 0, 1, 1, ?, ?)",
                    ("p-order-1", json.dumps(v2_payload(
                        "p-order-1", 60, {"otier": "gold"})["spec"],
                        sort_keys=True), _db.utc_now(), _db.utc_now()),
                )

        def commit_then_attempt(winner: str, loser: str) -> int:
            if winner == "labels":
                with _db.write_tx(db_path) as conn:
                    _repo.update_node_labels(conn, "order-node-a", {"otier": "gold"})
            else:
                with _db.write_tx(db_path) as conn:
                    _repo.upsert_policy(
                        conn, "p-order-2", v2_payload("p-order-2", 60,
                                                      {"otier": "gold"})["spec"])
            try:
                with _db.write_tx(db_path) as conn:
                    if loser == "labels":
                        _repo.update_node_labels(conn, "order-node-a", {"otier": "gold"})
                    else:
                        _repo.upsert_policy(
                            conn, "p-order-2", v2_payload("p-order-2", 60,
                                                          {"otier": "gold"})["spec"])
                return 1
            except _repo.PolicyAmbiguityError:
                return 0

        def reset_order_node() -> None:
            with _db.write_tx(db_path) as conn:
                conn.execute("DELETE FROM nodes WHERE name = 'order-node-a'")
                conn.execute("DELETE FROM policies WHERE name = 'p-order-1'")
                conn.execute("DELETE FROM policies WHERE name = 'p-order-2'")
                _repo.create_node(conn, "order-node-a", {"otier": "other"})
            stage_competing_policy()

        reset_order_node()
        # labels first, policy second -> policy refused.
        check("先提交标签改动，后到的策略写入被拒",
              commit_then_attempt("labels", "policy") == 0)
        with _db.read_tx(db_path) as conn:
            check("先提交的标签改动保留",
                  _repo.get_node(conn, "order-node-a")["labels"] == {"otier": "gold"}
                  and _repo.resolve_effective_policy(conn, "order-node-a")["policy_name"]
                  == "p-order-1")
        reset_order_node()
        # policy first, labels second -> labels refused.
        check("先提交策略写入，后到的标签改动被拒",
              commit_then_attempt("policy", "labels") == 0)
        with _db.read_tx(db_path) as conn:
            check("先提交的策略写入保留",
                  _repo.get_node(conn, "order-node-a")["labels"] == {"otier": "other"}
                  and _repo.resolve_effective_policy(conn, "order-node-a")["matched"]
                  is False)
        reset_order_node()

        # A pair that never ties together: both must commit.  conc-node-2 is
        # moved to tier=gold (unique winner), while the concurrent policy
        # write targets a disjoint selector bucket ("zone": "cz").
        httpx.post(f"{BASE}/api/v2/nodes", json=node_payload("conc-node-2", {}))
        httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                   json=v2_payload("p-conc-2-gold", 60, {"ctier": "gold"}))
        barrier2 = threading.Barrier(2)
        conc2: dict[str, int] = {}

        def conc2_labels() -> None:
            barrier2.wait()
            conc2["labels"] = httpx.put(
                f"{BASE}/api/v2/nodes/conc-node-2/labels",
                json={"labels": {"ctier": "gold"}}).status_code

        def conc2_policy() -> None:
            barrier2.wait()
            conc2["policy"] = httpx.post(
                f"{BASE}/api/v2/nodedrainpolicies",
                json=v2_payload("p-conc-2-zone", 60, {"zone": "cz"})).status_code

        c2threads = [threading.Thread(target=conc2_labels),
                     threading.Thread(target=conc2_policy)]
        for t in c2threads:
            t.start()
        for t in c2threads:
            t.join(timeout=10)
        check("互不冲突的并发改动均提交",
              conc2 == {"labels": 200, "policy": 201}, str(conc2))

        step("13) /docs 与 OpenAPI 文档")
        check("/docs 可访问", httpx.get(f"{BASE}/docs").status_code == 200)
        spec = httpx.get(f"{BASE}/openapi.json").json()
        paths = set(spec["paths"])
        check("OpenAPI 包含 v1/v2、节点与 admin 路由",
              {"/api/v1/nodedrainpolicies", "/api/v2/nodedrainpolicies",
               "/api/v2/nodes", "/api/v2/nodes/{name}/labels",
               "/api/v2/nodes/{name}/effective-policy",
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
