#!/usr/bin/env python3
"""
Lab 4 Starter — Coordinator (2PC/3PC) (HTTP, standard library only)
===================================================================

Endpoints (JSON):
- POST /tx/start   {"txid":"TX1","op":{"type":"SET","key":"x","value":"5"}, "protocol":"2PC"|"3PC"}
- GET  /status

Participants are addressed by base URL (e.g., http://10.0.1.12:8001).

Failure injection:
- Kill the coordinator between phases to demonstrate blocking (2PC).
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request
import argparse
import json
import threading
import time
import os
from typing import Dict, Any, List, Optional, Tuple

lock = threading.Lock()

NODE_ID: str = ""
PORT: int = 8000
PARTICIPANTS: List[str] = []
TIMEOUT_S: float = 2.0
MAX_RETRIES: int = 3
WAL_PATH: Optional[str] = None

TX: Dict[str, Dict[str, Any]] = {}

def jdump(obj: Any) -> bytes:
    return json.dumps(obj).encode("utf-8")

def jload(b: bytes) -> Any:
    return json.loads(b.decode("utf-8"))

def wal_append(line: str) -> None:
    """Append to Write-Ahead Log for durability"""
    if not WAL_PATH:
        return
    with open(WAL_PATH, "a", encoding="utf-8") as f:
        f.write(line.rstrip("\n") + "\n")
        f.flush()
        os.fsync(f.fileno())

def wal_replay() -> None:
    """Replay WAL on coordinator restart"""
    if not WAL_PATH or not os.path.exists(WAL_PATH):
        return
    
    print(f"[{NODE_ID}] Replaying WAL from {WAL_PATH}")
    with open(WAL_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            parts = line.split(" ", 2)
            if len(parts) < 2:
                continue
            txid = parts[0]
            action = parts[1]
            
            with lock:
                if action == "START":
                    TX[txid] = {"state": "STARTED", "ts": time.time()}
                elif action == "PREPARE_SENT":
                    if txid in TX:
                        TX[txid]["state"] = "PREPARE_SENT"
                elif action == "DECISION":
                    if txid in TX:
                        decision = parts[2] if len(parts) > 2 else "UNKNOWN"
                        TX[txid]["decision"] = decision
                        TX[txid]["state"] = f"{decision}_SENT"
                        # Try to propagate decision again on recovery
                        if decision in ["COMMIT", "ABORT"]:
                            threading.Thread(target=propagate_decision, args=(txid, decision)).start()

def post_json_with_retry(url: str, payload: dict, max_retries: int = MAX_RETRIES, timeout: float = TIMEOUT_S) -> Tuple[int, dict]:
    """Send POST request with retry logic"""
    for attempt in range(max_retries):
        try:
            data = jdump(payload)
            req = request.Request(url, data=data, headers={"Content-Type":"application/json"}, method="POST")
            with request.urlopen(req, timeout=timeout) as resp:
                return resp.status, jload(resp.read())
        except Exception as e:
            if attempt == max_retries - 1:
                raise e
            time.sleep(0.5 * (attempt + 1))  # Exponential backoff
    return 500, {"error": "Max retries exceeded"}

def propagate_decision(txid: str, decision: str) -> None:
    """Retry decision propagation to participants"""
    endpoint = "/commit" if decision == "COMMIT" else "/abort"
    
    for p in PARTICIPANTS:
        for attempt in range(MAX_RETRIES):
            try:
                post_json_with_retry(p.rstrip("/") + endpoint, {"txid": txid})
                break
            except Exception as e:
                if attempt == MAX_RETRIES - 1:
                    print(f"[{NODE_ID}] Failed to propagate {decision} to {p} for tx {txid}: {e}")
                    wal_append(f"{txid} PROPAGATION_FAILED {p} {decision}")

def two_pc(txid: str, op: dict) -> dict:
    wal_append(f"{txid} START 2PC {json.dumps(op)}")
    
    with lock:
        TX[txid] = {
            "txid": txid, "protocol": "2PC", "state": "PREPARE_SENT",
            "op": op, "votes": {}, "decision": None,
            "participants": list(PARTICIPANTS), "ts": time.time()
        }

    wal_append(f"{txid} PREPARE_SENT")

    votes = {}
    all_yes = True

    for p in PARTICIPANTS:
        try:
            _, resp = post_json_with_retry(p.rstrip("/") + "/prepare", {"txid": txid, "op": op})
            vote = str(resp.get("vote", "NO")).upper()
            votes[p] = vote
            wal_append(f"{txid} VOTE {p} {vote}")
            if vote != "YES":
                all_yes = False
        except Exception as e:
            votes[p] = "NO_TIMEOUT"
            wal_append(f"{txid} TIMEOUT {p}")
            all_yes = False

    decision = "COMMIT" if all_yes else "ABORT"
    wal_append(f"{txid} DECISION {decision}")
    
    with lock:
        TX[txid]["votes"] = votes
        TX[txid]["decision"] = decision
        TX[txid]["state"] = f"{decision}_SENT"

    # Log decision first, then propagate (ensuring we have record even if crash)
    wal_append(f"{txid} DECISION_SENT {decision}")

    endpoint = "/commit" if decision == "COMMIT" else "/abort"
    for p in PARTICIPANTS:
        try:
            post_json_with_retry(p.rstrip("/") + endpoint, {"txid": txid})
            wal_append(f"{txid} NOTIFIED {p} {decision}")
        except Exception as e:
            wal_append(f"{txid} NOTIFY_FAILED {p} {decision}")
            print(f"[{NODE_ID}] Failed to notify {p}: {e}")

    with lock:
        TX[txid]["state"] = "DONE"
    wal_append(f"{txid} DONE")

    return {"ok": True, "txid": txid, "protocol": "2PC", "decision": decision, "votes": votes}

def three_pc(txid: str, op: dict) -> dict:
    wal_append(f"{txid} START 3PC {json.dumps(op)}")
    
    with lock:
        TX[txid] = {
            "txid": txid, "protocol": "3PC", "state": "CAN_COMMIT_SENT",
            "op": op, "votes": {}, "decision": None,
            "participants": list(PARTICIPANTS), "ts": time.time()
        }

    wal_append(f"{txid} CAN_COMMIT_SENT")

    votes = {}
    all_yes = True
    for p in PARTICIPANTS:
        try:
            _, resp = post_json_with_retry(p.rstrip("/") + "/can_commit", {"txid": txid, "op": op})
            vote = str(resp.get("vote", "NO")).upper()
            votes[p] = vote
            wal_append(f"{txid} VOTE {p} {vote}")
            if vote != "YES":
                all_yes = False
        except Exception as e:
            votes[p] = "NO_TIMEOUT"
            wal_append(f"{txid} TIMEOUT {p}")
            all_yes = False

    with lock:
        TX[txid]["votes"] = votes

    if not all_yes:
        wal_append(f"{txid} DECISION ABORT")
        with lock:
            TX[txid]["decision"] = "ABORT"
            TX[txid]["state"] = "ABORT_SENT"
        
        wal_append(f"{txid} ABORT_SENT")
        for p in PARTICIPANTS:
            try:
                post_json_with_retry(p.rstrip("/") + "/abort", {"txid": txid})
                wal_append(f"{txid} NOTIFIED {p} ABORT")
            except Exception as e:
                wal_append(f"{txid} NOTIFY_FAILED {p} ABORT")
        
        with lock:
            TX[txid]["state"] = "DONE"
        wal_append(f"{txid} DONE")
        
        return {"ok": True, "txid": txid, "protocol": "3PC", "decision": "ABORT", "votes": votes}

    wal_append(f"{txid} DECISION PRECOMMIT")
    with lock:
        TX[txid]["decision"] = "PRECOMMIT"
        TX[txid]["state"] = "PRECOMMIT_SENT"

    wal_append(f"{txid} PRECOMMIT_SENT")
    for p in PARTICIPANTS:
        try:
            post_json_with_retry(p.rstrip("/") + "/precommit", {"txid": txid})
            wal_append(f"{txid} PRECOMMIT_NOTIFIED {p}")
        except Exception as e:
            wal_append(f"{txid} PRECOMMIT_FAILED {p}")
            # In 3PC, if precommit fails, we should abort
            for p2 in PARTICIPANTS:
                try:
                    post_json_with_retry(p2.rstrip("/") + "/abort", {"txid": txid})
                except:
                    pass
            with lock:
                TX[txid]["state"] = "DONE"
            wal_append(f"{txid} DONE")
            return {"ok": True, "txid": txid, "protocol": "3PC", "decision": "ABORT", "votes": votes}

    wal_append(f"{txid} DECISION COMMIT")
    with lock:
        TX[txid]["decision"] = "COMMIT"
        TX[txid]["state"] = "DOCOMMIT_SENT"

    wal_append(f"{txid} DOCOMMIT_SENT")
    for p in PARTICIPANTS:
        try:
            post_json_with_retry(p.rstrip("/") + "/commit", {"txid": txid})
            wal_append(f"{txid} COMMIT_NOTIFIED {p}")
        except Exception as e:
            wal_append(f"{txid} COMMIT_FAILED {p}")
            print(f"[{NODE_ID}] Failed to send commit to {p}: {e}")

    with lock:
        TX[txid]["state"] = "DONE"
    wal_append(f"{txid} DONE")

    return {"ok": True, "txid": txid, "protocol": "3PC", "decision": "COMMIT", "votes": votes}

class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, obj: dict):
        data = jdump(obj)
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/status"):
            with lock:
                self._send(200, {
                    "ok": True, 
                    "node": NODE_ID, 
                    "port": PORT, 
                    "participants": PARTICIPANTS, 
                    "tx": TX,
                    "wal": WAL_PATH
                })
            return
        self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            body = jload(raw)
        except Exception:
            self._send(400, {"ok": False, "error": "invalid json"})
            return

        if self.path == "/tx/start":
            txid = str(body.get("txid", "")).strip()
            op = body.get("op", None)
            protocol = str(body.get("protocol", "2PC")).upper()

            if not txid or not isinstance(op, dict):
                self._send(400, {"ok": False, "error": "txid and op required"})
                return
            if protocol not in ("2PC", "3PC"):
                self._send(400, {"ok": False, "error": "protocol must be 2PC or 3PC"})
                return

            # Check if transaction already exists
            with lock:
                if txid in TX and TX[txid]["state"] != "DONE":
                    self._send(409, {"ok": False, "error": f"Transaction {txid} already in progress"})
                    return

            # Run in background thread to avoid blocking HTTP response
            def run_transaction():
                if protocol == "2PC":
                    result = two_pc(txid, op)
                else:
                    result = three_pc(txid, op)
                print(f"[{NODE_ID}] Transaction {txid} completed: {result}")

            threading.Thread(target=run_transaction).start()
            self._send(202, {"ok": True, "message": f"Transaction {txid} started", "protocol": protocol})
            return

        self._send(404, {"ok": False, "error": "not found"})

    def log_message(self, fmt, *args):
        return

def main():
    global NODE_ID, PORT, PARTICIPANTS, WAL_PATH
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", default="COORD")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--participants", required=True, help="Comma-separated participant base URLs (http://IP:PORT)")
    ap.add_argument("--wal", default="/tmp/coordinator.wal", help="Write-Ahead Log path")
    args = ap.parse_args()

    NODE_ID = args.id
    PORT = args.port
    PARTICIPANTS = [p.strip() for p in args.participants.split(",") if p.strip()]
    WAL_PATH = args.wal.strip() or None

    # Recover from WAL on startup
    if WAL_PATH:
        try:
            wal_replay()
        except Exception as e:
            print(f"[{NODE_ID}] WAL replay failed: {e}")

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[{NODE_ID}] Coordinator listening on {args.host}:{args.port}")
    print(f"[{NODE_ID}] Participants: {PARTICIPANTS}")
    print(f"[{NODE_ID}] WAL: {WAL_PATH}")
    server.serve_forever()

if __name__ == "__main__":
    main()