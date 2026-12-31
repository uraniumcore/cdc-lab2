"""Distributed chat & replicated key-value node (CDC Lab 2)."""
import collections
import http.client
import itertools
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
PEER_MAP = {p.split(":")[0]: p for p in PEERS}
PEER_IDS = list(PEER_MAP.keys())


def vc_leq(a, b):
    return all(val <= b.get(node, 0) for node, val in a.items() if val > 0)


class NodeState:
    def __init__(self):
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)

        # Outbound reliable FIFO queues per peer
        self.outbox = {pid: collections.deque() for pid in PEER_IDS}
        self.next_seq = {pid: 1 for pid in PEER_IDS}
        self.expected_seq = {}

        # Part 1, 2 & 3: Chat, Lamport clock, Vector clock, and Causal delivery
        self.lamport = 0
        self.vc = {}
        self.local_chat_seq = 0
        self.known_chat_ids = set()
        self.delivered_counts = {}
        self.pending_chat = []
        self.chat_log = []

        # Part 4: Replicated key-value store
        self.kv = {}
        self.kv_counter = {}

        # Part 6: Bank balances & Chandy-Lamport snapshot
        self.balance = 1000
        self.snapshots = {}

    def start_senders(self):
        for pid, addr in PEER_MAP.items():
            t = threading.Thread(target=self._sender_loop, args=(pid, addr), daemon=True)
            t.start()

    def _enqueue_to_peer(self, pid, payload):
        seq = self.next_seq[pid]
        self.next_seq[pid] = seq + 1
        frame = dict(payload)
        frame["seq"] = seq
        self.outbox[pid].append(frame)
        self.cond.notify_all()

    def _broadcast(self, payload):
        for pid in PEER_IDS:
            self._enqueue_to_peer(pid, payload)

    def say(self, text):
        with self.lock:
            seen = {k: v for k, v in self.delivered_counts.items() if v > 0}
            self.lamport += 1
            lamport = self.lamport
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
            vc = {k: v for k, v in self.vc.items() if v > 0}
            self.local_chat_seq += 1
            msg_id = f"{NODE_ID}:{self.local_chat_seq}"
            self.known_chat_ids.add(msg_id)
            self.delivered_counts[NODE_ID] = self.delivered_counts.get(NODE_ID, 0) + 1
            entry = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
            self.chat_log.append(entry)
            self._broadcast({
                "type": "chat",
                "id": msg_id,
                "text": text,
                "from": NODE_ID,
                "lamport": lamport,
                "vc": dict(vc),
                "seen": seen,
            })
            return dict(entry, vc=dict(vc))

    def get_log(self):
        with self.lock:
            return [dict(m, vc=dict(m["vc"])) for m in self.chat_log]

    def kv_get(self, key):
        with self.lock:
            return [{"value": v["value"], "vc": dict(v["vc"])} for v in self.kv.get(key, [])]

    def kv_put(self, key, value, context):
        with self.lock:
            ctx = context or {}
            new_vc = {n: int(c) for n, c in ctx.items() if int(c) > 0}
            own_next = max(new_vc.get(NODE_ID, 0), self.kv_counter.get(key, 0)) + 1
            self.kv_counter[key] = own_next
            new_vc[NODE_ID] = own_next
            version = {"value": value, "vc": new_vc}
            self._merge_kv_version(key, version)
            self._broadcast({
                "type": "kv",
                "key": key,
                "version": {"value": value, "vc": dict(new_vc)},
            })
            return {"value": value, "vc": dict(new_vc)}

    def _merge_kv_version(self, key, candidate):
        c_vc = candidate["vc"]
        self.kv_counter[key] = max(self.kv_counter.get(key, 0), c_vc.get(NODE_ID, 0))
        current = self.kv.get(key, [])
        if any(vc_leq(c_vc, v["vc"]) for v in current):
            return False
        kept = [v for v in current if not vc_leq(v["vc"], c_vc)]
        kept.append({"value": candidate["value"], "vc": dict(c_vc)})
        self.kv[key] = kept
        return True

    def get_balance(self):
        with self.lock:
            return self.balance

    def transfer(self, target_id, amount):
        amt = int(amount)
        if target_id not in PEER_MAP:
            raise ValueError(f"unknown peer: {target_id}")
        with self.lock:
            self.balance -= amt
            self._enqueue_to_peer(target_id, {
                "type": "transfer",
                "amount": amt,
            })
            return {"balance": self.balance}

    def start_snapshot(self):
        sid = uuid.uuid4().hex
        with self.lock:
            self._init_snapshot_locked(sid, marker_from=None)
        return sid

    def _init_snapshot_locked(self, sid, marker_from=None):
        in_flight = {pid: [] for pid in PEER_IDS}
        open_channels = set(PEER_IDS)
        if marker_from is not None:
            open_channels.discard(marker_from)
        self.snapshots[sid] = {
            "balance": self.balance,
            "in_flight": in_flight,
            "open_channels": open_channels,
        }
        self._broadcast({"type": "marker", "sid": sid})

    def get_snapshot(self, sid):
        with self.lock:
            snap = self.snapshots.get(sid)
            if snap is None:
                return None
            return {
                "done": len(snap["open_channels"]) == 0,
                "balance": snap["balance"],
                "in_flight": {pid: list(vals) for pid, vals in snap["in_flight"].items()},
            }

    def receive_frames(self, from_peer, frames):
        with self.lock:
            for frame in frames:
                seq = frame["seq"]
                exp = self.expected_seq.get(from_peer, 1)
                if seq < exp:
                    continue
                if seq > exp:
                    break
                self._apply_frame(from_peer, frame)
                self.expected_seq[from_peer] = exp + 1
            return self.expected_seq.get(from_peer, 1) - 1

    def _deliver_ready_chats(self):
        progressed = True
        while progressed:
            progressed = False
            for idx, m in enumerate(self.pending_chat):
                seen = m.get("seen", {})
                if all(self.delivered_counts.get(n, 0) >= cnt for n, cnt in seen.items()):
                    self.pending_chat.pop(idx)
                    self.lamport = max(self.lamport, m["lamport"]) + 1
                    for node, count in m["vc"].items():
                        self.vc[node] = max(self.vc.get(node, 0), count)
                    self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
                    self.delivered_counts[m["from"]] = self.delivered_counts.get(m["from"], 0) + 1
                    self.chat_log.append({
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                        "vc": dict(m["vc"]),
                    })
                    progressed = True
                    break

    def _apply_frame(self, from_peer, frame):
        ftype = frame["type"]
        if ftype == "chat":
            if frame["id"] in self.known_chat_ids:
                return
            self.known_chat_ids.add(frame["id"])
            self.pending_chat.append(frame)
            self._deliver_ready_chats()
        elif ftype == "kv":
            self._merge_kv_version(frame["key"], frame["version"])
        elif ftype == "transfer":
            amt = int(frame["amount"])
            for snap in self.snapshots.values():
                if from_peer in snap["open_channels"]:
                    snap["in_flight"][from_peer].append(amt)
            self.balance += amt
        elif ftype == "marker":
            sid = frame["sid"]
            if sid not in self.snapshots:
                self._init_snapshot_locked(sid, marker_from=from_peer)
            else:
                self.snapshots[sid]["open_channels"].discard(from_peer)

    def _sender_loop(self, pid, addr):
        host, port_str = addr.split(":")
        port = int(port_str)
        conn = None
        while True:
            with self.cond:
                while not self.outbox[pid]:
                    self.cond.wait()
                batch = list(itertools.islice(self.outbox[pid], 128))
            payload = json.dumps({"from": NODE_ID, "frames": batch}).encode()
            ack = None
            for attempt in range(2):
                reused = conn is not None
                try:
                    if conn is None:
                        conn = http.client.HTTPConnection(host, port, timeout=0.8)
                    conn.request(
                        "POST",
                        "/internal/frames",
                        body=payload,
                        headers={"Content-Type": "application/json"},
                    )
                    resp = conn.getresponse()
                    raw = resp.read()
                    if resp.status == 200:
                        ack = json.loads(raw).get("ack", 0)
                    else:
                        conn.close()
                        conn = None
                    break
                except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
                        conn = None
                    if reused and attempt == 0:
                        continue
                    break
                except Exception:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
                        conn = None
                    break
            if ack is not None:
                with self.cond:
                    q = self.outbox[pid]
                    while q and q[0]["seq"] <= ack:
                        q.popleft()
            else:
                time.sleep(0.1)


STATE = NodeState()


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 128


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 2.0

    def parse_request(self):
        self._raw_body = None
        return super().parse_request()

    def _drain_body(self):
        if getattr(self, "_raw_body", None) is None and hasattr(self, "headers"):
            length = int(self.headers.get("Content-Length", 0))
            self._raw_body = self.rfile.read(length) if length > 0 else b""
        return self._raw_body or b""

    def reply(self, status, body):
        self._drain_body()
        data = json.dumps(body).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True

    def body(self):
        return json.loads(self._drain_body() or b"{}")

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if path == "/log":
            return self.reply(200, {"messages": STATE.get_log()})
        if path.startswith("/kv/"):
            key = unquote(path[4:])
            return self.reply(200, {"versions": STATE.kv_get(key)})
        if path == "/balance":
            return self.reply(200, {"balance": STATE.get_balance()})
        if path.startswith("/snapshot/"):
            sid = unquote(path[len("/snapshot/"):])
            snap = STATE.get_snapshot(sid)
            if snap is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, snap)
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        path = urlsplit(self.path).path
        if path == "/say":
            data = self.body()
            msg = STATE.say(data["text"])
            return self.reply(200, msg)
        if path == "/transfer":
            data = self.body()
            res = STATE.transfer(data["to"], data["amount"])
            return self.reply(200, res)
        if path == "/snapshot":
            self.body()
            sid = STATE.start_snapshot()
            return self.reply(200, {"id": sid})
        if path == "/internal/frames":
            data = self.body()
            ack = STATE.receive_frames(data["from"], data["frames"])
            return self.reply(200, {"ack": ack})
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        path = urlsplit(self.path).path
        if path.startswith("/kv/"):
            key = unquote(path[4:])
            data = self.body()
            ver = STATE.kv_put(key, data["value"], data.get("context"))
            return self.reply(200, ver)
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    STATE.start_senders()
    ReusableThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
