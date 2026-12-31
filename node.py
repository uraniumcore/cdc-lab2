"""Distributed chat & replicated key-value node (CDC Lab 2)."""
import collections
import http.client
import itertools
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
PEER_MAP = {p.split(":")[0]: p for p in PEERS}
PEER_IDS = list(PEER_MAP.keys())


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


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 2.0

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length > 0 else b""
        return json.loads(raw or b"{}")

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if path == "/log":
            return self.reply(200, {"messages": STATE.get_log()})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        path = urlsplit(self.path).path
        if path == "/say":
            data = self.body()
            msg = STATE.say(data["text"])
            return self.reply(200, msg)
        if path == "/internal/frames":
            data = self.body()
            ack = STATE.receive_frames(data["from"], data["frames"])
            return self.reply(200, {"ack": ack})
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    STATE.start_senders()
    ReusableThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
