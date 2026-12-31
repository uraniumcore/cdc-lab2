# Notes

Team: Arsen Abdizhamiyev (IT-2406, solo)

**How to run my image:**

Inside a clone of this fork (launches `node-a`, `node-b`, and `node-c` on ports `8001`–`8003` using the published GHCR image for the current commit):

```bash
export IMAGE="ghcr.io/uraniumcore/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
IMAGE="$IMAGE" docker compose up -d
curl http://127.0.0.1:8001/health
docker compose down
```

**One design decision and why:**

All inter-node traffic—chat broadcasts, replicated KV versions, bank transfers, and Chandy-Lamport snapshot markers—shares one per-peer reliable FIFO outbound queue (`outbox[peer]` + monotonic sequence numbers `seq = 1, 2, ...`) drained in batches of up to 128 frames by two fixed background worker threads (`0.8s` HTTP timeout, `0.1s` retry backoff). Assigning `seq` atomically under the same `NodeState.lock` that mutates local clocks, KV versions, or balances solves three problems at once: (1) client calls (`/say`, `/kv/<key>`, `/transfer`, `/snapshot`) return immediately even during silent ARP blackhole partitions while avoiding per-request thread spawning under `pids_limit: 256`; (2) receiver-side `expected_seq` filtering enforces exact-once delivery across timeouts and TCP retransmissions so retries never double-increment clocks or balances; and (3) snapshot markers stay strictly ordered behind pre-snapshot transfers and ahead of post-snapshot transfers on every channel, satisfying Chandy-Lamport's FIFO channel invariant directly.

**One bug I had, how I found it, and a link to the commit that fixed it:**

After setting `Handler.protocol_version = "HTTP/1.1"` to enable persistent connections, any `POST` or `PUT` request with a JSON payload that returned early (such as a `404` route) without calling `self.body()` left its `Content-Length` bytes unread in `self.rfile`. I found this by testing two consecutive requests over a single `http.client.HTTPConnection` (`POST /unknown` with `{"hello": "world"}` followed by `GET /health`): `BaseHTTPRequestHandler` read the leftover payload concatenated onto the next request line (`'{"hello": "world"}GET /health HTTP/1.1'`) and failed with `400 Bad Request`. I fixed it by tracking per-request body consumption (`_drain_body()`) so `reply()` always drains unread `Content-Length` bytes before sending a response (and ignores `BrokenPipeError`/`ConnectionResetError` from timed-out clients), in commit [`b86b5c4`](https://github.com/uraniumcore/cdc-lab2/commit/b86b5c4baf1ee2d3c881a78f4f7832f2c8ead6ed).
