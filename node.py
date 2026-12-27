"""Lab 2: Logical clocks. One node of a three-node cluster.

How the nodes talk to each other
--------------------------------
Every node has one outgoing FIFO queue per peer and one sender thread per queue.
An item gets a sequence number (1, 2, 3, ...) when it is put in the queue. The sender thread
POSTs the items at the head of the queue to the peer's /internal endpoint and removes them only
after the peer answered 200. If the peer is cut off, the request times out after 1 second and is
sent again (forever). The receiver remembers the last sequence number it processed from each
peer and skips anything it has already seen. Together this gives:
  * every item arrives exactly once (retries are deduplicated by sequence number), and
  * items from one peer arrive in the order they were sent (FIFO channel).
Chandy-Lamport (Part 6) needs FIFO channels, and the chat relies on them too.

All state is in memory and protected by one lock, so every event is handled atomically.
"""
import http.client
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
PEER_IDS = [p.split(":")[0] for p in PEERS]     # e.g. ["node-b", "node-c"]
ALL_IDS = sorted(PEER_IDS + [NODE_ID])

lock = threading.Lock()                         # protects ALL state below


# ---------------------------------------------------------------- reliable FIFO channels
class Channel:
    """Outgoing queue to one peer, with its own sender thread."""

    def __init__(self, address):
        self.host, self.port = address.split(":")
        self.queue = []                         # [(seq, item), ...] not yet confirmed by the peer
        self.next_seq = 1
        self.ready = threading.Condition()
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, item):
        """Called while holding `lock`, so the order of items matches the order of events."""
        with self.ready:
            self.queue.append((self.next_seq, item))
            self.next_seq += 1
            self.ready.notify()

    def run(self):
        while True:
            with self.ready:
                while not self.queue:
                    self.ready.wait()
                batch = self.queue[:200]        # several items in one request: faster under load
            try:
                conn = http.client.HTTPConnection(self.host, int(self.port), timeout=1)
                body = json.dumps({"from": NODE_ID, "items": [{"seq": s, **i} for s, i in batch]})
                conn.request("POST", "/internal", body, {"Content-Type": "application/json"})
                ok = conn.getresponse().status == 200
                conn.close()
            except OSError:                     # timeout, refused, reset: the peer is unreachable
                ok = False
            if ok:
                with self.ready:
                    del self.queue[:len(batch)]
            else:
                time.sleep(0.2)                 # keep trying until the network is repaired


channels = {}                                   # peer id -> Channel (created at the bottom)
received_seq = {p: 0 for p in PEER_IDS}         # last sequence number processed from each peer


def broadcast(item):
    for ch in channels.values():
        ch.send(item)


# ---------------------------------------------------------------- Parts 1-3: chat
lamport = 0                                     # Part 1: Lamport clock of this node
vc = {n: 0 for n in ALL_IDS}                    # Part 2: vector clock of this node
log = []                                        # delivered messages, in delivery order
delivered = {n: 0 for n in ALL_IDS}             # Part 3: how many messages from each node are in the log
pending = []                                    # Part 3: messages that wait for a message they depend on


def say(text):
    """A local send event."""
    global lamport
    lamport += 1                                # Lamport: sending adds 1
    vc[NODE_ID] += 1                            # vector clock: sending adds 1 to the own counter
    msg = {"text": text, "from": NODE_ID, "lamport": lamport,
           "vc": dict(vc),                      # a copy of the sender's clock at the moment it sends
           "seen": dict(delivered)}             # Part 3: what the sender had in its log
    log.append(msg)
    delivered[NODE_ID] += 1
    broadcast({"kind": "chat", "msg": msg})


def can_deliver(msg):
    """Part 3: show a message only if we already have everything its sender had."""
    return all(delivered[n] >= c for n, c in msg["seen"].items())


def deliver(msg):
    """A receive event. It happens when the message is shown, not when it arrives."""
    global lamport
    lamport = max(lamport, msg["lamport"]) + 1  # Lamport: max(own, received) + 1
    for n, c in msg["vc"].items():              # vector clock: max of every counter ...
        vc[n] = max(vc.get(n, 0), c)
    vc[NODE_ID] += 1                            # ... then add 1 to the own counter
    log.append(msg)
    delivered[msg["from"]] += 1


def receive_chat(msg):
    pending.append(msg)
    progress = True
    while progress:                             # one delivery can unblock other waiting messages
        progress = False
        for m in list(pending):
            if can_deliver(m):
                pending.remove(m)
                deliver(m)
                progress = True


# ---------------------------------------------------------------- Part 4: replicated store
store = {}                                      # key -> [{"value": ..., "vc": {...}}, ...]
own_counter = {}                                # key -> highest own counter used for this key


def before(x, y):
    """True if clock x happened before clock y."""
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) <= y.get(k, 0) for k in keys) and x != y


def same(x, y):
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) == y.get(k, 0) for k in keys)


def add_version(key, version):
    """Keep a version unless another one is after it. Concurrent versions are a conflict: keep both."""
    versions = store.setdefault(key, [])
    for v in versions:
        if same(v["vc"], version["vc"]) or before(version["vc"], v["vc"]):
            return False                        # a duplicate, or an old version that arrived late
    versions[:] = [v for v in versions if not before(v["vc"], version["vc"])] + [version]
    return True


def put(key, value, context):
    """A client write: the new version is after everything in `context`."""
    clock = {k: c for k, c in context.items() if c}
    counter = max(clock.get(NODE_ID, 0), own_counter.get(key, 0)) + 1   # never reuse a counter
    own_counter[key] = counter
    clock[NODE_ID] = counter
    version = {"value": value, "vc": clock}
    add_version(key, version)
    broadcast({"kind": "kv", "key": key, "version": version})          # replicate in the background


# ---------------------------------------------------------------- Part 6: Chandy-Lamport snapshot
balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "recording", "done"}


def transfer(to, amount):
    global balance
    balance -= amount                           # the money leaves at once
    channels[to].send({"kind": "money", "amount": amount})


def record_snapshot(sid, empty_channel=None):
    """Record the own balance, start recording every incoming channel, send markers everywhere."""
    recording = set(PEER_IDS) - {empty_channel}  # the channel the first marker came on is empty
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEER_IDS},
                      "recording": recording, "done": not recording}
    broadcast({"kind": "marker", "id": sid})


def receive_money(sender, amount):
    global balance
    balance += amount
    for s in snapshots.values():                # money that arrives on a channel we are recording
        if sender in s["recording"]:            # was in flight when the snapshot was taken
            s["in_flight"][sender].append(amount)


def receive_marker(sender, sid):
    if sid not in snapshots:
        record_snapshot(sid, empty_channel=sender)
    else:
        s = snapshots[sid]
        s["recording"].discard(sender)          # this channel is finished
        s["done"] = not s["recording"]


# ---------------------------------------------------------------- incoming messages from peers
def receive(sender, item):
    kind = item["kind"]
    if kind == "chat":
        receive_chat(item["msg"])
    elif kind == "kv":
        add_version(item["key"], item["version"])
    elif kind == "money":
        receive_money(sender, item["amount"])
    elif kind == "marker":
        receive_marker(sender, item["id"])


# ---------------------------------------------------------------- HTTP API
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with lock:
            if self.path == "/health":
                return self.reply(200, {"node": NODE_ID})
            if self.path == "/log":
                return self.reply(200, {"messages": [{"text": m["text"], "from": m["from"], "lamport": m["lamport"],
                                                      "vc": m["vc"]} for m in log]})
            if self.path.startswith("/kv/"):
                return self.reply(200, {"versions": store.get(self.path[4:], [])})
            if self.path == "/balance":
                return self.reply(200, {"balance": balance})
            if self.path.startswith("/snapshot/"):
                s = snapshots.get(self.path[len("/snapshot/"):])
                if s is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, {"done": s["done"], "balance": s["balance"], "in_flight": s["in_flight"]})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        with lock:
            if self.path == "/internal":        # items from a peer, in sequence order
                sender = body["from"]
                for item in body["items"]:
                    if item["seq"] <= received_seq[sender]:
                        continue                # a retry of something we already processed
                    if item["seq"] != received_seq[sender] + 1:
                        return self.reply(409, {"error": "gap"})    # cannot happen; the sender retries
                    receive(sender, item)
                    received_seq[sender] = item["seq"]
                return self.reply(200, {})
            if self.path == "/say":
                say(body["text"])
                return self.reply(200, {"ok": True})
            if self.path == "/transfer":
                if body["to"] not in channels:
                    return self.reply(400, {"error": "unknown node"})
                transfer(body["to"], body["amount"])
                return self.reply(200, {"balance": balance})
            if self.path == "/snapshot":
                sid = uuid.uuid4().hex[:12]
                record_snapshot(sid)
                return self.reply(200, {"id": sid})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            with lock:
                put(self.path[4:], body["value"], body.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


channels.update({pid: Channel(addr) for pid, addr in zip(PEER_IDS, PEERS)})
print(f"{NODE_ID} listening on :8000, peers {PEERS}", flush=True)
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
