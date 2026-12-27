# Notes

Team: Yersultan Abdrashit (solo)

**How to run my image:**

```bash
docker pull ghcr.io/sunaizun/cdc-lab2:<commit SHA>
IMAGE=ghcr.io/sunaizun/cdc-lab2:<commit SHA> docker compose -f compose.yml up -d   # node-a, node-b, node-c on ports 8001-8003
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
```

Or build and test locally with `./test.sh`. Everything is in `node.py` (Python standard library only), and the `Dockerfile` runs it with `python3 -u node.py`.

**One design decision and why:**

The nodes talk over HTTP, but never directly from the request handler. Every node has one outgoing queue per peer and one sender thread per queue. Each item gets a sequence number. The sender POSTs the head of the queue with a 1 second timeout and removes items only after the peer answered 200; on a timeout it waits 0.2 s and tries again. The receiver remembers the last sequence number from each peer and skips anything older. This gives three things at once: the client gets its answer immediately (even when a node is cut off), every message arrives exactly once (retries are deduplicated), and messages from one peer arrive in the order they were sent (FIFO). Causal order (Part 3) and the Chandy-Lamport snapshot (Part 6) both rely on FIFO channels, so all message kinds (chat, store versions, money, markers) share the same queue.

**One bug I had, how I found it, and a link to the commit that fixed it:**

My first push contained only `node.py`, without a `Dockerfile`. The tests passed on my machine, where the image was already built, but on GitHub the run got a red cross: the Actions log showed that `docker build` failed because there was no Dockerfile in the repository. I added it in [commit fd3cdac](https://github.com/Sunaizun/cdc-lab2/commit/fd3cdac19cddef6870de352d21a82b6db7d0dbcb), and the tests passed. After that the `publish` job failed once with `denied` from ghcr.io while the package was being created for the first time; re-running the job pushed the image.
