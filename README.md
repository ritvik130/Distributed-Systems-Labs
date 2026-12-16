# Lab 1 — HTTP Server & Publish-Subscribe

A concurrent Go TCP server with HTTP file transfers and a publish-subscribe broker, developed for the Distributed Systems course at Chalmers University of Technology.

## Run

From the repository root (requires Docker and Docker Compose; port 8080 must be free):

```bash
cd lab1
docker compose up --build
```

## Test

With the server running, open another terminal in `lab1/` (requires Bash, curl and Netcat for the concurrency test):

```bash
bash test_concurrency_limit.sh
bash test_pubsub_events.sh
```

See the [full lab guide](lab1/README.md) for HTTP requests, subscription examples, concurrency behavior and running without Docker.

[All distributed systems labs](https://github.com/ritvik130/Distributed-Systems-Labs/tree/main)
