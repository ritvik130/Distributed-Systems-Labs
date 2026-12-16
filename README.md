# Lab 2 — MapReduce (Advanced)

Distributed MapReduce in Go over TCP RPC and HTTP, without a shared filesystem. The advanced implementation includes worker recovery, coordinator persistence and speculative execution to mitigate stragglers.

## Build

On each participating Linux machine (Go and GCC required), from the repository root:

```bash
cd lab2/src
mkdir -p demo/coordinator demo/worker1 demo/worker2
go build -o demo/mrcoordinator main/mrcoordinator.go
go build -o demo/mrworker main/mrworker.go
go build -buildmode=plugin -o demo/wc.so demo/wc_demo.go
```

## Run and test

Follow the [complete deployment and failure-testing guide](lab2/README.md) for input preparation, environment variables, coordinator and worker startup, local execution, and AWS EC2 demonstrations. The coordinator and workers must use the same revision and Go version.

[All distributed systems labs](https://github.com/ritvik130/Distributed-Systems-Labs/tree/main)
