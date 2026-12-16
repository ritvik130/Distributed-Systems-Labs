# Lab 2 — MapReduce (Basic)

A Go coordinator-worker implementation using RPC and a shared local filesystem. It supports task scheduling, parallel Map and Reduce execution, and reassignment of failed or slow tasks.

## Requirements

Linux, Go, GCC and Bash.

## Test

From the repository root:

```bash
cd lab2/src/main
bash test-mr.sh
bash test-mr-many.sh 3
```

Run the scripts sequentially. They build the executables and plugins automatically.

## Run manually

In `lab2/src/main`, with no previous job running:

```bash
go build -buildmode=plugin -o wc.so ../mrapps/wc.go
rm -f mr-out-*
go run mrcoordinator.go pg-*.txt
```

In separate terminals in the same directory, start workers:

```bash
go run mrworker.go wc.so
```

See the [full lab guide](lab2/README.md) for implementation and testing details.

[All distributed systems labs](https://github.com/ritvik130/Distributed-Systems-Labs/tree/main)
