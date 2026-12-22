# StreamForge

A Go dataflow engine for replayable JSONL partitions. The coordinator distributes work across separate worker processes. Each task handles ordered messages, tracks event time and participates in aligned checkpoints. Results become visible through committed manifests.

## Run on Windows x64

1. Clone this repository or extract the GitHub download to a writable folder. Extract `bin/StreamForge-Windows-x64.zip` into `bin` so that `bin/StreamForge.exe` exists. If you already have the executable in that location, skip the inner ZIP extraction. With Go 1.26 installed, you can also skip extraction and let Start.cmd run from source.
2. Double-click **Start.cmd**. The console prints the local address and run directory. Leave it open.
3. Open **http://127.0.0.1:8080**. The demo creates deterministic data and starts three workers. Look at Pipeline, Metrics, Checkpoints and Results. The job is finite, so FINISHED is expected.
4. Wait for **VERIFIED 1520 rows** in the terminal. A job can finish before the separate result check completes. The run directory under data contains verification.json.
5. Press Ctrl+C to stop. Run **Recovery.cmd** to repeat with a forced crash. The launcher terminates only its own worker-2 process after a non-final commit. Look for a dead worker, an increased attempt number and a completed recovery. Two workers continue processing. Compare the verified row count with the normal run.

The Windows ZIP includes an unsigned, cross-compiled Windows x64 demo. To build it yourself with Go 1.26 from the project root, use the following command.

    go build -o bin/StreamForge.exe ./cmd/demo

For a different port, run this in PowerShell and open the printed URL.

    .\Start.cmd -http 127.0.0.1:8090

Each launch writes a fresh data/demo-* directory. After the initial run, select Submit job and open orders.yaml or payments.yaml **inside that run directory**. These generated copies point to that run's fixtures. Use a new job ID when submitting another copy. The dashboard can checkpoint an active job and cancel a non-terminal job. For short jobs those controls may become unavailable quickly.

## Go development on Linux, Windows or macOS

Use Go 1.26 or a compatible newer toolchain. Dependencies download on the first build. Protobuf bindings are checked in. The coordinator serves dashboard/dist directly without a Node build.

    go mod verify
    go build ./...
    go test -count=1 ./...
    go vet ./...
    go test -race ./...
    go run ./cmd/demo -crash -once

The race build needs a supported platform and C compiler. Omit -once to keep the dashboard running. The demo uses loopback and ephemeral gRPC ports. Run commands from the extracted root. Output state is local to that root.

## Run an individual pipeline without a cluster

Use a fresh directory for each run. Replace orders with payments throughout for the two-stream join.

    go run ./cmd/streamforge generate -out data/fixtures -orders 2400 -payments 2400 -partitions 3 -interval-ms 250
    go run ./cmd/streamforge validate -job examples/orders.yaml
    go run ./cmd/streamforge oracle -job examples/orders.yaml -out data/orders.expected
    go run ./cmd/streamforge run -job examples/orders.yaml -data-dir data/local-1
    go run ./cmd/streamforge verify -data-dir data/local-1 -id orders -expected data/orders.expected

The one-minute order job filters amounts below INR 1,000 and groups by product. The recovery demo uses one-second windows and a delayed sink to keep the workload in flight. Each order amount is stored in paise. Payments are intentionally shuffled across a ten-minute fixture with up to four minutes of displacement per direction. The payment example allows 20 minutes of disorder for this bounded fixture. Events beyond a configured cutoff can legitimately produce schedule-dependent late decisions across independently progressing inputs.

## Docker Compose

From the root with Docker Compose v2 installed, run the following.

    docker compose up --build -d
    docker compose ps
    docker compose exec coordinator streamforge submit -job examples/orders.yaml
    docker compose exec coordinator streamforge jobs

After FINISHED, check the committed output.

    docker compose exec coordinator streamforge oracle -job examples/orders.yaml -out data/expected.jsonl
    docker compose exec coordinator streamforge verify -id orders -expected data/expected.jsonl
    docker compose down

The fixtures service normally exits with code 0. Compose shares one named volume across the coordinator and workers and publishes HTTP on loopback. Stop the native launcher before using port 8080. Compose retains the database across restarts. Use distinct job IDs or a new Compose project name for a fresh volume. Avoid exposing this unauthenticated development cluster to other networks.

## Scope

- Registered filter, map and keyBy functions, tumbling sum/count and a two-input interval inner join. Example input is one JSON object per line with event_time_ms and payload.
- A single trusted coordinator schedules fixed parallelism. Checkpoint artifacts, SQLite and file output need a shared durable directory. Source prefixes must remain unchanged.
- The committed-output checks compare main records by ID and value. Late and invalid streams have separate integration tests. Replay guarantees do not extend to arbitrary HTTP side effects or storage loss.
- No production authentication, replicated coordinator, Kafka connector, live rescaling or arbitrary user-code upload. Keep the service local and load trusted job files only. Queue byte limits use estimated envelope sizes and do not bound the full process heap.
- See docs/STATUS.md for testing evidence and docs/API_CONTRACT.md for the HTTP interface.
