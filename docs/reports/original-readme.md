# StreamForge

Distributed real-time stream processing engine in Go, built from scratch following the StreamForge Engineering Blueprint.

## Repository Layout

```text
streamforge/
├── cmd/
│   ├── streamforge/      # CLI: submit, inspect, validate, run, verify
│   ├── coordinator/      # Job manager and control RPC
│   └── worker/           # Task execution service
├── internal/
│   ├── graph/            # DAG, validation, physical planning
│   ├── runtime/          # Mailbox, routing, lifecycle
│   ├── operators/        # map, filter, keyBy, window, join
│   ├── eventtime/        # Watermarks, timers, lateness
│   ├── transport/        # Bounded local and gRPC channels
│   ├── state/            # Backend and serialization
│   ├── checkpoint/       # Barrier logic and manifests
│   ├── source/           # Replayable log and generator
│   ├── sink/             # Prepared chunks and commit reader
│   └── metrics/          # Counters, gauges, histograms
├── api/proto/            # Wire and control service definitions
├── examples/             # Sample job YAMLs and fixtures
├── tests/                # Integration, fault-injection, and oracle tests
├── deploy/               # Docker Compose and container configs
├── docs/                 # Blueprint, ADRs, status tracker, and reports
│   └── reports/          # Progress, test, and benchmark reports
└── dashboard/            # Optional React/TypeScript live DAG UI
```

## Documentation & Reports

All project reports, status checklists, and engineering logs are stored in [`docs/reports/`](docs/reports/README.md).
