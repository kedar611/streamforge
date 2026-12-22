# StreamForge Implementation Status

> Last updated: 2026-12-21

## Functional Requirements (Blueprint Page 02)

- [ ] **F01** Ingest events (partitioned JSONL, replay from saved offsets)
- [ ] **F02** Dataflow API (`map`, `filter`, `keyBy`, tumbling window, `aggregate`, bounded inner join, `sink`)
- [ ] **F03** Event-time (watermark progress, configurable lateness, late side output)
- [ ] **F04** Parallel workers (stable key partitioning, coordinator task assignment)
- [ ] **F05** State and recovery (keyed state snapshots, timers, watermarks, source offsets, aligned barriers)
- [ ] **F06** Output correctness (committed checkpoint manifests, baseline comparison)
- [ ] **F07** Backpressure (bounded queues, slow producers under overloaded consumer)
- [ ] **F08** Operations (CLI, job status, metrics, checkpoint history, worker failure detection)

## 16-Week Roadmap (Blueprint Page 23)

- [ ] **Week 1:** Requirements, **[✓] repo**, Go concurrency practice, event format, fixture generator
- [ ] **Week 2:** Logical DAG, validation, operator interfaces, local channels
- [ ] **Week 3:** Local runtime, map, filter, and keyBy
- [ ] **Week 4:** Watermarks, timers, tumbling windows, late side output
- [ ] **Week 5:** Bounded two-stream join, state interfaces
- [ ] **Week 6:** Snapshot serialization, restore, source offset replay
- [ ] **Week 7:** File sink staged output + atomic checkpoint manifest
- [ ] **Week 8:** Coordinator registration, job/task lifecycle, heartbeats
- [ ] **Week 9:** gRPC channels, routing, remote execution
- [ ] **Week 10:** Distributed checkpoint barriers and alignment
- [ ] **Week 11:** Fenced job recovery and worker kill tests
- [ ] **Week 12:** Bounded buffers, slow-sink backpressure, timeout
- [ ] **Week 13:** Metrics, CLI, and optional dashboard
- [ ] **Week 14:** Stress, fault matrix, and benchmarks
- [ ] **Week 15:** Docker Compose, documentation, sample pipelines
- [ ] **Week 16:** End-to-end rehearsal, final report, recording, and release

## Definition of Done (Blueprint Page 26)

- [x] Repository layout & `docs/reports/` folder created
- [x] Setup `README.md` created
- [ ] Source code, CI tests, example job YAMLs, typed wire protocol, ADRs, documented APIs
- [ ] Three independent worker processes + coordinator + repeatable deployment + test fixtures + independent oracle
- [ ] Window/late-data/join tests, aligned checkpoint & replay tests, committed-output verifier, kill-worker demo
- [ ] Measured benchmark report, failure-recovery logs, architecture diagram, known limitations, license
