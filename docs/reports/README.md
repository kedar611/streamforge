# Evidence and design history

- go-test.txt and go-race.txt contain Go package results from the release checks.
- recovery-demo.txt and verification.json record a process failure and independent comparison of committed rows.
- benchmark.txt records one timed iteration per parallelism level. Reproduce with go test -run '^$' -bench BenchmarkWindow -benchtime=1x ./internal/localrun.
- The original setup report, annotated PDF, extracted text, original status and original README are historical inputs. See ../STATUS.md for the handoff.
