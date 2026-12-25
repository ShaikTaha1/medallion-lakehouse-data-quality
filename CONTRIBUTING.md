# Contributing

1. Fork the repository and create a feature branch from `main`.
2. Keep runtime dependencies at zero unless discussed in an issue/ADR first.
3. Run the test suite and CLI smoke check before opening a PR:
   ```bash
   python3 -m unittest discover -s tests -v
   python3 -m lakehouse.cli run --input-dir data/batches --db /tmp/lh.db --report-dir /tmp/reports
   ```
4. If changing architecture or quality-gate semantics, add or update an ADR in `docs/`.
