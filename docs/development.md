# Development

## Tests and checks

```bash
cargo test --workspace
pytest
cargo +nightly miri test -p wsx-core
cargo +nightly fuzz run ring_consumer
python bench/run.py
```

## Example app

`examples/chat` uses Django REST framework for HTTP and wsx for realtime, sharing the session cookie.

## Documentation

The pages in `docs/` are the source. `README.MD` is generated from them, so edit the pages and then run:

```bash
python scripts/build_readme.py
pip install -r docs/requirements.txt
mkdocs build --strict
```

`mkdocs.yml` and `.readthedocs.yaml` are ready for importing the repository into Read the Docs.

## Known limitations

- Linux-only hardening (memfd sealing) was written on macOS and is untested on Linux.
- Rate limits and idempotency keys are per worker.

## License

Apache-2.0.
