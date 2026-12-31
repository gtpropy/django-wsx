# Installation

## Requirements

- Python 3.11 or newer.
- A Rust toolchain (`cargo`), because wsx is currently built from source. It is not on PyPI yet.
- macOS or Linux.

The only mandatory Python dependency is `msgspec`. The distribution is called `django-wsx`; you import it as
`wsx`. Django is optional.

## Build from source

From a checkout of the repository:

```bash
uv venv
source .venv/bin/activate
uv pip install maturin
maturin develop --release                 # builds the Python package and its native extension
cargo build --release -p wsx-gateway      # builds the gateway binary
```

## Optional extras

| Extra | Installs | Needed for |
|---|---|---|
| `django` | Django 4.2+ | `wsx.contrib.django` and the Django ORM backend |
| `sqlalchemy` | SQLAlchemy | `SQLAlchemyBackend` |
| `client` | websockets | the Python client |
| `server` | uvicorn | the `--reference` server |
| `dev` | test tooling | working on wsx itself |

For example: `uv pip install -e ".[django,client,server]"`.

## Finding the gateway

`python -m wsx run` looks for `wsx-gateway` in this order of places: the `WSX_GATEWAY` environment variable,
your `PATH`, and the repository's `target/` directory. You can also pass `--gateway /path/to/wsx-gateway`.

If you do not want to build or run the gateway, use `--reference`.

## Check the installation

```bash
python -c "import wsx"
python -m wsx --help
```

If something fails, see [Troubleshooting](troubleshooting.md).
