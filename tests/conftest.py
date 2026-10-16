import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from gateways import PythonGateway, RustGateway, build_rust  # noqa: E402

_rust_ok: bool | None = None


def rust_available() -> bool:
    global _rust_ok
    if _rust_ok is None:
        _rust_ok = build_rust()
    return _rust_ok


@pytest.fixture(params=["python", "rust"])
def serve(request):
    """Factory: ``async with serve(app) as srv`` runs ``app`` behind each gateway."""
    if request.param == "rust" and not rust_available():
        pytest.skip("cargo / gateway binary unavailable")
    return PythonGateway if request.param == "python" else RustGateway


@pytest.fixture
def rust():
    if not rust_available():
        pytest.skip("cargo / gateway binary unavailable")
    return RustGateway
