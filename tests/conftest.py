import sys
from functools import partial
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from gateways import PythonGateway, RustGateway, build_rust  # noqa: E402

_rust_ok: bool | None = None

NO_GIL = not getattr(sys, "_is_gil_enabled", lambda: True)()
NO_GIL_SQLA = "SQLAlchemy's asyncio layer (greenlet) segfaults on free-threaded CPython 3.14t"


def rust_available() -> bool:
    global _rust_ok
    if _rust_ok is None:
        _rust_ok = build_rust()
    return _rust_ok


@pytest.fixture(params=["python", "rust-uds", "rust-ring"])
def serve(request):
    """Factory: ``async with serve(app) as srv`` runs ``app`` behind each gateway/transport."""
    if request.param == "python":
        return PythonGateway
    if not rust_available():
        pytest.skip("cargo / gateway binary unavailable")
    return partial(RustGateway, transport=request.param.split("-")[1])


@pytest.fixture(params=["uds", "ring"])
def rust(request):
    """The Rust gateway with each worker transport."""
    if not rust_available():
        pytest.skip("cargo / gateway binary unavailable")
    return partial(RustGateway, transport=request.param)


@pytest.fixture
def rust_uds():
    """For tests that hand-roll the Unix-socket link protocol."""
    if not rust_available():
        pytest.skip("cargo / gateway binary unavailable")
    return partial(RustGateway, transport="uds")


@pytest.fixture
def rust_ring():
    if not rust_available():
        pytest.skip("cargo / gateway binary unavailable")
    return partial(RustGateway, transport="ring")


@pytest.fixture(params=["memory", "django", "sqlalchemy"])
def world(request):
    from worlds import DjangoWorld, MemoryWorld, SqlaWorld

    if request.param == "sqlalchemy" and NO_GIL:
        pytest.skip(NO_GIL_SQLA)

    w = {"memory": MemoryWorld, "django": DjangoWorld, "sqlalchemy": SqlaWorld}[request.param]()
    yield w
    w.close()


@pytest.fixture
def app(world):
    return world.make()


@pytest.fixture
def alice(world):
    return world.alice


@pytest.fixture
def bob(world):
    return world.bob


@pytest.fixture
def root(world):
    return world.root
