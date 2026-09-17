"""Phase 0 smoke test: the toolchain and package layout are wired correctly.

Real domain tests arrive in Phase 1. This exists so CI has something green to run
and so an accidental break in the package layout is caught immediately.
"""

import importlib


def test_core_package_importable() -> None:
    assert importlib.import_module("core") is not None


def test_services_packages_importable() -> None:
    for name in ("api", "outbox_relay", "engine", "settlement", "marketdata", "reconciler"):
        assert importlib.import_module(f"services.{name}") is not None
