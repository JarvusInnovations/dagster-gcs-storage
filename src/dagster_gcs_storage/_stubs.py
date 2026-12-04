"""Helpers for marking unimplemented storage methods."""

from __future__ import annotations

import functools

STUB_ATTR = "__gcs_storage_stub__"


class NotSupportedByGCSStorage(NotImplementedError):
    """Raised by methods the bucket backend deliberately does not implement."""


def _make_stub(cls_name: str, name: str, reason: str):
    def stub(self, *args, **kwargs):
        raise NotSupportedByGCSStorage(f"{cls_name}.{name}: {reason}")

    stub.__name__ = name
    setattr(stub, STUB_ATTR, reason)
    return stub


def stub(reason: str):
    """Decorator: replace a method body with a NotSupportedByGCSStorage stub."""

    def deco(fn):
        @functools.wraps(fn)
        def wrapper(self, *args, **kwargs):
            raise NotSupportedByGCSStorage(f"{type(self).__name__}.{fn.__name__}: {reason}")

        setattr(wrapper, STUB_ATTR, reason)
        return wrapper

    return deco


def fill_abstract_with_stubs(cls):
    """Class decorator: any abstract method still unimplemented becomes a stub."""
    for name in list(getattr(cls, "__abstractmethods__", ())):
        setattr(cls, name, _make_stub(cls.__name__, name, "not implemented yet"))
    cls.__abstractmethods__ = frozenset()
    return cls


def list_stubs(cls) -> dict[str, str]:
    out = {}
    for name in dir(cls):
        attr = getattr(cls, name, None)
        reason = getattr(attr, STUB_ATTR, None)
        if reason is not None:
            out[name] = reason
    return dict(sorted(out.items()))
