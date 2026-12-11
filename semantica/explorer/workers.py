"""Worker submits that keep the request context on Python 3.10.

CPython 3.10 ``asyncio.to_thread`` does not copy contextvars, and a raw
executor submit never does. The mutation bridge reads the caller stamp
from a contextvar on the worker that performs the write.
"""

from __future__ import annotations

import asyncio
import contextvars
from typing import Any, Callable

_submit = asyncio.to_thread


async def to_thread(func: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    """Run ``func`` on a worker inside a copy of the caller's context."""
    ctx = contextvars.copy_context()
    return await _submit(ctx.run, func, *args, **kwargs)


def install_worker_context() -> None:
    """Make ``asyncio.to_thread`` use :func:`to_thread`."""
    if asyncio.to_thread is to_thread:
        return
    asyncio.to_thread = to_thread
