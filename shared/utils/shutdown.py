"""Runs a service so that `docker stop` reaches its cleanup.

A container's first process ignores SIGTERM unless it asks for it. The services did not, so every stop waited out the grace period and was then
killed: no `finally` block ran, producers were not flushed and connections were not closed.
"""
import asyncio
import logging
import signal
import threading
from typing import Any, Callable, Coroutine, TypeVar

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("shared.shutdown")


async def _until_stopped(main: Coroutine[Any, Any, Any]) -> None:
    task = asyncio.current_task()
    assert task is not None
    asked = False

    def stop() -> None:
        nonlocal asked
        if not asked:                      # a second signal must not cancel the cleanup the first one started
            asked = True
            logger.info("SIGTERM received: stopping")
            task.cancel()

    try:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop)
    except (NotImplementedError, RuntimeError) as exc:
        swallowed("shared.shutdown.signal_handler", exc, logger)      # Windows has no loop signal handlers; the service runs as before
    try:
        await main
    except asyncio.CancelledError:
        if not asked:
            raise
        logger.info("Stopped cleanly")


T = TypeVar("T")


async def in_daemon_thread(fn: Callable[[], T]) -> T:
    """Like asyncio.to_thread, for a blocking call that cannot be interrupted and may run for minutes. The pool's threads are
    waited for at exit; this one is not, so a stop does not hang on it. Use it only where abandoning the call halfway is harmless."""
    loop = asyncio.get_running_loop()
    done: "asyncio.Future[T]" = loop.create_future()

    def settle(result: Any, error: Any) -> None:
        if done.done():
            return
        if error is None:
            done.set_result(result)
        else:
            done.set_exception(error)

    def work() -> None:
        try:
            result, error = fn(), None
        except BaseException as exc:                       # handed to the waiter, which raises it
            result, error = None, exc
        try:
            loop.call_soon_threadsafe(settle, result, error)
        except RuntimeError as exc:                        # the loop closed while this ran: the service is stopping
            swallowed("shared.shutdown.late_result", exc, logger)

    threading.Thread(target=work, daemon=True, name="abandonable-call").start()
    return await done


def run_service(main: Coroutine[Any, Any, Any]) -> None:
    """`asyncio.run`, with SIGTERM cancelling the service so that its cleanup runs."""
    asyncio.run(_until_stopped(main))


__all__ = ["in_daemon_thread", "run_service"]
