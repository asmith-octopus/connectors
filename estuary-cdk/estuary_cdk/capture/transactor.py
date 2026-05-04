import asyncio
from collections import deque
from typing import BinaryIO

from ._emit import emit_from_buffer


class Transactor:
    """
    Coordinates stdout writes and pairs each emitted checkpoint with the
    Acknowledge message that Flow returns once the checkpoint is durably
    persisted.

    The Transactor is constructed when at least one binding requires Flow's
    explicit Acknowledge protocol. Pull-API-only captures bypass it entirely.

    Every committed checkpoint registers a slot in the pending FIFO. Webhook
    callers register an asyncio.Future and await it, so they only proceed
    once Flow has confirmed the checkpoint. Pull-API callers register `None`
    and continue immediately, but their slots still need to be drained as
    ACKs arrive so the FIFO stays aligned with Flow's ACK count.
    """

    def __init__(self, output: BinaryIO):
        self._output: BinaryIO = output
        self._emit_lock: asyncio.Lock = asyncio.Lock()
        self._pending: deque[asyncio.Future[None] | None] = deque()

    async def commit(
        self,
        buffer: BinaryIO,
        completion: asyncio.Future[None] | None,
    ) -> None:
        """Emit `buffer` (already containing captured + checkpoint bytes) to
        stdout, then register `completion` in the pending FIFO. `completion`
        is None for fire-and-forget callers."""
        async with self._emit_lock:
            await emit_from_buffer(buffer, self._output)
            self._pending.append(completion)

    def deliver_ack(self, count: int) -> None:
        """Forward an Acknowledge.checkpoints count from Flow, draining the
        first `count` pending slots and resolving their completion futures."""
        if count == 0:
            return

        if count > len(self._pending):
            raise RuntimeError(
                f"received ACK for {count} checkpoint(s) but only {len(self._pending)} are pending"
            )

        for _ in range(count):
            slot = self._pending.popleft()
            if slot is not None and not slot.done():
                slot.set_result(None)
