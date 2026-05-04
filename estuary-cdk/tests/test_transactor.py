import asyncio
import io

import pytest

from estuary_cdk.capture.transactor import Transactor


def _buffer(payload: bytes = b"hello\n") -> io.BytesIO:
    """Build a buffer positioned at 0 for emit_from_buffer to drain."""
    buf = io.BytesIO()
    _ = buf.write(payload)
    _ = buf.seek(0)
    return buf


class TestTransactor:
    @pytest.mark.asyncio
    async def test_commit_writes_to_output(self):
        output = io.BytesIO()
        transactor = Transactor(output)

        await transactor.commit(_buffer(b"line\n"), None)

        assert output.getvalue() == b"line\n"

    @pytest.mark.asyncio
    async def test_blocking_commit_completes_after_ack(self):
        output = io.BytesIO()
        transactor = Transactor(output)

        completion = asyncio.get_running_loop().create_future()
        await transactor.commit(_buffer(), completion)

        assert not completion.done()

        transactor.deliver_ack(1)
        await asyncio.wait_for(completion, timeout=1.0)

    @pytest.mark.asyncio
    async def test_partial_ack_resolves_only_first_slot(self):
        output = io.BytesIO()
        transactor = Transactor(output)

        first = asyncio.get_running_loop().create_future()
        second = asyncio.get_running_loop().create_future()

        await transactor.commit(_buffer(b"a\n"), first)
        await transactor.commit(_buffer(b"b\n"), second)

        transactor.deliver_ack(1)
        await asyncio.wait_for(first, timeout=1.0)
        assert not second.done()

        transactor.deliver_ack(1)
        await asyncio.wait_for(second, timeout=1.0)

    @pytest.mark.asyncio
    async def test_drain_order_mixed_slots(self):
        """Three checkpoints — blocking, fire-and-forget, blocking — drain in
        FIFO order. Two ACKs resolve the first blocking future and consume
        the fire-and-forget slot; the third blocking future stays pending
        until a later ACK arrives."""
        output = io.BytesIO()
        transactor = Transactor(output)

        first = asyncio.get_running_loop().create_future()
        third = asyncio.get_running_loop().create_future()

        await transactor.commit(_buffer(b"a\n"), first)
        await transactor.commit(_buffer(b"b\n"), None)
        await transactor.commit(_buffer(b"c\n"), third)

        transactor.deliver_ack(2)
        await asyncio.wait_for(first, timeout=1.0)
        assert not third.done(), "third slot must not resolve until its own ACK"

        transactor.deliver_ack(1)
        await asyncio.wait_for(third, timeout=1.0)

    @pytest.mark.asyncio
    async def test_ack_without_pending_checkpoint_raises(self):
        output = io.BytesIO()
        transactor = Transactor(output)

        with pytest.raises(RuntimeError, match="only 0 are pending"):
            transactor.deliver_ack(1)

    @pytest.mark.asyncio
    async def test_ack_exceeding_pending_count_raises(self):
        output = io.BytesIO()
        transactor = Transactor(output)

        await transactor.commit(_buffer(), None)
        with pytest.raises(RuntimeError, match="only 1 are pending"):
            transactor.deliver_ack(2)

    @pytest.mark.asyncio
    async def test_deliver_zero_is_noop(self):
        output = io.BytesIO()
        transactor = Transactor(output)

        completion = asyncio.get_running_loop().create_future()
        await transactor.commit(_buffer(), completion)

        transactor.deliver_ack(0)
        assert not completion.done()

        transactor.deliver_ack(1)
        await asyncio.wait_for(completion, timeout=1.0)

    @pytest.mark.asyncio
    async def test_reusable_after_full_drain(self):
        """After a full commit/ack/drain cycle, the Transactor accepts new
        commits and drains them correctly."""
        output = io.BytesIO()
        transactor = Transactor(output)

        first = asyncio.get_running_loop().create_future()
        await transactor.commit(_buffer(b"a\n"), first)
        transactor.deliver_ack(1)
        await asyncio.wait_for(first, timeout=1.0)

        second = asyncio.get_running_loop().create_future()
        await transactor.commit(_buffer(b"b\n"), second)
        transactor.deliver_ack(1)
        await asyncio.wait_for(second, timeout=1.0)
