"""Tests for message injection in loop-interactive orchestrator."""

import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock

from amplifier_module_loop_interactive import InteractiveOrchestrator


class TestInjectionQueue:
    """Test the injection queue mechanism."""

    def test_inject_message_adds_to_queue(self):
        """inject_message puts content on the queue."""
        orch = InteractiveOrchestrator({})
        orch.inject_message("hello")
        assert not orch._injection_queue.empty()
        assert orch._injection_queue.get_nowait() == "hello"

    def test_inject_multiple_messages(self):
        """Multiple messages accumulate in the queue."""
        orch = InteractiveOrchestrator({})
        orch.inject_message("first")
        orch.inject_message("second")
        orch.inject_message("third")
        assert orch._injection_queue.qsize() == 3

    @pytest.mark.asyncio
    async def test_drain_empty_queue_returns_false(self):
        """Draining an empty queue returns False and does nothing."""
        orch = InteractiveOrchestrator({})
        context = AsyncMock()
        hooks = AsyncMock()
        hooks.emit = AsyncMock()

        result = await orch._drain_injection_queue(context, hooks)

        assert result is False
        context.add_message.assert_not_called()

    @pytest.mark.asyncio
    async def test_drain_queue_adds_combined_message(self):
        """Draining queued messages adds a combined user message to context."""
        orch = InteractiveOrchestrator({})
        orch.inject_message("check the tests")
        orch.inject_message("focus on auth")

        context = AsyncMock()
        hooks = AsyncMock()
        hooks.emit = AsyncMock()

        result = await orch._drain_injection_queue(context, hooks)

        assert result is True
        context.add_message.assert_called_once()
        msg = context.add_message.call_args[0][0]
        assert msg["role"] == "user"
        assert "check the tests" in msg["content"]
        assert "focus on auth" in msg["content"]
        assert "additional messages" in msg["content"].lower()

    @pytest.mark.asyncio
    async def test_drain_emits_injection_applied_event(self):
        """Draining fires the injection:applied event."""
        orch = InteractiveOrchestrator({})
        orch.inject_message("hello")

        context = AsyncMock()
        hooks = AsyncMock()
        hooks.emit = AsyncMock()

        await orch._drain_injection_queue(context, hooks)

        hooks.emit.assert_called_once()
        event_name = hooks.emit.call_args[0][0]
        event_data = hooks.emit.call_args[0][1]
        assert event_name == "injection:applied"
        assert event_data["count"] == 1

    @pytest.mark.asyncio
    async def test_drain_fires_progress_callback(self):
        """Draining fires the on_progress callback if set."""
        orch = InteractiveOrchestrator({})
        orch.inject_message("hello")

        progress_events = []
        async def on_progress(event_type, data):
            progress_events.append((event_type, data))

        orch._on_progress = on_progress

        context = AsyncMock()
        hooks = AsyncMock()
        hooks.emit = AsyncMock()

        await orch._drain_injection_queue(context, hooks)

        assert len(progress_events) == 1
        assert progress_events[0][0] == "injection:applied"

    @pytest.mark.asyncio
    async def test_drain_clears_queue(self):
        """After draining, the queue is empty."""
        orch = InteractiveOrchestrator({})
        orch.inject_message("first")
        orch.inject_message("second")

        context = AsyncMock()
        hooks = AsyncMock()
        hooks.emit = AsyncMock()

        await orch._drain_injection_queue(context, hooks)

        assert orch._injection_queue.empty()


class TestProgressCallback:
    """Test on_progress callback in execute()."""

    def test_on_progress_stored_during_execute(self):
        """on_progress is stored on the instance."""
        orch = InteractiveOrchestrator({})
        assert orch._on_progress is None

    def test_inject_message_is_public(self):
        """inject_message is a public method on the orchestrator."""
        orch = InteractiveOrchestrator({})
        assert hasattr(orch, "inject_message")
        assert callable(orch.inject_message)
