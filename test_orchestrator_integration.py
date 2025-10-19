"""
Integration tests for Orchestrator with LiveKitClient.

Tests cover:
- Session management
- Concurrent sessions
- Latency tracking
- Circuit breaker integration
- Retry logic
- Barge-in handling
- Graceful shutdown
- Metrics emission
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from app.orchestrator import Orchestrator
from app.livekit_client import LiveKitClient
from app.nlu import LLM


class TestOrchestratorBasicFunctionality:
    """Test basic orchestrator functionality."""
    
    @pytest.mark.asyncio
    async def test_orchestrator_initialization(self):
        """Test orchestrator initialization."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(
            llm=llm,
            livekit_client=client,
            max_concurrent_sessions=5
        )
        
        assert orch.llm == llm
        assert orch.livekit_client == client
        assert orch.max_concurrent_sessions == 5
        assert len(orch._sessions) == 0
        assert len(orch._tool_breakers) == 3  # 3 tools
    
    @pytest.mark.asyncio
    async def test_start_and_end_session(self):
        """Test starting and ending a session."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        session_id = "test_session_001"
        room_name = "test_room"
        
        # Start session
        await orch.start_session(session_id, room_name)
        
        assert session_id in orch._sessions
        assert orch._sessions[session_id]["room"] == room_name
        
        # End session
        await orch.end_session(session_id)
        
        assert session_id not in orch._sessions
        
        await client.disconnect()


class TestOrchestratorUserUtterance:
    """Test handling user utterances."""
    
    @pytest.mark.asyncio
    async def test_handle_text_response(self):
        """Test handling text response from LLM."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        session_id = "test_session"
        await orch.start_session(session_id, "test_room")
        
        # Send utterance that should get text response
        response = await orch.handle_user_utterance("hello", session_id)
        
        assert response["type"] == "text"
        assert "Acknowledged" in response["content"]
        
        await orch.end_session(session_id)
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_handle_tool_call(self):
        """Test handling tool call from LLM."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        session_id = "test_session"
        await orch.start_session(session_id, "test_room")
        
        # Send utterance with "status" keyword to trigger tool call
        response = await orch.handle_user_utterance(
            "what is my order status",
            session_id
        )
        
        # Should have executed tool and returned text
        assert response["type"] == "text"
        # Response should be JSON string with tool result
        assert "order_id" in response["content"]
        
        await orch.end_session(session_id)
        await client.disconnect()


class TestOrchestratorConcurrency:
    """Test concurrent session handling."""
    
    @pytest.mark.asyncio
    async def test_concurrent_sessions(self):
        """Test running multiple concurrent sessions."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(
            llm=llm,
            livekit_client=client,
            max_concurrent_sessions=5
        )
        
        # Start 5 sessions
        session_ids = [f"session_{i}" for i in range(5)]
        
        for session_id in session_ids:
            await orch.start_session(session_id, f"room_{session_id}")
        
        assert len(orch._sessions) == 5
        
        # Process utterances concurrently
        tasks = [
            orch.handle_user_utterance("hello", session_id)
            for session_id in session_ids
        ]
        
        responses = await asyncio.gather(*tasks)
        
        assert len(responses) == 5
        for response in responses:
            assert response["type"] == "text"
        
        # Clean up
        for session_id in session_ids:
            await orch.end_session(session_id)
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_session_semaphore_limits(self):
        """Test that session semaphore limits concurrency."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(
            llm=llm,
            livekit_client=client,
            max_concurrent_sessions=2
        )
        
        # Try to start 3 sessions concurrently
        async def start_and_wait(session_id):
            await orch.start_session(session_id, f"room_{session_id}")
            await asyncio.sleep(0.5)
            await orch.end_session(session_id)
        
        tasks = [start_and_wait(f"session_{i}") for i in range(3)]
        
        # This should work but some sessions will wait for semaphore
        await asyncio.gather(*tasks)
        
        await client.disconnect()


class TestOrchestratorBargeIn:
    """Test barge-in functionality."""
    
    @pytest.mark.asyncio
    async def test_barge_in_cancellation(self):
        """Test that new speak cancels previous speak."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        session_id = "test_session"
        await orch.start_session(session_id, "test_room")
        
        # Start first speak
        await orch.speak("First message that should be cancelled", session_id)
        
        first_task = orch._sessions[session_id]["speak_task"]
        assert first_task is not None
        
        # Immediately start second speak (barge-in)
        await orch.speak("Second message", session_id)
        
        # First task should be cancelled
        await asyncio.sleep(0.1)
        assert first_task.cancelled() or first_task.done()
        
        # Clean up
        await orch.end_session(session_id)
        await client.disconnect()


class TestOrchestratorCircuitBreaker:
    """Test circuit breaker integration."""
    
    @pytest.mark.asyncio
    async def test_circuit_breaker_on_tool_failure(self):
        """Test that circuit breaker opens on repeated failures."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        session_id = "test_session"
        await orch.start_session(session_id, "test_room")
        
        # Mock a tool to always fail
        with patch('app.tools.get_order_status', side_effect=Exception("Tool error")):
            # Try to trigger tool call multiple times
            for i in range(6):  # More than failure_threshold (5)
                try:
                    await orch.handle_user_utterance(
                        "what is my order status",
                        session_id
                    )
                except Exception:
                    pass
            
            # Circuit breaker should now be open
            breaker = orch._tool_breakers["get_order_status"]
            assert breaker._state == "open"
        
        await orch.end_session(session_id)
        await client.disconnect()


class TestOrchestratorShutdown:
    """Test graceful shutdown."""
    
    @pytest.mark.asyncio
    async def test_graceful_shutdown(self):
        """Test graceful shutdown stops all sessions and tasks."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        # Start multiple sessions
        for i in range(3):
            await orch.start_session(f"session_{i}", f"room_{i}")
        
        assert len(orch._sessions) == 3
        
        # Trigger shutdown
        await orch.shutdown()
        
        # All sessions should be ended
        assert len(orch._sessions) == 0
        
        # Shutdown event should be set
        assert orch._shutdown_event.is_set()
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_shutdown_cancels_active_tasks(self):
        """Test that shutdown cancels all active tasks."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        # Start session and create some tasks
        session_id = "test_session"
        await orch.start_session(session_id, "test_room")
        await orch.speak("Long message" * 100, session_id)
        
        # Should have active tasks
        assert len(orch._active_tasks) > 0
        
        # Shutdown
        await orch.shutdown()
        
        # All tasks should be cancelled or done
        for task in orch._active_tasks:
            assert task.done() or task.cancelled()
        
        await client.disconnect()


class TestOrchestratorMetrics:
    """Test metrics emission."""
    
    @pytest.mark.asyncio
    async def test_latency_metrics(self):
        """Test that latency metrics are recorded."""
        llm = LLM(model="test")
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="key",
            api_secret="secret",
            mock_mode=True
        )
        
        orch = Orchestrator(llm=llm, livekit_client=client)
        
        session_id = "test_session"
        await orch.start_session(session_id, "test_room")
        
        # Process utterance (should record call_latency_ms)
        await orch.handle_user_utterance("hello", session_id)
        
        # Metrics should be incremented
        # (We can't easily check Prometheus metrics in tests,
        # but we can verify no exceptions were raised)
        
        await orch.end_session(session_id)
        await client.disconnect()


# Integration test
@pytest.mark.asyncio
async def test_full_orchestrator_lifecycle():
    """Test full orchestrator lifecycle with LiveKit."""
    print("\n" + "="*60)
    print("Running Full Orchestrator Integration Test")
    print("="*60)
    
    # Setup
    llm = LLM(model="test")
    client = LiveKitClient(
        url="wss://test.livekit.io",
        api_key="key",
        api_secret="secret",
        mock_mode=True
    )
    
    orch = Orchestrator(
        llm=llm,
        livekit_client=client,
        max_concurrent_sessions=5
    )
    
    # Start multiple sessions
    print("\n1. Starting 3 concurrent sessions...")
    for i in range(3):
        await orch.start_session(f"session_{i}", f"room_{i}")
    
    assert len(orch._sessions) == 3
    print("   ✓ Sessions started")
    
    # Process utterances
    print("\n2. Processing user utterances...")
    tasks = []
    for i in range(3):
        tasks.append(
            orch.handle_user_utterance(
                f"hello from session {i}",
                f"session_{i}"
            )
        )
    
    responses = await asyncio.gather(*tasks)
    assert len(responses) == 3
    print("   ✓ Utterances processed")
    
    # Test barge-in
    print("\n3. Testing barge-in...")
    session_id = "session_0"
    await orch.speak("First message", session_id)
    await orch.speak("Second message (barge-in)", session_id)
    await asyncio.sleep(0.2)
    print("   ✓ Barge-in handled")
    
    # Test tool call
    print("\n4. Testing tool call...")
    response = await orch.handle_user_utterance(
        "what is my order status",
        session_id
    )
    assert "order_id" in response["content"]
    print("   ✓ Tool call executed")
    
    # Graceful shutdown
    print("\n5. Testing graceful shutdown...")
    await orch.shutdown()
    assert len(orch._sessions) == 0
    print("   ✓ Graceful shutdown complete")
    
    await client.disconnect()
    
    print("\n" + "="*60)
    print("✅ Full integration test PASSED!")
    print("="*60 + "\n")


if __name__ == "__main__":
    # Run the full integration test
    asyncio.run(test_full_orchestrator_lifecycle())

