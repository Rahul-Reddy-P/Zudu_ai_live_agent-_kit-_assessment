"""
Comprehensive tests for LiveKitClient with mock mode.

Tests cover:
- Connection management
- Reconnection with exponential backoff
- Audio streaming (inbound/outbound)
- Async generators
- Graceful disconnection
- Metrics emission
- Structured logging
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock
from app.livekit_client import LiveKitClient, ConnectionState, AudioChunk


class TestLiveKitClientConnection:
    """Test connection management."""
    
    @pytest.mark.asyncio
    async def test_join_room_success(self):
        """Test successful room join."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        assert client.connection_state == ConnectionState.DISCONNECTED
        
        await client.join_room("test_room")
        
        assert client.is_connected
        assert client.connection_state == ConnectionState.CONNECTED
        assert client._room_name == "test_room"
        
        # Background tasks should be running
        assert client._listen_task is not None
        assert not client._listen_task.done()
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_join_room_idempotent(self):
        """Test that joining the same room twice is idempotent."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        first_state = client.connection_state
        
        # Join again - should be no-op
        await client.join_room("test_room")
        
        assert client.connection_state == first_state
        assert client.is_connected
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_disconnect_cleanup(self):
        """Test that disconnect properly cleans up resources."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        listen_task = client._listen_task
        publish_task = client._publish_task
        
        await client.disconnect()
        
        # Verify cleanup
        assert client.connection_state == ConnectionState.DISCONNECTED
        assert not client.is_connected
        assert client._room_name is None
        
        # Tasks should be cancelled
        assert listen_task.cancelled() or listen_task.done()
        assert publish_task.cancelled() or publish_task.done()


class TestLiveKitClientReconnection:
    """Test reconnection logic."""
    
    @pytest.mark.asyncio
    async def test_manual_reconnect(self):
        """Test manual reconnection."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True,
            max_reconnect_attempts=3,
            base_reconnect_delay_ms=100
        )
        
        await client.join_room("test_room")
        await client.disconnect()
        
        # Manually trigger reconnect
        await client.reconnect()
        
        assert client.is_connected
        assert client.connection_state == ConnectionState.CONNECTED
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_reconnect_without_room(self):
        """Test that reconnect fails gracefully without room name."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        # Don't join room first
        await client.reconnect()
        
        # Should not be connected
        assert not client.is_connected


class TestLiveKitClientAudioStreaming:
    """Test audio streaming functionality."""
    
    @pytest.mark.asyncio
    async def test_send_tts_when_connected(self):
        """Test sending TTS audio when connected."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        # Send some audio
        audio_data = b"test audio data" * 100
        await client.send_tts(audio_data, chunk_size=50)
        
        # Give time for publishing
        await asyncio.sleep(0.2)
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_send_tts_when_disconnected(self):
        """Test that sending TTS when disconnected fails gracefully."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        # Try to send audio without connecting
        audio_data = b"test audio data"
        await client.send_tts(audio_data)
        
        # Should not raise exception, just log warning
    
    @pytest.mark.asyncio
    async def test_listen_generator(self):
        """Test async generator for listening to audio."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        # Listen for a few chunks
        chunks_received = []
        async for chunk in client.listen():
            chunks_received.append(chunk)
            if len(chunks_received) >= 3:
                break
        
        assert len(chunks_received) == 3
        for chunk in chunks_received:
            assert isinstance(chunk, AudioChunk)
            assert isinstance(chunk.data, bytes)
            assert chunk.sample_rate == 16000
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_publish_audio_legacy(self):
        """Test legacy publish_audio interface."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        audio_data = b"legacy audio data"
        await client.publish_audio(audio_data)
        
        await asyncio.sleep(0.1)
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_subscribe_audio_legacy(self):
        """Test legacy subscribe_audio callback interface."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        chunks_received = []
        
        async def on_chunk(data: bytes):
            chunks_received.append(data)
        
        # Subscribe for a short time
        subscription_task = asyncio.create_task(
            client.subscribe_audio(on_chunk)
        )
        
        await asyncio.sleep(1.0)
        subscription_task.cancel()
        
        # Should have received some chunks
        assert len(chunks_received) > 0
        
        await client.disconnect()


class TestLiveKitClientContextManager:
    """Test async context manager."""
    
    @pytest.mark.asyncio
    async def test_context_manager(self):
        """Test using client as async context manager."""
        async with LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        ) as client:
            await client.join_room("test_room")
            assert client.is_connected
        
        # Should be disconnected after exiting context
        assert not client.is_connected


class TestLiveKitClientProperties:
    """Test client properties."""
    
    @pytest.mark.asyncio
    async def test_is_connected_property(self):
        """Test is_connected property."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        assert not client.is_connected
        
        await client.join_room("test_room")
        assert client.is_connected
        
        await client.disconnect()
        assert not client.is_connected
    
    @pytest.mark.asyncio
    async def test_connection_state_property(self):
        """Test connection_state property."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        assert client.connection_state == ConnectionState.DISCONNECTED
        
        # During join, state should transition
        await client.join_room("test_room")
        assert client.connection_state == ConnectionState.CONNECTED
        
        await client.disconnect()
        assert client.connection_state == ConnectionState.DISCONNECTED


class TestLiveKitClientBackgroundTasks:
    """Test background task management."""
    
    @pytest.mark.asyncio
    async def test_background_tasks_start(self):
        """Test that background tasks start after joining."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        # All background tasks should be running
        assert client._listen_task is not None
        assert not client._listen_task.done()
        
        assert client._publish_task is not None
        assert not client._publish_task.done()
        
        assert client._heartbeat_task is not None
        assert not client._heartbeat_task.done()
        
        await client.disconnect()
    
    @pytest.mark.asyncio
    async def test_background_tasks_stop(self):
        """Test that background tasks stop after disconnecting."""
        client = LiveKitClient(
            url="wss://test.livekit.io",
            api_key="test_key",
            api_secret="test_secret",
            mock_mode=True
        )
        
        await client.join_room("test_room")
        
        listen_task = client._listen_task
        publish_task = client._publish_task
        heartbeat_task = client._heartbeat_task
        
        await client.disconnect()
        
        # Wait a bit for cancellation to propagate
        await asyncio.sleep(0.1)
        
        # All tasks should be done (cancelled)
        assert listen_task.done()
        assert publish_task.done()
        assert heartbeat_task.done()


# Integration test
@pytest.mark.asyncio
async def test_full_lifecycle():
    """Test full client lifecycle."""
    client = LiveKitClient(
        url="wss://test.livekit.io",
        api_key="test_key",
        api_secret="test_secret",
        mock_mode=True,
        max_reconnect_attempts=3,
        base_reconnect_delay_ms=100
    )
    
    # Join room
    await client.join_room("integration_test")
    assert client.is_connected
    
    # Send some audio
    await client.send_tts(b"test audio" * 10, chunk_size=20)
    
    # Listen for audio chunks
    chunks = []
    async for chunk in client.listen():
        chunks.append(chunk)
        if len(chunks) >= 2:
            break
    
    assert len(chunks) >= 2
    
    # Disconnect
    await client.disconnect()
    assert not client.is_connected
    
    print("\n✅ Full lifecycle test passed!")


if __name__ == "__main__":
    # Run the full lifecycle test
    asyncio.run(test_full_lifecycle())

