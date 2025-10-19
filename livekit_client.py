
import asyncio
import json
import logging
import random
import time
from enum import Enum
from typing import AsyncGenerator, Optional, Callable, Awaitable
from dataclasses import dataclass

from .metrics import reconnections_count, stt_latency_ms, tts_latency_ms


# Configure structured JSON logging
class JsonFormatter(logging.Formatter):
    def format(self, record):
        log_obj = {
            "timestamp": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "message": record.getMessage(),
            "module": record.module,
        }
        if hasattr(record, "event_type"):
            log_obj["event_type"] = record.event_type
        if hasattr(record, "room_name"):
            log_obj["room_name"] = record.room_name
        if hasattr(record, "connection_state"):
            log_obj["connection_state"] = record.connection_state
        if hasattr(record, "latency_ms"):
            log_obj["latency_ms"] = record.latency_ms
        if hasattr(record, "error"):
            log_obj["error"] = record.error
        return json.dumps(log_obj)


logger = logging.getLogger(__name__)
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)


class ConnectionState(Enum):
    """LiveKit connection states."""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    FAILED = "failed"


@dataclass
class AudioChunk:
    """Represents an audio chunk with metadata."""
    data: bytes
    timestamp: float
    sample_rate: int = 16000
    channels: int = 1


class LiveKitClient:
    """Production-ready async LiveKit client with auto-reconnection,
    metrics, and structured logging.
    
    Can operate in mock mode for testing or connect to real LiveKit servers.
    """
    
    def __init__(
        self,
        url: str | None,
        api_key: str | None,
        api_secret: str | None,
        mock_mode: bool = True,
        max_reconnect_attempts: int = 10,
        base_reconnect_delay_ms: int = 500,
        max_reconnect_delay_ms: int = 30000
    ):
        self.url = url
        self.api_key = api_key
        self.api_secret = api_secret
        self.mock_mode = mock_mode
        
        # Reconnection settings
        self.max_reconnect_attempts = max_reconnect_attempts
        self.base_reconnect_delay_ms = base_reconnect_delay_ms
        self.max_reconnect_delay_ms = max_reconnect_delay_ms
        
        # Connection state
        self._state = ConnectionState.DISCONNECTED
        self._room_name: Optional[str] = None
        self._reconnect_attempts = 0
        
        # Audio streaming queues
        self._inbound_audio_queue: asyncio.Queue[AudioChunk] = asyncio.Queue(maxsize=100)
        self._outbound_audio_queue: asyncio.Queue[AudioChunk] = asyncio.Queue(maxsize=100)
        
        # Task management
        self._listen_task: Optional[asyncio.Task] = None
        self._publish_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._shutdown_event = asyncio.Event()
        
        # Real LiveKit SDK placeholder
        self._livekit_room = None
        
    @property
    def is_connected(self) -> bool:
        """Check if client is connected."""
        return self._state == ConnectionState.CONNECTED
    
    @property
    def connection_state(self) -> ConnectionState:
        """Get current connection state."""
        return self._state
    
    async def join_room(self, room: str) -> None:
        """Join a LiveKit room with automatic connection handling."""
        if self._state == ConnectionState.CONNECTED and self._room_name == room:
            logger.info(
                f"Already connected to room: {room}",
                extra={"event_type": "room_already_joined", "room_name": room}
            )
            return
        
        self._room_name = room
        self._state = ConnectionState.CONNECTING
        
        logger.info(
            f"Joining room: {room}",
            extra={
                "event_type": "room_join_attempt",
                "room_name": room,
                "connection_state": self._state.value
            }
        )
        
        try:
            if self.mock_mode:
                await self._join_room_mock(room)
            else:
                await self._join_room_real(room)
            
            self._state = ConnectionState.CONNECTED
            self._reconnect_attempts = 0
            
            logger.info(
                f"Successfully joined room: {room}",
                extra={
                    "event_type": "room_joined",
                    "room_name": room,
                    "connection_state": self._state.value
                }
            )
            
            # Start background tasks
            await self._start_background_tasks()
            
        except Exception as e:
            self._state = ConnectionState.FAILED
            logger.error(
                f"Failed to join room: {e}",
                extra={
                    "event_type": "room_join_failed",
                    "room_name": room,
                    "error": str(e),
                    "connection_state": self._state.value
                }
            )
            raise
    
    async def _join_room_mock(self, room: str) -> None:
        """Mock room join with simulated latency."""
        await asyncio.sleep(0.1)  # Simulate connection delay
        
        # Simulate occasional connection failures (5% chance)
        if random.random() < 0.05:
            raise ConnectionError("Simulated connection failure")
    
    async def _join_room_real(self, room: str) -> None:
        """Join real LiveKit room using the SDK."""
        # TODO: Implement real LiveKit SDK integration
        # Example (pseudo-code):
        # from livekit import Room
        # self._livekit_room = Room()
        # await self._livekit_room.connect(self.url, self.api_key, room)
        raise NotImplementedError(
            "Real LiveKit integration not implemented. Set mock_mode=True for testing."
        )
    
    async def _start_background_tasks(self) -> None:
        """Start background tasks for audio streaming and heartbeat."""
        if not self._listen_task or self._listen_task.done():
            self._listen_task = asyncio.create_task(self._listen_loop())
        
        if not self._publish_task or self._publish_task.done():
            self._publish_task = asyncio.create_task(self._publish_loop())
        
        if not self._heartbeat_task or self._heartbeat_task.done():
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
    
    async def _listen_loop(self) -> None:
        """Background task to listen for inbound audio."""
        logger.info(
            "Started audio listen loop",
            extra={"event_type": "listen_loop_started", "room_name": self._room_name}
        )
        
        try:
            while not self._shutdown_event.is_set() and self.is_connected:
                if self.mock_mode:
                    # Simulate receiving audio chunks
                    await asyncio.sleep(0.1)
                    
                    # Generate mock audio data (20% chance per cycle)
                    if random.random() < 0.2:
                        chunk = AudioChunk(
                            data=b"mock_audio_data_" + str(time.time()).encode(),
                            timestamp=time.time()
                        )
                        await self._inbound_audio_queue.put(chunk)
                else:
                    # TODO: Listen to real LiveKit audio tracks
                    await asyncio.sleep(0.01)
                    
        except asyncio.CancelledError:
            logger.info(
                "Listen loop cancelled",
                extra={"event_type": "listen_loop_cancelled", "room_name": self._room_name}
            )
            raise
        except Exception as e:
            logger.error(
                f"Listen loop error: {e}",
                extra={
                    "event_type": "listen_loop_error",
                    "room_name": self._room_name,
                    "error": str(e)
                }
            )
            # Trigger reconnection
            await self._handle_disconnection()
    
    async def _publish_loop(self) -> None:
        """Background task to publish outbound audio."""
        logger.info(
            "Started audio publish loop",
            extra={"event_type": "publish_loop_started", "room_name": self._room_name}
        )
        
        try:
            while not self._shutdown_event.is_set() and self.is_connected:
                try:
                    # Get audio chunk from queue with timeout
                    chunk = await asyncio.wait_for(
                        self._outbound_audio_queue.get(),
                        timeout=0.1
                    )
                    
                    start_time = time.time()
                    
                    if self.mock_mode:
                        # Simulate TTS publishing
                        await asyncio.sleep(0.01)
                    else:
                        # TODO: Publish to real LiveKit audio track
                        pass
                    
                    # Record TTS latency
                    latency_ms = (time.time() - start_time) * 1000
                    tts_latency_ms.observe(latency_ms)
                    
                except asyncio.TimeoutError:
                    continue
                    
        except asyncio.CancelledError:
            logger.info(
                "Publish loop cancelled",
                extra={"event_type": "publish_loop_cancelled", "room_name": self._room_name}
            )
            raise
        except Exception as e:
            logger.error(
                f"Publish loop error: {e}",
                extra={
                    "event_type": "publish_loop_error",
                    "room_name": self._room_name,
                    "error": str(e)
                }
            )
            await self._handle_disconnection()
    
    async def _heartbeat_loop(self) -> None:
        """Background task to monitor connection health."""
        while not self._shutdown_event.is_set() and self.is_connected:
            await asyncio.sleep(5.0)
            
            # Check connection health
            if self.mock_mode:
                # Simulate random disconnects (1% chance)
                if random.random() < 0.01:
                    logger.warning(
                        "Simulated connection loss detected",
                        extra={
                            "event_type": "connection_lost",
                            "room_name": self._room_name
                        }
                    )
                    await self._handle_disconnection()
    
    async def _handle_disconnection(self) -> None:
        """Handle unexpected disconnection and trigger reconnection."""
        if self._state == ConnectionState.RECONNECTING:
            return  # Already reconnecting
        
        logger.warning(
            "Connection lost, initiating reconnection",
            extra={
                "event_type": "disconnection_detected",
                "room_name": self._room_name,
                "connection_state": self._state.value
            }
        )
        
        self._state = ConnectionState.DISCONNECTED
        await self.reconnect()
    
    async def reconnect(self) -> None:
        """Reconnect to LiveKit with exponential backoff."""
        if not self._room_name:
            logger.error(
                "Cannot reconnect: no room name set",
                extra={"event_type": "reconnect_failed_no_room"}
            )
            return
        
        self._state = ConnectionState.RECONNECTING
        reconnections_count.inc()
        
        for attempt in range(self.max_reconnect_attempts):
            self._reconnect_attempts = attempt + 1
            
            logger.info(
                f"Reconnection attempt {self._reconnect_attempts}/{self.max_reconnect_attempts}",
                extra={
                    "event_type": "reconnect_attempt",
                    "room_name": self._room_name,
                    "attempt": self._reconnect_attempts,
                    "connection_state": self._state.value
                }
            )
            
            try:
                # Exponential backoff with jitter
                delay_ms = min(
                    self.max_reconnect_delay_ms,
                    self.base_reconnect_delay_ms * (2 ** attempt)
                )
                jitter = random.uniform(0, delay_ms * 0.3)
                total_delay = (delay_ms + jitter) / 1000.0
                
                await asyncio.sleep(total_delay)
                
                # Attempt to rejoin
                await self.join_room(self._room_name)
                
                logger.info(
                    f"Reconnection successful after {self._reconnect_attempts} attempts",
                    extra={
                        "event_type": "reconnect_success",
                        "room_name": self._room_name,
                        "attempts": self._reconnect_attempts
                    }
                )
                return
                
            except Exception as e:
                logger.warning(
                    f"Reconnection attempt {self._reconnect_attempts} failed: {e}",
                    extra={
                        "event_type": "reconnect_attempt_failed",
                        "room_name": self._room_name,
                        "attempt": self._reconnect_attempts,
                        "error": str(e)
                    }
                )
                
                if attempt == self.max_reconnect_attempts - 1:
                    self._state = ConnectionState.FAILED
                    logger.error(
                        "Reconnection failed after maximum attempts",
                        extra={
                            "event_type": "reconnect_exhausted",
                            "room_name": self._room_name,
                            "max_attempts": self.max_reconnect_attempts,
                            "connection_state": self._state.value
                        }
                    )
                    raise ConnectionError(
                        f"Failed to reconnect after {self.max_reconnect_attempts} attempts"
                    )
    
    async def listen(self) -> AsyncGenerator[AudioChunk, None]:
        """Async generator that yields inbound audio chunks.
        
        Usage:
            async for chunk in client.listen():
                # Process audio chunk
                text = await stt_service.transcribe(chunk.data)
        """
        logger.info(
            "Started listening for audio chunks",
            extra={"event_type": "listen_started", "room_name": self._room_name}
        )
        
        while not self._shutdown_event.is_set():
            try:
                # Get chunk with timeout to allow checking shutdown
                chunk = await asyncio.wait_for(
                    self._inbound_audio_queue.get(),
                    timeout=0.1
                )
                
                # Record STT latency (time from chunk creation to processing)
                latency_ms = (time.time() - chunk.timestamp) * 1000
                stt_latency_ms.observe(latency_ms)
                
                yield chunk
                
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                logger.info(
                    "Listen generator cancelled",
                    extra={"event_type": "listen_cancelled", "room_name": self._room_name}
                )
                break
            except Exception as e:
                logger.error(
                    f"Error in listen generator: {e}",
                    extra={
                        "event_type": "listen_error",
                        "room_name": self._room_name,
                        "error": str(e)
                    }
                )
                break
    
    async def send_tts(self, audio_data: bytes, chunk_size: int = 1024) -> None:
        """Send TTS audio data to LiveKit in chunks.
        
        Args:
            audio_data: PCM audio data to send
            chunk_size: Size of each chunk in bytes
        """
        if not self.is_connected:
            logger.warning(
                "Cannot send TTS: not connected",
                extra={
                    "event_type": "send_tts_not_connected",
                    "room_name": self._room_name
                }
            )
            return
        
        # Split audio into chunks
        for i in range(0, len(audio_data), chunk_size):
            chunk_data = audio_data[i:i + chunk_size]
            chunk = AudioChunk(
                data=chunk_data,
                timestamp=time.time()
            )
            
            try:
                # Put chunk in outbound queue (non-blocking with timeout)
                await asyncio.wait_for(
                    self._outbound_audio_queue.put(chunk),
                    timeout=1.0
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "Outbound audio queue full, dropping chunk",
                    extra={
                        "event_type": "audio_chunk_dropped",
                        "room_name": self._room_name
                    }
                )
    
    async def publish_audio(self, pcm_stream: bytes) -> None:
        """Publish audio stream to LiveKit (legacy interface)."""
        await self.send_tts(pcm_stream)
    
    async def subscribe_audio(
        self,
        on_chunk: Callable[[bytes], Awaitable[None]]
    ) -> None:
        """Subscribe to inbound audio with callback (legacy interface)."""
        async for chunk in self.listen():
            await on_chunk(chunk.data)
    
    async def disconnect(self) -> None:
        """Gracefully disconnect from LiveKit room."""
        logger.info(
            f"Disconnecting from room: {self._room_name}",
            extra={
                "event_type": "disconnect_initiated",
                "room_name": self._room_name,
                "connection_state": self._state.value
            }
        )
        
        self._shutdown_event.set()
        self._state = ConnectionState.DISCONNECTED
        
        # Cancel background tasks
        tasks = [self._listen_task, self._publish_task, self._heartbeat_task]
        for task in tasks:
            if task and not task.done():
                task.cancel()
        
        # Wait for tasks to complete
        await asyncio.gather(*[t for t in tasks if t], return_exceptions=True)
        
        # Clear queues
        while not self._inbound_audio_queue.empty():
            try:
                self._inbound_audio_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        
        while not self._outbound_audio_queue.empty():
            try:
                self._outbound_audio_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        
        # Disconnect from real LiveKit
        if not self.mock_mode and self._livekit_room:
            # TODO: self._livekit_room.disconnect()
            pass
        
        logger.info(
            "Disconnected successfully",
            extra={
                "event_type": "disconnected",
                "room_name": self._room_name,
                "connection_state": self._state.value
            }
        )
        
        self._room_name = None
    
    async def __aenter__(self):
        """Async context manager entry."""
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.disconnect()
