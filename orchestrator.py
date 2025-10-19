
import asyncio
import json
import logging
import time
from typing import Any, Dict, Optional
from .nlu import LLM
from .tools import get_order_status, create_ticket, transfer_to_human
from .metrics import (
    call_latency_ms,
    tool_latency_ms,
    interruptions_count,
    errors_total,
    reconnections_count
)
from .utils.circuit_breaker import CircuitBreaker
from .utils.retry import retry_with_jitter, RetryError
from .livekit_client import LiveKitClient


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
        if hasattr(record, "session_id"):
            log_obj["session_id"] = record.session_id
        if hasattr(record, "latency_ms"):
            log_obj["latency_ms"] = record.latency_ms
        if hasattr(record, "tool_name"):
            log_obj["tool_name"] = record.tool_name
        if hasattr(record, "error"):
            log_obj["error"] = record.error
        return json.dumps(log_obj)


logger = logging.getLogger(__name__)
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)


class Orchestrator:
    """Production-ready async agent orchestrator with LiveKit integration,
    latency tracking, circuit breaker, retry logic, and graceful shutdown."""
    
    def __init__(
        self,
        llm: LLM,
        livekit_client: Optional[LiveKitClient] = None,
        max_concurrent_sessions: int = 5
    ):
        self.llm = llm
        self.livekit_client = livekit_client
        self.max_concurrent_sessions = max_concurrent_sessions
        
        # Session management
        self._sessions: Dict[str, Dict[str, Any]] = {}
        self._session_semaphore = asyncio.Semaphore(max_concurrent_sessions)
        
        # Circuit breakers for tool calls
        self._tool_breakers = {
            "get_order_status": CircuitBreaker(),
            "create_ticket": CircuitBreaker(),
            "transfer_to_human": CircuitBreaker()
        }
        
        # Graceful shutdown
        self._shutdown_event = asyncio.Event()
        self._active_tasks: set[asyncio.Task] = set()
        
    async def start_session(self, session_id: str, room_name: str) -> None:
        """Start a new session with LiveKit integration."""
        async with self._session_semaphore:
            if session_id in self._sessions:
                logger.warning(f"Session {session_id} already exists")
                return
            
            self._sessions[session_id] = {
                "room": room_name,
                "speak_task": None,
                "lock": asyncio.Lock(),
                "start_time": time.time()
            }
            
            extra = {"event_type": "session_start", "session_id": session_id}
            logger.info("Session started", extra=extra)
            
            # Connect to LiveKit room
            if self.livekit_client:
                try:
                    await retry_with_jitter(
                        lambda: self.livekit_client.join_room(room_name)
                    )
                    logger.info(
                        f"Joined LiveKit room {room_name}",
                        extra={"event_type": "room_joined", "session_id": session_id}
                    )
                except Exception as e:
                    errors_total.inc()
                    logger.error(
                        f"Failed to join room: {e}",
                        extra={"event_type": "error", "session_id": session_id, "error": str(e)}
                    )
                    raise
            
            # Start listening to user audio
            task = asyncio.create_task(self._listen_loop(session_id))
            self._active_tasks.add(task)
            task.add_done_callback(self._active_tasks.discard)

    async def _listen_loop(self, session_id: str) -> None:
        """Listen for user audio chunks and process them."""
        if not self.livekit_client:
            return
        
        async def on_audio_chunk(chunk: bytes) -> None:
            if self._shutdown_event.is_set():
                return
            
            # Simulated STT - in production, send to STT service
            text = await self._process_stt(chunk, session_id)
            if text:
                await self.handle_user_utterance(text, session_id)
        
        try:
            await self.livekit_client.subscribe_audio(on_audio_chunk)
        except Exception as e:
            errors_total.inc()
            logger.error(
                f"Audio subscription error: {e}",
                extra={"event_type": "error", "session_id": session_id, "error": str(e)}
            )
            # Attempt reconnection
            await self._reconnect(session_id)

    async def _process_stt(self, audio_chunk: bytes, session_id: str) -> Optional[str]:
        """Simulate STT processing. Replace with actual STT service."""
        # In production: send audio_chunk to STT service
        # For now, return placeholder
        return None

    async def _reconnect(self, session_id: str) -> None:
        """Handle LiveKit reconnection with exponential backoff."""
        if not self.livekit_client or session_id not in self._sessions:
            return
        
        reconnections_count.inc()
        logger.info(
            "Attempting reconnection",
            extra={"event_type": "reconnect_attempt", "session_id": session_id}
        )
        
        try:
            await retry_with_jitter(
                lambda: self.livekit_client.reconnect(),
                attempts=5,
                base_ms=500,
                max_ms=5000
            )
            logger.info(
                "Reconnection successful",
                extra={"event_type": "reconnect_success", "session_id": session_id}
            )
        except Exception as e:
            errors_total.inc()
            logger.error(
                f"Reconnection failed: {e}",
                extra={"event_type": "reconnect_failed", "session_id": session_id, "error": str(e)}
            )

    async def handle_user_utterance(self, text: str, session_id: str) -> Dict[str, Any]:
        """Core agent turn: decide text vs tool, track latency, support barge-in."""
        start_time = time.time()
        first_token_time: Optional[float] = None
        
        extra = {
            "event_type": "speech_received",
            "session_id": session_id
        }
        logger.info(f"Received user input: {text}", extra=extra)
        
        try:
            # Get LLM decision with retry
            decision = await retry_with_jitter(
                lambda: self.llm.chat(text),
                attempts=3,
                base_ms=100,
                max_ms=1500
            )
            
            first_token_time = time.time()
            first_token_latency = (first_token_time - start_time) * 1000
            
            # Log first token latency
            if first_token_latency > 800:
                logger.warning(
                    f"First token latency high: {first_token_latency:.2f}ms",
                    extra={
                        "event_type": "latency_warning",
                        "session_id": session_id,
                        "latency_ms": first_token_latency
                    }
                )
            
            # Handle tool calls
            if decision.get("type") == "tool":
                result = await self._execute_tool(decision, session_id)
                decision = {"type": "text", "content": json.dumps(result)}
            
            # Calculate total response time
            total_time = (time.time() - start_time) * 1000
            call_latency_ms.observe(total_time)
            
            logger.info(
                f"Response generated in {total_time:.2f}ms",
                extra={
                    "event_type": "response_complete",
                    "session_id": session_id,
                    "latency_ms": total_time
                }
            )
            
            # Warn if exceeding SLA
            if total_time > 2500:
                logger.warning(
                    f"Response latency exceeded SLA: {total_time:.2f}ms",
                    extra={
                        "event_type": "sla_breach",
                        "session_id": session_id,
                        "latency_ms": total_time
                    }
                )
            
            # Speak the response via TTS
            if decision.get("type") == "text":
                await self.speak(decision["content"], session_id)
            
            return decision
            
        except RetryError as e:
            errors_total.inc()
            logger.error(
                f"LLM retry exhausted: {e}",
                extra={
                    "event_type": "error",
                    "session_id": session_id,
                    "error": str(e)
                }
            )
            raise
        except Exception as e:
            errors_total.inc()
            logger.error(
                f"Unexpected error: {e}",
                extra={
                    "event_type": "error",
                    "session_id": session_id,
                    "error": str(e)
                }
            )
            raise

    async def _execute_tool(
        self,
        decision: Dict[str, Any],
        session_id: str
    ) -> Dict[str, Any]:
        """Execute tool call with circuit breaker and retry logic."""
        name = decision["name"]
        args = decision.get("args", {})
        
        logger.info(
            f"Executing tool: {name}",
            extra={
                "event_type": "tool_call",
                "session_id": session_id,
                "tool_name": name
            }
        )
        
        # Get circuit breaker for this tool
        breaker = self._tool_breakers.get(name)
        if not breaker:
            raise ValueError(f"Unknown tool: {name}")
        
        # Check circuit breaker
        if not breaker.can_pass():
            errors_total.inc()
            error_msg = f"Circuit breaker open for tool: {name}"
            logger.error(
                error_msg,
                extra={
                    "event_type": "circuit_breaker_open",
                    "session_id": session_id,
                    "tool_name": name
                }
            )
            raise Exception(error_msg)
        
        start_time = time.time()
        
        try:
            # Execute tool with retry
            if name == "get_order_status":
                result = await retry_with_jitter(
                    lambda: get_order_status(**args)
                )
            elif name == "create_ticket":
                result = await retry_with_jitter(
                    lambda: create_ticket(**args)
                )
            elif name == "transfer_to_human":
                result = await retry_with_jitter(
                    lambda: transfer_to_human(**args)
                )
            else:
                raise ValueError(f"Unknown tool: {name}")
            
            # Record success
            breaker.on_success()
            
            tool_time = (time.time() - start_time) * 1000
            logger.info(
                f"Tool {name} completed in {tool_time:.2f}ms",
                extra={
                    "event_type": "tool_success",
                    "session_id": session_id,
                    "tool_name": name,
                    "latency_ms": tool_time
                }
            )
            
            return result
            
        except Exception as e:
            # Record failure
            breaker.on_failure()
            errors_total.inc()
            
            logger.error(
                f"Tool {name} failed: {e}",
                extra={
                    "event_type": "tool_error",
                    "session_id": session_id,
                    "tool_name": name,
                    "error": str(e)
                }
            )
            raise

    async def speak(self, text: str, session_id: str) -> None:
        """TTS with barge-in cancellation via task management."""
        if session_id not in self._sessions:
            return
        
        session = self._sessions[session_id]
        
        async with session["lock"]:
            # Cancel previous speak if running (barge-in)
            if session["speak_task"] and not session["speak_task"].done():
                session["speak_task"].cancel()
                interruptions_count.inc()
                
                logger.info(
                    "Barge-in: cancelling previous TTS",
                    extra={
                        "event_type": "barge_in",
                        "session_id": session_id
                    }
                )
            
            # Create new TTS task
            session["speak_task"] = asyncio.create_task(
                self._simulate_tts(text, session_id)
            )
            self._active_tasks.add(session["speak_task"])
            session["speak_task"].add_done_callback(self._active_tasks.discard)

    async def _simulate_tts(self, text: str, session_id: str) -> None:
        """Simulate TTS with chunked playback and LiveKit publishing."""
        try:
            # Simulate chunked TTS generation
            chunks = [text[i:i+20] for i in range(0, len(text), 20)]
            
            for chunk in chunks:
                if self._shutdown_event.is_set():
                    break
                
                # Simulate TTS processing
                await asyncio.sleep(0.05)
                
                # Publish audio to LiveKit
                if self.livekit_client:
                    # In production: convert text chunk to PCM audio
                    pcm_data = chunk.encode()  # Placeholder
                    await self.livekit_client.publish_audio(pcm_data)
            
            logger.info(
                "TTS completed",
                extra={
                    "event_type": "tts_complete",
                    "session_id": session_id
                }
            )
        except asyncio.CancelledError:
            logger.info(
                "TTS cancelled (barge-in)",
                extra={
                    "event_type": "tts_cancelled",
                    "session_id": session_id
                }
            )
            raise
        except Exception as e:
            errors_total.inc()
            logger.error(
                f"TTS error: {e}",
                extra={
                    "event_type": "tts_error",
                    "session_id": session_id,
                    "error": str(e)
                }
            )

    async def end_session(self, session_id: str) -> None:
        """End a session and clean up resources."""
        if session_id not in self._sessions:
            return
        
        session = self._sessions[session_id]
        
        # Cancel any active TTS
        if session["speak_task"] and not session["speak_task"].done():
            session["speak_task"].cancel()
        
        duration = time.time() - session["start_time"]
        
        logger.info(
            f"Session ended after {duration:.2f}s",
            extra={
                "event_type": "session_end",
                "session_id": session_id
            }
        )
        
        del self._sessions[session_id]

    async def shutdown(self) -> None:
        """Graceful shutdown: cancel all tasks and close sessions."""
        logger.info(
            "Initiating graceful shutdown",
            extra={"event_type": "shutdown_start"}
        )
        
        self._shutdown_event.set()
        
        # End all active sessions
        session_ids = list(self._sessions.keys())
        for session_id in session_ids:
            await self.end_session(session_id)
        
        # Cancel all active tasks
        for task in self._active_tasks:
            if not task.done():
                task.cancel()
        
        # Wait for all tasks to complete
        if self._active_tasks:
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
        
        logger.info(
            "Shutdown complete",
            extra={"event_type": "shutdown_complete"}
        )

    async def run_concurrent_sessions(
        self,
        session_configs: list[Dict[str, str]]
    ) -> None:
        """Run multiple sessions concurrently (up to max_concurrent_sessions)."""
        tasks = []
        
        for config in session_configs:
            session_id = config["session_id"]
            room_name = config["room_name"]
            
            task = asyncio.create_task(
                self.start_session(session_id, room_name)
            )
            tasks.append(task)
        
        # Wait for all sessions to complete
        await asyncio.gather(*tasks, return_exceptions=True)
