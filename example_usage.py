#!/usr/bin/env python3
"""
Example usage of the production-ready Orchestrator with LiveKit integration.

This demonstrates:
- Creating a LiveKitClient with mock mode
- Setting up an Orchestrator with circuit breakers and retry logic
- Running concurrent sessions
- Handling graceful shutdown
- Monitoring metrics and logs
"""

import asyncio
import signal
from app.livekit_client import LiveKitClient
from app.orchestrator import Orchestrator
from app.nlu import LLM
from app.metrics import start_metrics_server


async def simulate_user_interactions(orchestrator: Orchestrator, session_id: str):
    """Simulate user interactions for a session."""
    test_utterances = [
        "What's the status of my order?",
        "I need help with my account",
        "Can I speak to a human?",
        "Check order 12345",
        "Create a support ticket for billing issue"
    ]
    
    for i, utterance in enumerate(test_utterances):
        # Simulate user speaking
        await asyncio.sleep(2.0)  # Pause between utterances
        
        print(f"\n[{session_id}] User says: {utterance}")
        
        try:
            # Process the utterance
            response = await orchestrator.handle_user_utterance(utterance, session_id)
            
            if response.get("type") == "text":
                print(f"[{session_id}] Agent responds: {response['content']}")
        except Exception as e:
            print(f"[{session_id}] Error: {e}")


async def run_single_session_example():
    """Example: Run a single session with LiveKit."""
    print("\n" + "="*60)
    print("EXAMPLE 1: Single Session")
    print("="*60 + "\n")
    
    # Create LiveKit client in mock mode
    livekit_client = LiveKitClient(
        url="wss://livekit.example.com",
        api_key="test_key",
        api_secret="test_secret",
        mock_mode=True
    )
    
    # Create LLM and Orchestrator
    llm = LLM(model="gpt-4")
    orchestrator = Orchestrator(
        llm=llm,
        livekit_client=livekit_client,
        max_concurrent_sessions=5
    )
    
    session_id = "session_001"
    room_name = "support_room_001"
    
    try:
        # Start the session
        await orchestrator.start_session(session_id, room_name)
        
        # Simulate user interactions
        await simulate_user_interactions(orchestrator, session_id)
        
        # Let the session run for a bit
        await asyncio.sleep(2)
        
    finally:
        # Clean up
        await orchestrator.end_session(session_id)
        await livekit_client.disconnect()
        print(f"\n[{session_id}] Session ended gracefully\n")


async def run_concurrent_sessions_example():
    """Example: Run multiple concurrent sessions."""
    print("\n" + "="*60)
    print("EXAMPLE 2: Concurrent Sessions (up to 5)")
    print("="*60 + "\n")
    
    # Create LiveKit client
    livekit_client = LiveKitClient(
        url="wss://livekit.example.com",
        api_key="test_key",
        api_secret="test_secret",
        mock_mode=True
    )
    
    # Create Orchestrator
    llm = LLM(model="gpt-4")
    orchestrator = Orchestrator(
        llm=llm,
        livekit_client=livekit_client,
        max_concurrent_sessions=5
    )
    
    # Define multiple sessions
    session_configs = [
        {"session_id": f"session_{i:03d}", "room_name": f"room_{i:03d}"}
        for i in range(1, 6)  # 5 concurrent sessions
    ]
    
    try:
        # Start all sessions
        session_tasks = []
        for config in session_configs:
            await orchestrator.start_session(
                config["session_id"],
                config["room_name"]
            )
            
            # Create interaction task for each session
            task = asyncio.create_task(
                simulate_user_interactions(
                    orchestrator,
                    config["session_id"]
                )
            )
            session_tasks.append(task)
        
        # Wait for all interactions to complete
        await asyncio.gather(*session_tasks, return_exceptions=True)
        
        # Let sessions run a bit longer
        await asyncio.sleep(2)
        
    finally:
        # Clean up all sessions
        for config in session_configs:
            await orchestrator.end_session(config["session_id"])
        
        await livekit_client.disconnect()
        print("\nAll sessions ended gracefully\n")


async def run_with_graceful_shutdown_example():
    """Example: Demonstrate graceful shutdown on SIGTERM/SIGINT."""
    print("\n" + "="*60)
    print("EXAMPLE 3: Graceful Shutdown")
    print("="*60 + "\n")
    
    # Create components
    livekit_client = LiveKitClient(
        url="wss://livekit.example.com",
        api_key="test_key",
        api_secret="test_secret",
        mock_mode=True
    )
    
    llm = LLM(model="gpt-4")
    orchestrator = Orchestrator(
        llm=llm,
        livekit_client=livekit_client,
        max_concurrent_sessions=5
    )
    
    # Set up signal handlers for graceful shutdown
    shutdown_event = asyncio.Event()
    
    def signal_handler():
        print("\n\nReceived shutdown signal, cleaning up...")
        shutdown_event.set()
    
    # Register signal handlers
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)
    
    session_id = "session_shutdown_demo"
    room_name = "room_shutdown_demo"
    
    try:
        # Start session
        await orchestrator.start_session(session_id, room_name)
        
        # Run interactions until shutdown
        interaction_task = asyncio.create_task(
            simulate_user_interactions(orchestrator, session_id)
        )
        
        # Wait for either shutdown signal or completion
        done, pending = await asyncio.wait(
            [asyncio.create_task(shutdown_event.wait()), interaction_task],
            return_when=asyncio.FIRST_COMPLETED
        )
        
        # Cancel pending tasks
        for task in pending:
            task.cancel()
        
    finally:
        # Graceful shutdown
        print("\nInitiating graceful shutdown...")
        await orchestrator.shutdown()
        await livekit_client.disconnect()
        print("Shutdown complete!\n")


async def run_async_generator_example():
    """Example: Use async generators for audio streaming."""
    print("\n" + "="*60)
    print("EXAMPLE 4: Async Generator Audio Streaming")
    print("="*60 + "\n")
    
    # Create LiveKit client
    async with LiveKitClient(
        url="wss://livekit.example.com",
        api_key="test_key",
        api_secret="test_secret",
        mock_mode=True
    ) as client:
        
        # Join a room
        await client.join_room("audio_streaming_demo")
        
        print("Listening for audio chunks (will receive ~20% of cycles)...\n")
        
        # Use async generator to listen for audio
        chunk_count = 0
        async for chunk in client.listen():
            chunk_count += 1
            print(f"Received audio chunk #{chunk_count}: "
                  f"{len(chunk.data)} bytes, "
                  f"timestamp: {chunk.timestamp:.2f}")
            
            # Process only first 5 chunks for demo
            if chunk_count >= 5:
                break
        
        # Send some TTS audio
        print("\nSending TTS audio...\n")
        tts_audio = b"This is simulated TTS audio data" * 100
        await client.send_tts(tts_audio, chunk_size=512)
        
        # Wait for publishing to complete
        await asyncio.sleep(1)
        
        print("\nAudio streaming demo complete!")


async def run_reconnection_demo():
    """Example: Demonstrate automatic reconnection."""
    print("\n" + "="*60)
    print("EXAMPLE 5: Automatic Reconnection")
    print("="*60 + "\n")
    
    # Create client with reconnection settings
    client = LiveKitClient(
        url="wss://livekit.example.com",
        api_key="test_key",
        api_secret="test_secret",
        mock_mode=True,
        max_reconnect_attempts=5,
        base_reconnect_delay_ms=500,
        max_reconnect_delay_ms=10000
    )
    
    try:
        # Join room
        await client.join_room("reconnection_demo")
        print(f"Connected! State: {client.connection_state.value}\n")
        
        # Simulate connection monitoring
        print("Monitoring connection for 20 seconds...")
        print("(Mock mode simulates 1% chance of disconnection every 5 seconds)\n")
        
        for i in range(4):  # Monitor for ~20 seconds
            await asyncio.sleep(5)
            print(f"t+{(i+1)*5}s - Connection state: {client.connection_state.value}")
            
            if not client.is_connected:
                print("Connection lost! Client will auto-reconnect...")
        
        print(f"\nFinal state: {client.connection_state.value}")
        
    finally:
        await client.disconnect()


async def main():
    """Run all examples."""
    # Start Prometheus metrics server
    start_metrics_server(port=9090)
    print("\n🚀 Prometheus metrics server started on http://localhost:9090\n")
    
    try:
        # Run examples one by one
        await run_single_session_example()
        await asyncio.sleep(1)
        
        await run_concurrent_sessions_example()
        await asyncio.sleep(1)
        
        await run_async_generator_example()
        await asyncio.sleep(1)
        
        await run_reconnection_demo()
        await asyncio.sleep(1)
        
        # Note: Graceful shutdown example needs manual interruption
        print("\n" + "="*60)
        print("To test graceful shutdown, run:")
        print("  python -c 'from example_usage import run_with_graceful_shutdown_example; "
              "import asyncio; asyncio.run(run_with_graceful_shutdown_example())'")
        print("Then press Ctrl+C to trigger shutdown")
        print("="*60 + "\n")
        
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
    except Exception as e:
        print(f"\n\nError: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    print("""
    ╔══════════════════════════════════════════════════════════════╗
    ║  Production-Ready LiveKit Agent Orchestrator - Examples      ║
    ║  Zudu AI Assessment                                          ║
    ╚══════════════════════════════════════════════════════════════╝
    """)
    
    asyncio.run(main())

