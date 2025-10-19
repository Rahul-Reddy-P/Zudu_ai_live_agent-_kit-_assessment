
import asyncio
import signal
from fastapi import FastAPI
from app.metrics import start_metrics_server
from app.settings import settings
from app.nlu import LLM
from app.orchestrator import Orchestrator
from app.livekit_client import LiveKitClient

app = FastAPI()

@app.get('/health')
def health():
    return {'ok': True}

@app.get('/metrics')
def metrics_info():
    return {
        'metrics_port': settings.metrics_port,
        'endpoint': f'http://localhost:{settings.metrics_port}/metrics'
    }

async def demo_session(session_id: str, orch: Orchestrator):
    """Demo session that simulates user interactions."""
    texts = [
        f"hello from session {session_id}",
        "what is my order status",
        "create a ticket for billing",
        "thanks",
    ]
    
    for text in texts:
        await asyncio.sleep(0.5)  # Simulate pause between utterances
        
        try:
            resp = await orch.handle_user_utterance(text, session_id)
            print(f"[{session_id}] User: {text}")
            
            if resp.get('type') == 'text':
                print(f"[{session_id}] Agent: {resp['content'][:100]}...")
        except Exception as e:
            print(f"[{session_id}] Error: {e}")
    
    return True

async def run_demo():
    """Run a demo with 5 concurrent sessions."""
    print("\n" + "="*70)
    print("Starting Production-Ready LiveKit Agent Orchestrator Demo")
    print("="*70 + "\n")
    
    # Start Prometheus metrics server
    start_metrics_server(settings.metrics_port)
    print(f"[METRICS] Server started on port {settings.metrics_port}")
    print(f"   View metrics at: http://localhost:{settings.metrics_port}/metrics\n")
    
    # Create LiveKit client in mock mode
    livekit_client = LiveKitClient(
        url=settings.livekit_url,
        api_key=settings.livekit_api_key,
        api_secret=settings.livekit_api_secret,
        mock_mode=True  # Set to False for real LiveKit
    )
    
    # Create LLM and Orchestrator
    llm = LLM(model=settings.agent_model)
    orch = Orchestrator(
        llm=llm,
        livekit_client=livekit_client,
        max_concurrent_sessions=5
    )
    
    # Set up graceful shutdown
    shutdown_event = asyncio.Event()
    
    def signal_handler():
        print("\n\n[SHUTDOWN] Signal received, cleaning up...")
        shutdown_event.set()
    
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, signal_handler)
        except NotImplementedError:
            # Windows doesn't support add_signal_handler
            pass
    
    try:
        print("[DEMO] Starting 5 concurrent demo sessions...\n")
        
        # Start 5 concurrent sessions
        session_configs = [
            {"session_id": f"demo_session_{i:03d}", "room_name": f"demo_room_{i:03d}"}
            for i in range(1, 6)
        ]
        
        # Initialize sessions
        for config in session_configs:
            await orch.start_session(config["session_id"], config["room_name"])
        
        # Run demo interactions
        tasks = [
            asyncio.create_task(demo_session(config["session_id"], orch))
            for config in session_configs
        ]
        
        # Wait for completion or shutdown
        done, pending = await asyncio.wait(
            [asyncio.create_task(shutdown_event.wait()), *tasks],
            return_when=asyncio.FIRST_COMPLETED
        )
        
        # Cancel pending tasks if interrupted
        for task in pending:
            task.cancel()
        
        print("\n[SUCCESS] Demo sessions completed!")
        print("\n[METRICS] Check metrics at: http://localhost:{}/metrics".format(settings.metrics_port))
        print("   Key metrics to observe:")
        print("   - call_latency_ms: Total response latency")
        print("   - tool_latency_ms: Tool execution time")
        print("   - interruptions_count: Barge-in events")
        print("   - errors_total: Total errors encountered\n")
        
    except KeyboardInterrupt:
        print("\n\n[INTERRUPT] Keyboard interrupt received")
    except Exception as e:
        print(f"\n\n[ERROR] Error during demo: {e}")
        import traceback
        traceback.print_exc()
    finally:
        # Graceful shutdown
        print("\n[SHUTDOWN] Shutting down gracefully...")
        
        # End all sessions
        for config in session_configs:
            try:
                await orch.end_session(config["session_id"])
            except Exception:
                pass
        
        # Shutdown orchestrator and client
        await orch.shutdown()
        await livekit_client.disconnect()
        
        print("[SUCCESS] Shutdown complete!\n")

if __name__ == '__main__':
    # Allow running via `python -m app.main` or `python app/main.py`
    asyncio.run(run_demo())
