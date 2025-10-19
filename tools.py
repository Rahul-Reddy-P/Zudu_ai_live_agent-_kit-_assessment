
import asyncio
from typing import Dict, Any
from .metrics import tool_latency_ms

async def get_order_status(order_id: str) -> Dict[str, Any]:
    with tool_latency_ms.time():
        await asyncio.sleep(0.05)
        return {"status": "processing", "order_id": order_id}

async def create_ticket(subject: str, priority: str) -> Dict[str, Any]:
    with tool_latency_ms.time():
        await asyncio.sleep(0.05)
        return {"ticket_id": "T123", "subject": subject, "priority": priority}

async def transfer_to_human(reason: str) -> Dict[str, Any]:
    with tool_latency_ms.time():
        await asyncio.sleep(0.02)
        return {"queued": True, "reason": reason}
