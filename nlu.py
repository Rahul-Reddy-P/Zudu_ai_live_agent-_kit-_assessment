
from typing import Any, Dict

class LLM:
    def __init__(self, model: str = "stub"):
        self.model = model

    async def chat(self, text: str) -> Dict[str, Any]:
        """Return either a text reply or a tool call suggestion.
        For the stub, detect simple keywords to call tools.
        {"type": "text", "content": "..."} OR
        {"type": "tool", "name": "get_order_status", "args": {"order_id": "123"}}
        """
        if "status" in text:
            return {"type": "tool", "name": "get_order_status", "args": {"order_id": "123"}}
        return {"type": "text", "content": "Acknowledged: " + text}
