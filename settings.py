
from pydantic import BaseModel
import os

class Settings(BaseModel):
    livekit_url: str | None = os.getenv("LIVEKIT_URL")
    livekit_api_key: str | None = os.getenv("LIVEKIT_API_KEY")
    livekit_api_secret: str | None = os.getenv("LIVEKIT_API_SECRET")
    agent_model: str = os.getenv("AGENT_MODEL", "stub")
    metrics_port: int = int(os.getenv("METRICS_PORT", "9090"))

settings = Settings()
