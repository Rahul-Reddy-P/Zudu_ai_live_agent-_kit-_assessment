
from prometheus_client import Counter, Histogram, Gauge
from prometheus_client import start_http_server

call_latency_ms = Histogram('call_latency_ms', 'Total call latency in ms')
stt_latency_ms = Histogram('stt_latency_ms', 'STT latency in ms')
tts_latency_ms = Histogram('tts_latency_ms', 'TTS latency in ms')
tool_latency_ms = Histogram('tool_latency_ms', 'Tool latency in ms')
interruptions_count = Counter('interruptions_count', 'Number of barge-in interruptions handled')
reconnections_count = Counter('reconnections_count', 'LiveKit reconnections')
errors_total = Counter('errors_total', 'Total errors')

def start_metrics_server(port: int = 9090):
    start_http_server(port)
