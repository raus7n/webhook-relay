from prometheus_client import Counter, Gauge, Histogram

EVENTS = Counter("relay_events_total", "Events received", ["result"])
ATTEMPTS = Counter("relay_attempts_total", "Delivery attempts", ["outcome"])
RECOVERED = Counter("relay_recovered_total", "Deliveries taken back from a dead worker")
FENCED = Counter("relay_fenced_results_total", "Late results ignored because the lease was lost")
ATTEMPT_SECONDS = Histogram(
    "relay_attempt_seconds",
    "Client response time",
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
IN_FLIGHT = Gauge("relay_worker_in_flight", "Requests in progress in this worker")
BACKLOG = Gauge("relay_deliveries", "Unfinished and dead deliveries", ["status"])
OLDEST_DUE = Gauge("relay_oldest_due_seconds", "How overdue the oldest due delivery is")
