"""50 пользователей по 10 запросов в секунду после разгона."""
import random
from datetime import datetime, timezone

from locust import FastHttpUser, constant_throughput, task

class Device(FastHttpUser):
    wait_time = constant_throughput(10)

    def on_start(self):
        self.stream = random.randrange(32)
        self.sent = 0

    @task
    def push(self):
        self.sent += 1
        self.client.post(
            f"/metrics?stream={self.stream}",
            headers={"Host": "flow.test"},
            json={"timestamp": datetime.now(timezone.utc).isoformat(),
                  "cpu": random.uniform(35, 55),
                  "rps": random.gauss(1000, 25) + (300 if self.sent % 113 == 0 else 0)},
            name="POST /metrics",
        )
