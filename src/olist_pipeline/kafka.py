from confluent_kafka import Producer


class KafkaPublisher:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "delivery.timeout.ms": 30_000,
        })
        self.delivery_error = None

    def _delivered(self, error, message) -> None:
        if error is not None:
            self.delivery_error = error

    def _check_delivery(self) -> None:
        if self.delivery_error is not None:
            raise RuntimeError(f"Kafka delivery failed for {self.topic}: {self.delivery_error}")

    def publish(self, key: str, value: bytes) -> None:
        self.producer.poll(0)
        self._check_delivery()
        while True:
            try:
                self.producer.produce(self.topic, key=key, value=value, on_delivery=self._delivered)
                return
            except BufferError:
                self.producer.poll(0.1)
                self._check_delivery()

    def finish(self) -> None:
        pending = self.producer.flush(35)
        self._check_delivery()
        if pending:
            raise RuntimeError(f"{pending} messages did not receive a Kafka acknowledgement")
