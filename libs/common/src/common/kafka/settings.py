from common.settings import ServiceSettings


class KafkaSettings(ServiceSettings):
    """Base settings for processes that talk to Redpanda (`KAFKA_BOOTSTRAP_SERVERS`)."""

    kafka_bootstrap_servers: str = "localhost:9092"
