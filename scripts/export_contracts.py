"""Export deterministic HTTP and Kafka contracts inside the checks container."""

import json
import os
from pathlib import Path

from common.events import EVENT_REGISTRY, TOPICS


def write(name, document):
    root = Path("docs")
    root.mkdir(exist_ok=True)
    (root / name).write_text(json.dumps(document, sort_keys=True, indent=2) + "\n")


def export():
    os.environ["EVAL_ENABLED"] = "true"
    from catalog.api.main import app as catalog
    from checkout.api.main import app as checkout
    from common.webhooks import PaymentEvent
    from inventory.api.main import app as inventory
    from notifier.api.main import app as notifier
    from ops_copilot.api.main import app as ops
    from payment_mock.api.main import app as payment

    for app in (inventory, checkout, catalog, notifier, payment, ops):
        doc = app.openapi()
        components = doc.setdefault("components", {})
        components["securitySchemes"] = {"Bearer": {"type": "http", "scheme": "bearer"}}
        for path, methods in doc["paths"].items():
            if path.startswith(
                (
                    "/api/cart/",
                    "/api/checkout",
                    "/api/orders/",
                    "/api/notifications",
                    "/internal/",
                    "/api/ops/",
                )
            ):
                for operation in methods.values():
                    operation["security"] = [{"Bearer": []}]
            if path == "/api/payments/webhook":
                operation = methods["post"]
                operation["description"] = (
                    "HMAC-SHA256 over ASCII Unix seconds, a dot and the original "
                    "request bytes. X-Signature: t=<seconds>,v1=<hex>. "
                    "Accepts one payment or 1 to 64 successful captures. On batch conflict "
                    "retry each event individually with its original event ID."
                )
                operation["parameters"][0]["required"] = True
                operation["requestBody"] = {
                    "required": True,
                    "content": {
                        "application/json": {
                            "schema": {
                                "oneOf": [
                                    PaymentEvent.model_json_schema(),
                                    {
                                        "type": "array",
                                        "minItems": 1,
                                        "maxItems": 64,
                                        "items": PaymentEvent.model_json_schema(),
                                    },
                                ]
                            }
                        }
                    },
                }
        name = {
            inventory: "inventory",
            checkout: "checkout",
            catalog: "catalog",
            notifier: "notifier",
            ops: "ops-copilot",
            payment: "payment-mock",
        }[app]
        write(name + ".json", doc)

    topics = {
        t.name: {
            "partitions": t.partitions,
            "retention_days": t.retention_days,
            "compacted": t.compacted,
        }
        for t in TOPICS
    }
    events = {}
    for name, spec in EVENT_REGISTRY.items():
        schema = spec.envelope_model.model_json_schema()
        schema["properties"]["type"]["const"] = name
        schema["properties"]["schema_version"]["const"] = spec.schema_version
        key = "order_id" if name.startswith("order.") else "store_id:product_id"
        if name in ("store.upserted", "product.upserted"):
            key = name.split(".")[0] + ":id"
        events[name] = {"topic": spec.topic, "key": key, "schema": schema}
    write(
        "events.json",
        {
            "topics": topics,
            "events": events,
            "dead_letters": {
                "topic": "<topic>.dlq",
                "payload": "original bytes",
                "headers": [
                    "x-error",
                    "x-consumer",
                    "x-attempts",
                    "x-original-topic",
                    "x-original-partition",
                    "x-original-offset",
                ],
            },
        },
    )


if __name__ == "__main__":
    export()
