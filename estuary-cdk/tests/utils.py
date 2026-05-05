import json
from typing import Any, BinaryIO

from estuary_cdk.capture.common import (
    Resource,
    ResourceConfig,
    ResourceState,
    WebhookResourceConfig,
)
from estuary_cdk.capture.webhook.match import CollectionMatchingSpec, UrlMatch
from estuary_cdk.capture.webhook.resources import (
    WebhookDocument,
    open_webhook_binding,
)


def read_emitted_records(output: BinaryIO) -> list[dict[str, Any]]:
    """Rewind `output` and parse the JSON-lines a Task has emitted to it."""
    _ = output.seek(0)
    return [
        json.loads(line)
        for line in output.read().decode().splitlines()
        if line
    ]


def make_webhook_resource(
    name: str,
    match_rule: CollectionMatchingSpec | None = None,
) -> Resource[WebhookDocument, WebhookResourceConfig, ResourceState]:
    if match_rule is None:
        match_rule = UrlMatch(value="*")
    return Resource(
        name=name,
        key=["/_meta/webhookId"],
        model=WebhookDocument,
        open=open_webhook_binding,  # pyright: ignore[reportArgumentType]
        initial_state=ResourceState(),
        initial_config=WebhookResourceConfig(
            name=name,
            match_rule=match_rule,
        ),
        schema_inference=True,
    )


def make_pull_resource(
    name: str = "pull",
) -> Resource[WebhookDocument, ResourceConfig, ResourceState]:
    return Resource(
        name=name,
        key=["/id"],
        model=WebhookDocument,
        open=lambda *args, **kwargs: None,
        initial_state=ResourceState(),
        initial_config=ResourceConfig(name=name),
        schema_inference=True,
    )
