"""Sign a wake hint after the application has authenticated the provider callback."""

import hmac
import json
import re
import time


def bridge_wake_request(
    service: str, task_id: str, delivery_id: str, *, secret: str
) -> tuple[bytes, dict[str, str]]:
    """Build a POST body and headers for /bridge/v1/wake/{service} on a trusted gateway."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", service):
        raise ValueError("Invalid Bridge service name")
    if not re.fullmatch(r"[!-~]{32,256}", secret):
        raise ValueError("Invalid Bridge webhook secret")
    for identifier in (task_id, delivery_id):
        if not 1 <= len(identifier.encode()) <= 256 or re.search(
            r"[\x00-\x1f\x7f-\x9f]", identifier
        ):
            raise ValueError("Invalid task or delivery ID")
    body = json.dumps(
        {"task_id": task_id, "delivery_id": delivery_id}, ensure_ascii=False, separators=(",", ":")
    ).encode()
    timestamp = str(int(time.time()))
    signed = f"v1\n{service}\n{timestamp}\n".encode() + body
    signature = hmac.digest(secret.encode(), signed, "sha256").hex()
    return body, {
        "Content-Type": "application/json",
        "X-Spooltail-Timestamp": timestamp,
        "X-Spooltail-Signature": f"v1={signature}",
    }
