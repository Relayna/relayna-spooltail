"""Run with the disposable TLS broker in docs/execution.md."""

import asyncio
import os
from pathlib import Path

from relayna_spooltail import OutcomeUnknown, RetryPolicy, SpooltailClient, task


async def render(request):
    print("Rendering", request["month"])
    return {"title": request["month"] + " report"}


async def publish(report, key):
    # A local file stands in for a provider's idempotency ledger. Deliberately
    # lose the response after recording the effect outside the broker volume.
    path = Path(os.environ["DEMO"]) / key
    with path.open("x") as receipt:
        receipt.write(report["title"])
    print("Provider accepted the report. Simulating a lost reply.")
    raise ConnectionError("reply lost")


async def lookup(key):
    path = Path(os.environ["DEMO"]) / key
    if not path.exists():
        raise OutcomeUnknown()
    print("Recovered the receipt by request key.")
    return path.read_text()


@task("monthly", version="v1", retry=RetryPolicy(retries=2))
async def monthly(ctx, request):
    report = await ctx.step("render", render, request)
    await ctx.sleep("cooldown", 1000)
    await ctx.approval("release", timeout_ms=600_000)
    title = await ctx.effect("publish", report, dispatch=publish, reconcile=lookup)
    return {"published": title}


async def main():
    root = Path(os.environ["DEMO"])
    async with SpooltailClient(
        os.environ["SPOOLTAIL_TARGET"],
        root_certificates=(root / "cert.pem").read_bytes(),
        broker_token=(root / "worker.key").read_text().strip(),
    ) as client:
        worker = monthly.bind(
            client,
            deployment="demo",
            namespace="reports",
            token=(root / "reports.key").read_text().strip(),
            poll_ms=500,
        )
        await worker.submit("july", {"month": "July"})
        answered = False
        while True:
            latest = await client.latest(worker.status, "july")
            if latest:
                event = latest.event
                if event["status"] in ("completed", "failed", "cancelled"):
                    print(event)
                    return
                if event["status"] == "waiting_for_approval" and not answered:
                    answer = input("Publish July report? [yes/no] ")
                    await worker.decide(
                        "july", event["question_id"], answer == "yes", event_id="review-1"
                    )
                    answered = True
            await worker.run_once(wait_ms=2000)


if __name__ == "__main__":
    asyncio.run(main())
