"""Exercise the packed JavaScript client with the installed Python task runner."""

import asyncio
import shutil
import subprocess
import tempfile
from pathlib import Path

from bridge_acceptance import credentials, env, identity, listeners
from relayna_spooltail import task

PACKAGE = Path(__file__).resolve().parents[1] / "typescript"


def install(directory):
    subprocess.run(["npm", "pack", "--pack-destination", directory], cwd=PACKAGE, check=True)
    (archive,) = directory.glob("*.tgz")
    (directory / "package.json").write_text('{"private":true}')
    subprocess.run(
        ["npm", "install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", archive],
        cwd=directory,
        check=True,
    )
    shutil.copy(PACKAGE / "test" / "submit.mjs", directory)


async def exercise(directory):
    config = env(directory, *identity(directory))
    config["SPOOLTAIL_WAKE_DEFERRED"] = "1"
    token = credentials(directory, config)["reports"]
    calls = []

    async def build(month, name):
        calls.append(name)
        return month + " " + name

    @task("monthly", version="v1")
    async def monthly(ctx, request):
        name = await ctx.wait_for_callback("file", timeout_ms=10_000)
        await ctx.approval("release", timeout_ms=10_000)
        return await ctx.step("build", build, request["month"], name)

    async with listeners(config) as (client, _, url):
        worker = monthly.bind(
            client, namespace="reports", token=token, deployment="demo", poll_ms=100
        )
        app = await asyncio.create_subprocess_exec("node", "submit.mjs", url, cwd=directory)
        try:
            async with asyncio.timeout(20):
                while app.returncode is None:
                    await worker.run_once(wait_ms=150)
                assert await app.wait() == 0
                report = await worker.verify_replay("jul")
                assert report.matches and calls == ["report"]
        finally:
            if app.returncode is None:
                app.kill()
                await app.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        install(Path(root))
        asyncio.run(exercise(Path(root)))
    print("PASS packed TypeScript submission, callback, approval, SSE and Python replay")
