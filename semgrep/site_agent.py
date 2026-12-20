# Fixture for site_agent.yaml: `semgrep --test semgrep/` checks that each rule
# fires on the lines marked `ruleid` and on no line marked `ok`.
import subprocess

import httpx
from pydantic import BaseModel, Field


def timeouts(cmd: list[str]) -> None:
    # ruleid: subprocess-without-timeout
    subprocess.check_output(cmd, stderr=subprocess.STDOUT, encoding="utf-8")
    # ruleid: subprocess-without-timeout
    subprocess.run(cmd, check=True)
    # ok: subprocess-without-timeout
    subprocess.run(cmd, check=True, timeout=30)
    with subprocess.Popen(cmd, stdout=subprocess.PIPE) as process:
        # ruleid: subprocess-without-timeout
        process.communicate()
        # ok: subprocess-without-timeout
        process.communicate(timeout=5)
        # ok: subprocess-without-timeout
        process.wait(5)
        try:
            process.communicate(timeout=1)
        except subprocess.TimeoutExpired:
            process.kill()
            # ok: subprocess-without-timeout
            process.communicate()
    proc = subprocess.Popen(cmd)
    # ruleid: subprocess-without-timeout
    proc.wait()


def unrelated_wait(event) -> None:
    # ok: subprocess-without-timeout
    event.wait()


def tls(settings: dict, client) -> None:
    # ok: tls-verification-default-off
    httpx.Client(verify=settings.get("verify_ssl", True))
    # ruleid: tls-verification-default-off
    httpx.Client(verify=settings.get("waldur_verify_ssl", False))
    # ok: tls-verification-default-off
    settings.get("dry_run", False)
    # ok: tls-verification-default-off
    settings.get("use_starttls", False)
    # ruleid: tls-verification-default-off
    client.verify_ssl = False
    # ok: tls-verification-default-off
    settings.get("insecure_skip_verify", False)


class Settings(BaseModel):
    # ruleid: tls-verification-default-off
    verify_ssl: bool = False
    # ruleid: tls-verification-default-off
    waldur_verify_ssl: bool | None = Field(default=False, description="x")
    # ruleid: tls-verification-default-off
    verify_cert: bool = Field(
        default=False,
        description="x",
    )
    # ok: tls-verification-default-off
    verify_tls: bool = True
    # ok: tls-verification-default-off
    dry_run: bool = False
    # ok: tls-verification-default-off
    use_starttls: bool | None = Field(default=False, description="x")
    # ok: tls-verification-default-off
    use_ssl: bool = False
    # ok: tls-verification-default-off
    insecure_skip_tls_verify: bool = False
    # ok: tls-verification-default-off
    disable_verify: bool | None = Field(default=False, description="x")
    # ok: tls-verification-default-off
    no_verify: bool = False


def http_timeouts(client: httpx.Client, worker, url: str) -> None:
    # ruleid: httpx-timeout-disabled
    client.get(url, timeout=None)
    # ruleid: httpx-timeout-disabled
    httpx.Client(timeout=httpx.Timeout(None))
    # ok: httpx-timeout-disabled
    client.get(url, timeout=30)
    # ok: httpx-timeout-disabled
    httpx.post(url, timeout=None)  # noqa: S113 -- ruff's case, not this rule's
    # ok: httpx-timeout-disabled
    worker.join(timeout=None)


class Client:
    def _sanitize_sacctmgr_value(self, value: str) -> str:
        return value.replace('"', "")

    def create(self, name: str, description: str, parent: str) -> list[str]:
        return [
            "add",
            "account",
            name,
            # ok: sacctmgr-quoted-value-unsanitized
            f'description="{self._sanitize_sacctmgr_value(description)}"',
            # ruleid: sacctmgr-quoted-value-unsanitized
            f'parent="{parent}"',
            # ok: sacctmgr-quoted-value-unsanitized
            f"parent={parent}",
        ]
