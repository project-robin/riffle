"""Email verification: syntax, disposable domains, MX, optional SMTP probe or verifier API.

Final status rules (see `classify`):
  verifier says valid                         -> verified
  no verifier, MX ok, provider says verified  -> verified   (trust Apollo/Prospeo/Hunter's own check)
  catch-all / unknown                         -> risky      (keep looking down the waterfall)
  invalid / disposable / no MX                -> invalid
"""

from __future__ import annotations

import asyncio
import secrets
from typing import Protocol

import dns.asyncresolver
import dns.exception
import dns.resolver
import httpx

from .models import Verification
from .normalize import normalize_email

DISPOSABLE = {
    "mailinator.com", "guerrillamail.com", "10minutemail.com", "tempmail.com", "yopmail.com",
    "trashmail.com", "sharklasers.com", "getnada.com", "dispostable.com", "maildrop.cc",
}
ROLE_PREFIXES = {"info", "sales", "support", "hello", "contact", "admin", "team", "office", "marketing", "hr", "jobs"}


class Verifier(Protocol):
    async def verify(self, email: str) -> Verification: ...


def is_role(email: str) -> bool:
    return email.split("@", 1)[0] in ROLE_PREFIXES


def classify(v: Verification, provider_hint: str | None, email: str) -> tuple[str, float]:
    """Return (outcome, confidence) for one found email."""
    hint_ok = (provider_hint or "").lower() in {"verified", "valid", "deliverable"}
    if v.status in ("invalid", "disposable") or not v.mx:
        return "invalid", 0.05
    if v.status == "valid":
        outcome, conf = "verified", 0.95
    elif v.status == "unknown" and hint_ok:
        outcome, conf = "verified", 0.85
    elif v.status == "catch_all":
        outcome, conf = "risky", 0.65 if hint_ok else 0.55
    else:
        outcome, conf = "risky", 0.4
    if is_role(email):
        conf -= 0.15
    return outcome, round(conf, 2)


class LiveVerifier:
    """MX lookup always; then MillionVerifier API if a key is set, else SMTP probe if enabled, else MX-only."""

    def __init__(self, http: httpx.AsyncClient, *, mv_key: str = "", smtp_probe: bool = False,
                 smtp_from: str = "verify@example.com", usd_per_check: float = 0.003):
        self.http = http
        self.mv_key = mv_key
        self.smtp_probe = smtp_probe
        self.smtp_from = smtp_from
        self.usd = usd_per_check
        self._mx: dict[str, list[str]] = {}

    async def mx_hosts(self, domain: str) -> list[str]:
        if domain not in self._mx:
            try:
                ans = await dns.asyncresolver.resolve(domain, "MX", lifetime=5)
                self._mx[domain] = [str(r.exchange).rstrip(".") for r in sorted(ans, key=lambda r: r.preference)]
            except (dns.resolver.NXDOMAIN, dns.resolver.NoAnswer, dns.resolver.NoNameservers, dns.exception.Timeout):
                self._mx[domain] = []
        return self._mx[domain]

    async def verify(self, email: str) -> Verification:
        email = normalize_email(email)
        if not email:
            return Verification("invalid", mx=False, detail="syntax")
        domain = email.split("@", 1)[1]
        if domain in DISPOSABLE:
            return Verification("disposable", mx=True, detail="disposable domain")
        mx = await self.mx_hosts(domain)
        if not mx:
            return Verification("invalid", mx=False, detail="no MX")
        if self.mv_key:
            return await self._millionverifier(email)
        if self.smtp_probe:
            return await self._smtp(email, mx[0])
        return Verification("unknown", mx=True, detail="MX only")

    async def _millionverifier(self, email: str) -> Verification:
        r = await self.http.get(
            "https://api.millionverifier.com/api/v3/",
            params={"api": self.mv_key, "email": email, "timeout": 10},
        )
        r.raise_for_status()
        result = r.json().get("result", "unknown")
        status = {"ok": "valid", "catch_all": "catch_all", "invalid": "invalid", "disposable": "disposable"}.get(result, "unknown")
        return Verification(status, mx=True, usd_cost=self.usd, detail=f"millionverifier:{result}")

    async def _smtp(self, email: str, mx_host: str) -> Verification:
        """RCPT TO the real address and a random one. Both accepted = catch-all."""
        try:
            real, fake = await asyncio.wait_for(self._rcpt(mx_host, email), timeout=15)
        except (OSError, asyncio.TimeoutError) as e:
            return Verification("unknown", mx=True, detail=f"smtp unreachable: {type(e).__name__}")
        if real is None:
            return Verification("unknown", mx=True, detail="smtp inconclusive")
        if not real:
            return Verification("invalid", mx=True, detail="smtp rejected")
        return Verification("catch_all" if fake else "valid", mx=True, detail="smtp")

    async def _rcpt(self, host: str, email: str) -> tuple[bool | None, bool]:
        reader, writer = await asyncio.open_connection(host, 25)

        async def cmd(line: str | None) -> int:
            if line is not None:
                writer.write((line + "\r\n").encode())
                await writer.drain()
            code = 0
            while True:
                resp = await reader.readline()
                if not resp:
                    return 0
                code = int(resp[:3] or 0)
                if resp[3:4] != b"-":
                    return code

        try:
            if await cmd(None) != 220 or await cmd("EHLO verify.local") != 250:
                return None, False
            if await cmd(f"MAIL FROM:<{self.smtp_from}>") != 250:
                return None, False
            real = await cmd(f"RCPT TO:<{email}>")
            fake = await cmd(f"RCPT TO:<{secrets.token_hex(8)}@{email.split('@', 1)[1]}>")
            await cmd("QUIT")
            if real >= 500:
                return False, False
            return (True if real in (250, 251) else None), fake in (250, 251)
        finally:
            writer.close()
