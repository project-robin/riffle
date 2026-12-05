"""CRM upserts. Both targets are idempotent by design: HubSpot keys on email, Salesforce on an external ID."""

from __future__ import annotations

from typing import Protocol

import httpx

from .models import EnrichResult, Lead
from .ratelimit import PermanentError, RateLimited, TransientError
from .settings import Settings


class CRM(Protocol):
    name: str

    def payload(self, lead: Lead, res: EnrichResult) -> dict: ...

    async def upsert(self, lead: Lead, payload: dict) -> dict: ...


def _raise(r: httpx.Response, name: str) -> None:
    if r.status_code == 429:
        raise RateLimited(float(r.headers.get("retry-after", 2)), 429)
    if r.status_code >= 500:
        raise TransientError(f"{name} {r.status_code}", r.status_code)
    if r.status_code >= 400:
        raise PermanentError(f"{name} {r.status_code}: {r.text[:300]}", r.status_code)


class HubSpotCRM:
    name = "hubspot"
    url = "https://api.hubapi.com/crm/v3/objects/contacts/batch/upsert"

    def __init__(self, http: httpx.AsyncClient, token: str):
        self.http, self.token = http, token

    def payload(self, lead: Lead, res: EnrichResult) -> dict:
        props = {"email": res.email, "firstname": lead.first_name, "lastname": lead.last_name,
                 "company": lead.company_name, "website": lead.domain, "jobtitle": res.data.get("title")}
        return {k: v for k, v in props.items() if v}

    async def upsert(self, lead: Lead, payload: dict) -> dict:
        body = {"inputs": [{"idProperty": "email", "id": payload["email"], "properties": payload}]}
        r = await self.http.post(self.url, json=body, headers={"Authorization": f"Bearer {self.token}"})
        _raise(r, self.name)
        results = r.json().get("results") or [{}]
        return {"id": results[0].get("id"), "action": "created" if results[0].get("new") else "upserted"}


class SalesforceCRM:
    name = "salesforce"

    def __init__(self, http: httpx.AsyncClient, s: Settings):
        self.http = http
        self.base = f"{s.sf_instance_url.rstrip('/')}/services/data/{s.sf_api_version}/sobjects/{s.sf_object}"
        self.field = s.sf_external_id_field
        self.token = s.sf_access_token

    def payload(self, lead: Lead, res: EnrichResult) -> dict:
        p = {"FirstName": lead.first_name, "LastName": lead.last_name or "Unknown",
             "Company": lead.company_name or lead.domain or "Unknown", "Email": res.email,
             "Title": res.data.get("title"), "Website": lead.domain}
        return {k: v for k, v in p.items() if v}

    async def upsert(self, lead: Lead, payload: dict) -> dict:
        # PATCH .../sobjects/Lead/<SF_EXTERNAL_ID_FIELD>/<key>: creates or updates, never duplicates.
        r = await self.http.patch(f"{self.base}/{self.field}/{lead.key}", json=payload,
                                  headers={"Authorization": f"Bearer {self.token}"})
        _raise(r, self.name)
        body = r.json() if r.content else {}
        return {"id": body.get("id"), "action": "created" if r.status_code == 201 else "updated"}


class MockCRM:
    name = "mock"

    def __init__(self) -> None:
        self.records: dict[str, dict] = {}

    def payload(self, lead: Lead, res: EnrichResult) -> dict:
        return {"email": res.email, "first_name": lead.first_name, "last_name": lead.last_name, "domain": lead.domain}

    async def upsert(self, lead: Lead, payload: dict) -> dict:
        action = "updated" if lead.key in self.records else "created"
        self.records[lead.key] = payload
        return {"id": f"mock-{lead.key[:10]}", "action": action}


def build_crm(s: Settings, http: httpx.AsyncClient) -> CRM | None:
    if s.crm == "hubspot":
        return HubSpotCRM(http, s.hubspot_token)
    if s.crm == "salesforce":
        return SalesforceCRM(http, s)
    if s.crm == "mock":
        return MockCRM()
    return None
