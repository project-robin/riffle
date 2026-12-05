"""Turn messy lead input into a normalized Lead with a stable dedupe key."""

from __future__ import annotations

import hashlib
import re
from urllib.parse import urlparse

from .models import Lead, LeadIn

_SUFFIXES = re.compile(r",?\s+(phd|mba|md|cpa|jr\.?|sr\.?|ii|iii|iv)\b\.?", re.I)
_LI_SLUG = re.compile(r"linkedin\.com/in/([^/?#]+)", re.I)
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[a-z]{2,}$", re.I)


class InvalidLead(ValueError):
    pass


def normalize_domain(value: str | None) -> str:
    if not value:
        return ""
    v = value.strip().lower()
    if "@" in v:  # someone put an email in the website column
        v = v.split("@", 1)[1]
    if "://" not in v:
        v = "http://" + v
    host = urlparse(v).hostname or ""
    host = host.removeprefix("www.").strip(".")
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError:
        pass
    return host if "." in host else ""


def normalize_linkedin(value: str | None) -> str:
    if not value:
        return ""
    m = _LI_SLUG.search(value)
    return f"https://www.linkedin.com/in/{m.group(1).lower().rstrip('/')}" if m else ""


def normalize_name(value: str | None) -> str:
    if not value:
        return ""
    v = _SUFFIXES.sub("", value).strip(" ,.")
    return " ".join(w.capitalize() if w.islower() or w.isupper() else w for w in v.split())


def normalize_email(value: str | None) -> str:
    v = (value or "").strip().lower()
    return v if _EMAIL.match(v) else ""


def _hash(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()[:24]


def normalize(raw: LeadIn | dict) -> Lead:
    lead_in = raw if isinstance(raw, LeadIn) else LeadIn.model_validate(raw)
    first, last = normalize_name(lead_in.first_name), normalize_name(lead_in.last_name)
    if (not first or not last) and lead_in.full_name:
        parts = normalize_name(lead_in.full_name).split()
        if len(parts) >= 2:
            first, last = first or parts[0], last or parts[-1]
    email = normalize_email(lead_in.email)
    domain = normalize_domain(lead_in.company_domain) or (email.split("@", 1)[1] if email else "")
    linkedin = normalize_linkedin(lead_in.linkedin_url)

    # Person identity, strongest signal first. Same person => same key => one paid lookup.
    if linkedin:
        identity = "li:" + linkedin.rsplit("/", 1)[1]
    elif first and last and domain:
        identity = f"nd:{first.lower()}|{last.lower()}|{domain}"
    elif email:
        identity = "em:" + email
    else:
        raise InvalidLead("need linkedin_url, or first_name + last_name + company_domain, or email")

    return Lead(
        key=_hash(identity),
        first_name=first,
        last_name=last,
        domain=domain,
        company_name=(lead_in.company_name or "").strip(),
        linkedin_url=linkedin,
        email=email,
        external_id=(lead_in.external_id or "").strip(),
    )
