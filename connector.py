import json
import logging
import os
import re
import time
import csv
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import parse_qs, unquote_plus, urlsplit

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


DEFAULT_ZOHO_ACCOUNTS_BASE_URL = "https://accounts.zoho.in"
DEFAULT_ZOHO_API_BASE_URL = "https://www.zohoapis.in/crm/v3"
LH_BASE_URL = "http://localhost:10888/api/v1"
DEFAULT_SYNC_INTERVAL_SECONDS = 600
ZOHO_PER_PAGE = 200
CACHE_FILE = "sync_cache.json"
LOG_FILE = "sync.log"


@dataclass
class Config:
    zoho_client_id: str
    zoho_client_secret: str
    zoho_refresh_token: str
    zoho_token_url: str
    zoho_leads_url: str
    zoho_notes_url: str
    linked_helper_campaign_id: str
    linked_helper_status_endpoints: List[str]
    sync_interval_seconds: int = DEFAULT_SYNC_INTERVAL_SECONDS
    zoho_leads_fields: str = ""
    linked_helper_mode: str = "api"
    webhook_host: str = "0.0.0.0"
    webhook_port: int = 8099
    webhook_path: str = "/webhook/linked-helper"
    webhook_secret: str = ""
    linked_helper_csv_export_enabled: bool = False
    linked_helper_csv_export_path: str = "linked_helper_import.csv"


class SafeCache:
    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.data: Dict[str, Any] = {
            "queued_profiles": [],
            "updated_status": {},
        }
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            with self.path.open("r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                queued_profiles = raw.get("queued_profiles", [])
                updated_status = raw.get("updated_status", {})
                self.data["queued_profiles"] = queued_profiles if isinstance(queued_profiles, list) else []
                self.data["updated_status"] = updated_status if isinstance(updated_status, dict) else {}
        except Exception:
            # Cache corruption should never crash service.
            self.data = {"queued_profiles": [], "updated_status": {}}

    def save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        try:
            with tmp.open("w", encoding="utf-8") as f:
                json.dump(self.data, f, ensure_ascii=False, indent=2)
            tmp.replace(self.path)
        except Exception:
            # Best effort cache write.
            pass

    def queued_set(self) -> Set[str]:
        return set(p for p in self.data.get("queued_profiles", []) if isinstance(p, str))

    def add_queued(self, profile_url: str) -> None:
        existing = self.queued_set()
        if profile_url not in existing:
            existing.add(profile_url)
            self.data["queued_profiles"] = sorted(existing)

    def last_status(self, profile_url: str) -> Optional[str]:
        statuses = self.data.get("updated_status", {})
        if not isinstance(statuses, dict):
            return None
        val = statuses.get(profile_url)
        return val if isinstance(val, str) else None

    def set_status(self, profile_url: str, status: str) -> None:
        statuses = self.data.get("updated_status")
        if not isinstance(statuses, dict):
            statuses = {}
            self.data["updated_status"] = statuses
        statuses[profile_url] = status


class SyncService:
    def __init__(self, config: Config, logger: logging.Logger, cache: SafeCache) -> None:
        self.config = config
        self.logger = logger
        self.cache = cache
        self.session = self._build_session()
        self.zoho_access_token: Optional[str] = None
        self._status_endpoint_notice_logged = False
        self.started_at = datetime.now(timezone.utc)
        self.metrics: Dict[str, Any] = {
            "webhook_total": 0,
            "webhook_updated": 0,
            "webhook_failed": 0,
            "last_webhook_at": None,
            "last_webhook_status": None,
            "last_lead_update_at": None,
            "last_lead_update_id": None,
            "last_error": None,
        }

    @staticmethod
    def _build_session() -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=5,
            connect=5,
            read=5,
            status=5,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=frozenset(["GET", "POST", "PUT"]),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    @staticmethod
    def normalize_linkedin_url(url: Any) -> str:
        if not isinstance(url, str):
            return ""
        cleaned = url.strip()
        if not cleaned:
            return ""
        try:
            parsed = urlsplit(cleaned)
        except Exception:
            return ""
        host = (parsed.netloc or "").lower()
        if ":" in host:
            host = host.split(":", 1)[0]
        if not (host == "linkedin.com" or host.endswith(".linkedin.com")):
            return ""
        path = (parsed.path or "").strip().rstrip("/")
        if not path:
            return ""
        return f"https://www.linkedin.com{path}"

    @staticmethod
    def utc_now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def _set_last_error(self, message: str) -> None:
        self.metrics["last_error"] = {
            "at": self.utc_now_iso(),
            "message": message,
        }

    def monitoring_snapshot(self) -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        uptime_seconds = int((now - self.started_at).total_seconds())
        return {
            "ok": True,
            "mode": self.config.linked_helper_mode,
            "started_at": self.started_at.isoformat(),
            "uptime_seconds": uptime_seconds,
            "metrics": self.metrics,
        }

    def refresh_zoho_token(self) -> bool:
        payload = {
            "refresh_token": self.config.zoho_refresh_token,
            "client_id": self.config.zoho_client_id,
            "client_secret": self.config.zoho_client_secret,
            "grant_type": "refresh_token",
        }
        try:
            response = self.session.post(self.config.zoho_token_url, data=payload, timeout=30)
            if response.status_code != 200:
                detail = response.text
                try:
                    parsed = response.json() if response.content else {}
                    if isinstance(parsed, dict):
                        detail = (
                            f"error={parsed.get('error', 'unknown')}, "
                            f"error_description={parsed.get('error_description', '')}"
                        )
                except Exception:
                    pass
                self.logger.error("Zoho token refresh failed: status=%s detail=%s", response.status_code, detail)
                return False
            data = response.json() if response.content else {}
            token = data.get("access_token") if isinstance(data, dict) else None
            if not token:
                if isinstance(data, dict):
                    self.logger.error(
                        "Zoho token refresh response missing access_token: error=%s error_description=%s keys=%s",
                        data.get("error", "unknown"),
                        data.get("error_description", ""),
                        sorted(data.keys()),
                    )
                else:
                    self.logger.error("Zoho token refresh response missing access_token")
                return False
            self.zoho_access_token = token
            return True
        except requests.RequestException as exc:
            self.logger.error("Zoho token refresh network error: %s", exc)
            self._set_last_error(f"Zoho token refresh network error: {exc}")
            return False
        except Exception as exc:
            self.logger.error("Zoho token refresh unexpected error: %s", exc)
            self._set_last_error(f"Zoho token refresh unexpected error: {exc}")
            return False

    def _zoho_headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Zoho-oauthtoken {self.zoho_access_token or ''}",
            "Content-Type": "application/json",
        }

    def _request_zoho(self, method: str, url: str, **kwargs: Any) -> Optional[requests.Response]:
        if not self.zoho_access_token and not self.refresh_zoho_token():
            return None

        headers = kwargs.pop("headers", {})
        merged_headers = {**self._zoho_headers(), **headers}

        try:
            response = self.session.request(method, url, headers=merged_headers, timeout=30, **kwargs)
        except requests.RequestException as exc:
            self.logger.error("Zoho API network error (%s %s): %s", method, url, exc)
            self._set_last_error(f"Zoho API network error ({method} {url}): {exc}")
            return None

        if response.status_code == 401:
            self.logger.warning("Zoho access token expired, refreshing token")
            if self.refresh_zoho_token():
                merged_headers = {**self._zoho_headers(), **headers}
                try:
                    response = self.session.request(method, url, headers=merged_headers, timeout=30, **kwargs)
                except requests.RequestException as exc:
                    self.logger.error("Zoho API retry network error (%s %s): %s", method, url, exc)
                    self._set_last_error(f"Zoho API retry network error ({method} {url}): {exc}")
                    return None

        return response

    def fetch_zoho_leads(self) -> List[Dict[str, Any]]:
        all_leads: List[Dict[str, Any]] = []
        page = 1

        while True:
            params = {"page": page, "per_page": ZOHO_PER_PAGE}
            if self.config.zoho_leads_fields:
                params["fields"] = self.config.zoho_leads_fields
            response = self._request_zoho(
                "GET",
                self.config.zoho_leads_url,
                params=params,
            )
            if response is None:
                break

            if response.status_code >= 400:
                self.logger.error(
                    "Failed to fetch Zoho leads page=%s: status=%s body=%s",
                    page,
                    response.status_code,
                    response.text,
                )
                break

            try:
                payload = response.json() if response.content else {}
                data = payload.get("data", []) if isinstance(payload, dict) else []
                page_leads = [lead for lead in data if isinstance(lead, dict)] if isinstance(data, list) else []
                all_leads.extend(page_leads)

                info = payload.get("info", {}) if isinstance(payload, dict) else {}
                more_records = bool(info.get("more_records", False)) if isinstance(info, dict) else False
                if not more_records:
                    break
                page += 1
            except Exception as exc:
                self.logger.error("Failed to parse Zoho leads response page=%s: %s", page, exc)
                break

        return all_leads

    def add_to_linked_helper_queue(self, profile_url: str) -> bool:
        url = f"{LH_BASE_URL}/campaigns/{self.config.linked_helper_campaign_id}/queue"
        payload = {"profileUrl": profile_url}
        try:
            response = self.session.post(url, json=payload, timeout=30)
        except requests.RequestException as exc:
            self.logger.error("Linked Helper connection failure while queueing %s: %s", profile_url, exc)
            return False

        if response.status_code >= 400:
            self.logger.error(
                "Linked Helper queue API failure for %s: status=%s body=%s",
                profile_url,
                response.status_code,
                response.text,
            )
            return False
        self.logger.info("Lead added to campaign: %s", profile_url)
        return True

    def fetch_linked_helper_queue(self) -> List[Dict[str, Any]]:
        url = f"{LH_BASE_URL}/campaigns/{self.config.linked_helper_campaign_id}/queue"
        try:
            response = self.session.get(url, timeout=30)
        except requests.RequestException as exc:
            self.logger.error("Linked Helper connection failure while fetching queue: %s", exc)
            return []

        if response.status_code >= 400:
            self.logger.error("Linked Helper queue fetch API failure: status=%s body=%s", response.status_code, response.text)
            return []

        try:
            payload = response.json() if response.content else {}
            if isinstance(payload, list):
                return [p for p in payload if isinstance(p, dict)]
            if isinstance(payload, dict):
                if isinstance(payload.get("data"), list):
                    return [p for p in payload.get("data", []) if isinstance(p, dict)]
                if isinstance(payload.get("items"), list):
                    return [p for p in payload.get("items", []) if isinstance(p, dict)]
            return []
        except Exception as exc:
            self.logger.error("Failed to parse Linked Helper queue response: %s", exc)
            return []

    def fetch_linked_helper_list(self, endpoint: str) -> List[Dict[str, Any]]:
        endpoint = (endpoint or "").strip()
        if not endpoint:
            return []

        if endpoint.startswith("http://") or endpoint.startswith("https://"):
            url = endpoint
        else:
            endpoint = endpoint if endpoint.startswith("/") else f"/{endpoint}"
            url = f"{LH_BASE_URL}{endpoint}"

        try:
            response = self.session.get(url, timeout=30)
        except requests.RequestException as exc:
            self.logger.error("Linked Helper connection failure while fetching %s: %s", endpoint, exc)
            return []

        if response.status_code >= 400:
            self.logger.error("Linked Helper API failure for %s: status=%s body=%s", endpoint, response.status_code, response.text)
            return []

        try:
            payload = response.json() if response.content else {}
            if isinstance(payload, list):
                return [p for p in payload if isinstance(p, dict)]
            if isinstance(payload, dict):
                if isinstance(payload.get("data"), list):
                    return [p for p in payload.get("data", []) if isinstance(p, dict)]
                if isinstance(payload.get("items"), list):
                    return [p for p in payload.get("items", []) if isinstance(p, dict)]
            return []
        except Exception as exc:
            self.logger.error("Failed to parse Linked Helper response for %s: %s", endpoint, exc)
            return []

    def fetch_linked_helper_status_profiles(self) -> List[Dict[str, Any]]:
        if not self.config.linked_helper_status_endpoints:
            if not self._status_endpoint_notice_logged:
                self.logger.warning(
                    "Linked Helper status endpoints are not configured. "
                    "Queue will be treated as input-only; status updates are skipped."
                )
                self._status_endpoint_notice_logged = True
            return []

        profiles: List[Dict[str, Any]] = []
        for endpoint in self.config.linked_helper_status_endpoints:
            items = self.fetch_linked_helper_list(endpoint)
            profiles.extend(items)
        return profiles

    @staticmethod
    def extract_zoho_lead_id(profile: Dict[str, Any]) -> str:
        candidates = [
            profile.get("zohoLeadId"),
            profile.get("leadId"),
            profile.get("lead_id"),
            profile.get("id"),
        ]
        nested_profile = profile.get("profile")
        if isinstance(nested_profile, dict):
            candidates.extend(
                [
                    nested_profile.get("zohoLeadId"),
                    nested_profile.get("leadId"),
                    nested_profile.get("lead_id"),
                    nested_profile.get("id"),
                ]
            )
        for candidate in candidates:
            if candidate is None:
                continue
            value = str(candidate).strip()
            if value:
                return value
        return ""

    def _upsert_zoho_from_profile(
        self,
        profile: Dict[str, Any],
        lead_index_by_profile: Dict[str, Dict[str, Any]],
        lead_index_by_id: Dict[str, Dict[str, Any]],
        now_iso: str,
    ) -> bool:
        if not isinstance(profile, dict):
            return False

        lead_id_hint = self.extract_zoho_lead_id(profile)
        lead = lead_index_by_id.get(lead_id_hint) if lead_id_hint else None
        profile_url = ""
        if lead is None:
            profile_url = self.normalize_linkedin_url(self.extract_profile_url(profile))
            if not profile_url:
                return False
            lead = lead_index_by_profile.get(profile_url)

        if not isinstance(lead, dict):
            if lead_id_hint:
                self.logger.info("Webhook profile has no matching Zoho lead: lead_id=%s", lead_id_hint)
            else:
                self.logger.info("Webhook profile has no matching Zoho lead: profile_url=%s", profile_url)
            return False

        lead_id = str(lead.get("id") or "").strip()
        if not lead_id:
            return False
        if not profile_url:
            profile_url = self.normalize_linkedin_url(lead.get("LinkedIn_URL", ""))

        connection_status = self.extract_connection_status(profile)
        message_sent = self.extract_message_sent(profile)
        lh_status = f"{connection_status}|messageSent={message_sent}"

        cache_key = profile_url or f"lead_id:{lead_id}"
        last_known = self.cache.last_status(cache_key)
        if last_known == lh_status:
            self.logger.info(
                "Webhook update skipped (unchanged): lead_id=%s cache_key=%s status=%s",
                lead_id,
                cache_key,
                lh_status,
            )
            return True

        updated = self.update_zoho_lead(lead_id, lh_status, now_iso)
        if not updated:
            return False

        name = self._extract_safe_name(lead)
        note_title = "Linked Helper Sync Update"
        note_content = (
            f"Profile {profile_url or 'N/A'} synced for {name}. "
            f"Status={connection_status}, messageSent={message_sent}, updatedAt={now_iso}"
        )
        self.add_zoho_note(lead_id, note_title, note_content)
        self.cache.set_status(cache_key, lh_status)
        self.cache.save()
        return True

    def process_linked_helper_webhook(
        self,
        payload: Any,
        status_override: Optional[str] = None,
        lead_id_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        leads = self.fetch_zoho_leads()
        lead_index_by_profile = self._build_zoho_index(leads)
        lead_index_by_id: Dict[str, Dict[str, Any]] = {}
        for lead in leads:
            if not isinstance(lead, dict):
                continue
            lead_id = str(lead.get("id") or "").strip()
            if lead_id:
                lead_index_by_id[lead_id] = lead
        now_iso = self.utc_now_iso()

        profiles: List[Dict[str, Any]] = []
        if isinstance(payload, dict):
            if isinstance(payload.get("data"), list):
                profiles = [p for p in payload.get("data", []) if isinstance(p, dict)]
            elif isinstance(payload.get("items"), list):
                profiles = [p for p in payload.get("items", []) if isinstance(p, dict)]
            else:
                profiles = [payload]
        elif isinstance(payload, list):
            profiles = [p for p in payload if isinstance(p, dict)]

        updated_count = 0
        for profile in profiles:
            profile = dict(profile)
            if status_override:
                profile["connectionStatus"] = status_override
            if lead_id_override and not profile.get("zohoLeadId"):
                profile["zohoLeadId"] = lead_id_override
            if self._upsert_zoho_from_profile(profile, lead_index_by_profile, lead_index_by_id, now_iso):
                updated_count += 1

        return {"received": len(profiles), "updated": updated_count}

    def run_webhook_server(self) -> None:
        service = self
        webhook_path = self.config.webhook_path
        webhook_secret = self.config.webhook_secret

        class LinkedHelperWebhookHandler(BaseHTTPRequestHandler):
            def _send_json(self, code: int, body: Dict[str, Any]) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _extract_status_override(self) -> Optional[str]:
                query = self._parse_query_params()
                value = query.get("status", "")
                if value:
                    return value
                return None

            def _extract_profile_url_override(self) -> Optional[str]:
                query = self._parse_query_params()
                value = (
                    query.get("profileUrl", "")
                    or query.get("profileurl", "")
                    or query.get("linkedinUrl", "")
                    or query.get("linkedinurl", "")
                )
                if value:
                    return value
                return None

            def _extract_lead_id_override(self) -> Optional[str]:
                query = self._parse_query_params()
                value = (
                    query.get("zohoLeadId", "")
                    or query.get("leadId", "")
                    or query.get("lead_id", "")
                    or query.get("zoholeadid", "")
                    or query.get("leadid", "")
                )
                if value:
                    return value
                return None

            def _parse_query_params(self) -> Dict[str, str]:
                path = self.path.split("?", 1)
                if len(path) != 2:
                    return {}
                parsed_qs = parse_qs(path[1], keep_blank_values=False)
                parsed: Dict[str, str] = {}
                for key, values in parsed_qs.items():
                    if not key or not values:
                        continue
                    value = values[0]
                    if value:
                        parsed[key] = unquote_plus(value)
                return parsed

            def _parse_query_params_raw(self) -> Dict[str, str]:
                path = self.path.split("?", 1)
                if len(path) != 2:
                    return {}
                query = path[1]
                parsed: Dict[str, str] = {}
                for part in query.split("&"):
                    if not part:
                        continue
                    key, _, value = part.partition("=")
                    if key and value:
                        parsed[key] = value
                return parsed

            def _log_query_diagnostics(self) -> None:
                raw = self._parse_query_params_raw()
                decoded = self._parse_query_params()
                raw_first_name = raw.get("firstName", "") or raw.get("firstname", "")
                decoded_first_name = decoded.get("firstName", "") or decoded.get("firstname", "")
                service.logger.info(
                    "Webhook query diagnostics: firstName_raw=%s firstName_decoded=%s zohoLeadId_raw=%s zohoLeadId_decoded=%s profileUrl_raw=%s profileUrl_decoded=%s",
                    raw_first_name or "MISSING",
                    decoded_first_name or "MISSING",
                    raw.get("zohoLeadId", "") or raw.get("leadId", "") or raw.get("lead_id", "") or "MISSING",
                    decoded.get("zohoLeadId", "") or decoded.get("leadId", "") or decoded.get("lead_id", "") or "MISSING",
                    raw.get("profileUrl", "") or raw.get("linkedinUrl", "") or "MISSING",
                    decoded.get("profileUrl", "") or decoded.get("linkedinUrl", "") or "MISSING",
                )
            
            def _build_payload_with_overrides(self, payload: Any) -> Any:
                profile_url = self._extract_profile_url_override()
                lead_id = self._extract_lead_id_override()
                if not profile_url:
                    if not lead_id:
                        return payload
                    if isinstance(payload, dict):
                        patched = dict(payload)
                        if not patched.get("zohoLeadId"):
                            patched["zohoLeadId"] = lead_id
                        return patched
                    if isinstance(payload, list):
                        patched_list: List[Dict[str, Any]] = []
                        for item in payload:
                            if isinstance(item, dict):
                                patched = dict(item)
                                if not patched.get("zohoLeadId"):
                                    patched["zohoLeadId"] = lead_id
                                patched_list.append(patched)
                        return patched_list
                    return {"zohoLeadId": lead_id}

                if isinstance(payload, dict):
                    patched = dict(payload)
                    if not patched.get("profileUrl"):
                        patched["profileUrl"] = profile_url
                    if lead_id and not patched.get("zohoLeadId"):
                        patched["zohoLeadId"] = lead_id
                    return patched
                if isinstance(payload, list):
                    patched_list: List[Dict[str, Any]] = []
                    for item in payload:
                        if isinstance(item, dict):
                            patched = dict(item)
                            if not patched.get("profileUrl"):
                                patched["profileUrl"] = profile_url
                            if lead_id and not patched.get("zohoLeadId"):
                                patched["zohoLeadId"] = lead_id
                            patched_list.append(patched)
                    return patched_list
                patched_payload: Dict[str, Any] = {"profileUrl": profile_url}
                if lead_id:
                    patched_payload["zohoLeadId"] = lead_id
                return patched_payload

            def do_POST(self) -> None:  # noqa: N802
                if self.path.split("?", 1)[0] != webhook_path:
                    self._send_json(404, {"error": "not_found"})
                    return
                service.metrics["webhook_total"] = int(service.metrics.get("webhook_total", 0)) + 1
                service.metrics["last_webhook_at"] = service.utc_now_iso()
                service.metrics["last_webhook_status"] = self._extract_status_override() or "UNKNOWN"
                self._log_query_diagnostics()

                if webhook_secret:
                    received_secret = (self.headers.get("X-Webhook-Secret") or "").strip()
                    if received_secret != webhook_secret:
                        self._send_json(401, {"error": "unauthorized"})
                        return

                try:
                    content_length = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    content_length = 0

                raw_body = self.rfile.read(max(0, content_length))
                try:
                    payload = json.loads(raw_body.decode("utf-8")) if raw_body else {}
                except Exception:
                    self._send_json(400, {"error": "invalid_json"})
                    return
                if isinstance(payload, dict):
                    service.logger.info("Webhook payload keys: %s", sorted(payload.keys()))
                elif isinstance(payload, list):
                    service.logger.info("Webhook payload list length: %s", len(payload))
                else:
                    service.logger.info("Webhook payload type: %s", type(payload).__name__)

                try:
                    result = service.process_linked_helper_webhook(
                        self._build_payload_with_overrides(payload),
                        status_override=self._extract_status_override(),
                        lead_id_override=self._extract_lead_id_override(),
                    )
                    service.logger.info(
                        "Webhook processed: received=%s updated=%s",
                        result.get("received", 0),
                        result.get("updated", 0),
                    )
                    service.metrics["webhook_updated"] = int(service.metrics.get("webhook_updated", 0)) + int(
                        result.get("updated", 0) or 0
                    )
                    self._send_json(200, {"ok": True, **result})
                except Exception as exc:
                    service.logger.error("Webhook processing failed: %s", exc)
                    service.metrics["webhook_failed"] = int(service.metrics.get("webhook_failed", 0)) + 1
                    service._set_last_error(f"Webhook processing failed: {exc}")
                    self._send_json(500, {"error": "internal_error"})

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/health":
                    self._send_json(200, {"ok": True, "mode": "webhook"})
                    return
                if self.path == "/status":
                    self._send_json(200, service.monitoring_snapshot())
                    return
                if self.path.split("?", 1)[0] != webhook_path:
                    self._send_json(404, {"error": "not_found"})
                    return
                self._log_query_diagnostics()

                if webhook_secret:
                    received_secret = (self.headers.get("X-Webhook-Secret") or "").strip()
                    if received_secret != webhook_secret:
                        self._send_json(401, {"error": "unauthorized"})
                        return

                status_override = self._extract_status_override()
                if not status_override:
                    self._send_json(400, {"error": "missing_status"})
                    return

                try:
                    result = service.process_linked_helper_webhook(
                        self._build_payload_with_overrides({}),
                        status_override=status_override,
                        lead_id_override=self._extract_lead_id_override(),
                    )
                    self._send_json(200, {"ok": True, **result})
                except Exception as exc:
                    service.logger.error("Webhook processing failed: %s", exc)
                    self._send_json(500, {"error": "internal_error"})

            def log_message(self, format: str, *args: Any) -> None:
                service.logger.info("Webhook server: " + format, *args)

        server = HTTPServer((self.config.webhook_host, self.config.webhook_port), LinkedHelperWebhookHandler)
        if self.config.linked_helper_csv_export_enabled:
            worker = threading.Thread(target=self._run_webhook_background_sync, daemon=True)
            worker.start()
            self.logger.info(
                "Webhook CSV export enabled. File: %s (interval=%ss)",
                self.config.linked_helper_csv_export_path,
                self.config.sync_interval_seconds,
            )
        self.logger.info(
            "Webhook server listening on http://%s:%s%s",
            self.config.webhook_host,
            self.config.webhook_port,
            self.config.webhook_path,
        )
        server.serve_forever()

    def _run_webhook_background_sync(self) -> None:
        while True:
            cycle_start = time.time()
            try:
                self.run_sync_cycle()
            except Exception as exc:
                self.logger.error("Webhook background sync failed unexpectedly: %s", exc)

            elapsed = time.time() - cycle_start
            sleep_for = max(1, self.config.sync_interval_seconds - int(elapsed))
            time.sleep(sleep_for)

    @staticmethod
    def extract_profile_url(profile: Dict[str, Any]) -> str:
        candidates = [
            profile.get("profileUrl"),
            profile.get("profile_url"),
            profile.get("linkedinUrl"),
            profile.get("linkedInUrl"),
            profile.get("linkedin_profile_url"),
            profile.get("linkedin_profile"),
            profile.get("linkedin"),
            profile.get("urlProfile"),
            profile.get("url"),
        ]
        nested_profile = profile.get("profile")
        if isinstance(nested_profile, dict):
            candidates.extend(
                [
                    nested_profile.get("profileUrl"),
                    nested_profile.get("linkedinUrl"),
                    nested_profile.get("linkedInUrl"),
                    nested_profile.get("url"),
                ]
            )
        for candidate in candidates:
            if isinstance(candidate, str) and candidate.strip():
                return candidate.strip()
        # Fallback: Linked Helper payload shapes can vary, so scan nested values
        # and pick the first string that looks like a LinkedIn URL.
        found = SyncService._find_linkedin_url_deep(profile)
        if found:
            return found
        return ""

    @staticmethod
    def _find_linkedin_url_deep(value: Any) -> str:
        if isinstance(value, str):
            normalized = SyncService.normalize_linkedin_url(value)
            return normalized
        if isinstance(value, dict):
            for nested in value.values():
                found = SyncService._find_linkedin_url_deep(nested)
                if found:
                    return found
            return ""
        if isinstance(value, list):
            for nested in value:
                found = SyncService._find_linkedin_url_deep(nested)
                if found:
                    return found
            return ""
        return ""

    @staticmethod
    def extract_connection_status(profile: Dict[str, Any]) -> str:
        value = profile.get("connectionStatus")
        if not value:
            value = profile.get("status")
        if not value:
            value = profile.get("state")
        nested_profile = profile.get("profile")
        if not value and isinstance(nested_profile, dict):
            value = nested_profile.get("connectionStatus") or nested_profile.get("status") or nested_profile.get("state")
        return str(value or "UNKNOWN")

    @staticmethod
    def extract_message_sent(profile: Dict[str, Any]) -> bool:
        value = profile.get("messageSent", None)
        nested_profile = profile.get("profile")
        if value is None and isinstance(nested_profile, dict):
            value = nested_profile.get("messageSent", None)
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.strip().lower() in {"true", "1", "yes", "sent"}
        if isinstance(value, (int, float)):
            return bool(value)
        return False

    def update_zoho_lead(self, lead_id: str, lh_status: str, timestamp: str) -> bool:
        url = f"{self.config.zoho_leads_url}/{lead_id}"
        payload = {
            "data": [
                {
                    "id": lead_id,
                    "LH_Status": lh_status,
                    "LH_Last_Update": timestamp,
                }
            ]
        }
        response = self._request_zoho("PUT", url, json=payload)
        if response is None:
            return False
        if response.status_code >= 400:
            self.logger.error("Failed to update Zoho lead %s: status=%s body=%s", lead_id, response.status_code, response.text)
            self._set_last_error(
                f"Failed to update Zoho lead {lead_id}: status={response.status_code} body={response.text}"
            )
            return False
        self.logger.info("Lead updated in Zoho: lead_id=%s status=%s", lead_id, lh_status)
        self.metrics["last_lead_update_at"] = self.utc_now_iso()
        self.metrics["last_lead_update_id"] = lead_id
        return True

    def add_zoho_note(self, lead_id: str, note_title: str, note_content: str) -> bool:
        payload = {
            "data": [
                {
                    "Note_Title": note_title,
                    "Note_Content": note_content,
                    "Parent_Id": lead_id,
                    "$se_module": "Leads",
                }
            ]
        }
        response = self._request_zoho("POST", self.config.zoho_notes_url, json=payload)
        if response is None:
            return False
        if response.status_code >= 400:
            self.logger.error("Failed to add Zoho note for lead %s: status=%s body=%s", lead_id, response.status_code, response.text)
            return False
        return True

    def _build_zoho_index(self, leads: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        index: Dict[str, Dict[str, Any]] = {}
        for lead in leads:
            if not isinstance(lead, dict):
                continue
            profile_url = self.normalize_linkedin_url(lead.get("LinkedIn_URL", ""))
            if profile_url:
                index[profile_url] = lead
        return index

    def _extract_safe_name(self, lead: Dict[str, Any]) -> str:
        first_name = str(lead.get("First_Name") or "").strip()
        last_name = str(lead.get("Last_Name") or "").strip()
        full_name = (first_name + " " + last_name).strip()
        return full_name or "Unknown Lead"

    def _export_leads_to_csv(self, leads: List[Dict[str, Any]], queued_profiles: Set[str]) -> int:
        rows: List[Dict[str, str]] = []
        now_iso = self.utc_now_iso()
        for lead in leads:
            if not isinstance(lead, dict):
                continue
            profile_url = self.normalize_linkedin_url(lead.get("LinkedIn_URL", ""))
            if not profile_url or profile_url in queued_profiles:
                continue

            rows.append(
                {
                    "profileUrl": profile_url,
                    "firstName": str(lead.get("First_Name") or "").strip(),
                    "lastName": str(lead.get("Last_Name") or "").strip(),
                    "zohoLeadId": str(lead.get("id") or "").strip(),
                    "exportedAt": now_iso,
                }
            )
            queued_profiles.add(profile_url)
            self.cache.add_queued(profile_url)

        if not rows:
            return 0

        csv_path = Path(self.config.linked_helper_csv_export_path)
        write_header = not csv_path.exists() or csv_path.stat().st_size == 0
        with csv_path.open("a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["profileUrl", "firstName", "lastName", "zohoLeadId", "exportedAt"])
            if write_header:
                writer.writeheader()
            writer.writerows(rows)

        self.cache.save()
        return len(rows)

    def run_sync_cycle(self) -> None:
        leads = self.fetch_zoho_leads()
        lead_index = self._build_zoho_index(leads)
        queued_profiles = self.cache.queued_set()

        if self.config.linked_helper_mode == "webhook":
            if self.config.linked_helper_csv_export_enabled:
                exported = self._export_leads_to_csv(leads, queued_profiles)
                if exported > 0:
                    self.logger.info(
                        "Exported %s new leads to CSV for Linked Helper import: %s",
                        exported,
                        self.config.linked_helper_csv_export_path,
                    )
            return

        # Include currently queued Linked Helper profiles to avoid duplicate enqueueing
        # if the local cache is stale or was deleted.
        existing_queue_profiles = self.fetch_linked_helper_queue()
        for profile in existing_queue_profiles:
            if not isinstance(profile, dict):
                continue
            profile_url = self.normalize_linkedin_url(profile.get("profileUrl", ""))
            if not profile_url:
                continue
            queued_profiles.add(profile_url)
            self.cache.add_queued(profile_url)
        self.cache.save()

        for lead in leads:
            try:
                if not isinstance(lead, dict):
                    continue
                profile_url = self.normalize_linkedin_url(lead.get("LinkedIn_URL", ""))
                if not profile_url:
                    lead_id = str(lead.get("id") or "unknown")
                    self.logger.warning("Lead skipped due to missing LinkedIn URL: lead_id=%s", lead_id)
                    continue

                if profile_url in queued_profiles:
                    continue

                if self.add_to_linked_helper_queue(profile_url):
                    self.cache.add_queued(profile_url)
                    queued_profiles.add(profile_url)
                    self.cache.save()
            except Exception as exc:
                self.logger.error("Failed processing Zoho lead record safely: %s", exc)
                continue

        profiles = self.fetch_linked_helper_status_profiles()
        now_iso = self.utc_now_iso()

        for profile in profiles:
            try:
                if not isinstance(profile, dict):
                    continue

                profile_url = self.normalize_linkedin_url(self.extract_profile_url(profile))
                if not profile_url:
                    continue

                lead = lead_index.get(profile_url)
                if not isinstance(lead, dict):
                    continue

                lead_id = str(lead.get("id") or "").strip()
                if not lead_id:
                    continue

                connection_status = self.extract_connection_status(profile)
                message_sent = self.extract_message_sent(profile)
                lh_status = f"{connection_status}|messageSent={message_sent}"

                last_known = self.cache.last_status(profile_url)
                if last_known == lh_status:
                    continue

                updated = self.update_zoho_lead(lead_id, lh_status, now_iso)
                if not updated:
                    continue

                name = self._extract_safe_name(lead)
                note_title = "Linked Helper Sync Update"
                note_content = (
                    f"Profile {profile_url} synced for {name}. "
                    f"Status={connection_status}, messageSent={message_sent}, updatedAt={now_iso}"
                )
                self.add_zoho_note(lead_id, note_title, note_content)
                self.cache.set_status(profile_url, lh_status)
                self.cache.save()
            except Exception as exc:
                self.logger.error("Failed processing Linked Helper profile safely: %s", exc)
                continue


def configure_logging() -> logging.Logger:
    logger = logging.getLogger("zoho_lh_sync")
    logger.setLevel(logging.INFO)

    if logger.handlers:
        return logger

    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger


def load_config() -> Config:
    load_dotenv()

    zoho_client_id = (os.getenv("ZOHO_CLIENT_ID") or "").strip()
    zoho_client_secret = (os.getenv("ZOHO_CLIENT_SECRET") or "").strip()
    zoho_refresh_token = (os.getenv("ZOHO_REFRESH_TOKEN") or "").strip()
    zoho_accounts_base_url = (os.getenv("ZOHO_ACCOUNTS_BASE_URL") or DEFAULT_ZOHO_ACCOUNTS_BASE_URL).strip().rstrip("/")
    zoho_api_base_url = (os.getenv("ZOHO_API_BASE_URL") or DEFAULT_ZOHO_API_BASE_URL).strip().rstrip("/")
    campaign_id = (os.getenv("LINKED_HELPER_CAMPAIGN_ID") or "").strip()
    status_endpoints_raw = (os.getenv("LINKED_HELPER_STATUS_ENDPOINTS") or "").strip()
    interval_raw = (os.getenv("SYNC_INTERVAL_SECONDS") or str(DEFAULT_SYNC_INTERVAL_SECONDS)).strip()
    zoho_leads_fields = (os.getenv("ZOHO_LEADS_FIELDS") or "").strip()
    linked_helper_mode_raw = (os.getenv("LINKED_HELPER_MODE") or "").strip().lower()
    webhook_host = (os.getenv("WEBHOOK_HOST") or "0.0.0.0").strip()
    webhook_port_raw = (os.getenv("WEBHOOK_PORT") or "8099").strip()
    webhook_path = (os.getenv("WEBHOOK_PATH") or "/webhook/linked-helper").strip()
    webhook_secret = (os.getenv("WEBHOOK_SECRET") or "").strip()
    linked_helper_csv_export_enabled_raw = (os.getenv("LINKED_HELPER_CSV_EXPORT_ENABLED") or "").strip().lower()
    linked_helper_csv_export_path = (os.getenv("LINKED_HELPER_CSV_EXPORT_PATH") or "linked_helper_import.csv").strip()
    status_endpoints = [ep.strip() for ep in status_endpoints_raw.split(",") if ep.strip()]

    missing = []
    if not zoho_client_id:
        missing.append("ZOHO_CLIENT_ID")
    if not zoho_client_secret:
        missing.append("ZOHO_CLIENT_SECRET")
    if not zoho_refresh_token:
        missing.append("ZOHO_REFRESH_TOKEN")
    if not linked_helper_mode_raw:
        linked_helper_mode = "webhook" if not campaign_id else "api"
    else:
        linked_helper_mode = linked_helper_mode_raw

    if linked_helper_mode == "api" and not campaign_id:
        missing.append("LINKED_HELPER_CAMPAIGN_ID")

    if missing:
        raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

    try:
        interval = int(interval_raw)
        if interval <= 0:
            interval = DEFAULT_SYNC_INTERVAL_SECONDS
    except ValueError:
        interval = DEFAULT_SYNC_INTERVAL_SECONDS

    try:
        webhook_port = int(webhook_port_raw)
        if webhook_port <= 0 or webhook_port > 65535:
            webhook_port = 8099
    except ValueError:
        webhook_port = 8099

    if not webhook_path.startswith("/"):
        webhook_path = f"/{webhook_path}"

    if linked_helper_mode not in {"api", "webhook"}:
        linked_helper_mode = "api"

    if not zoho_leads_fields:
        zoho_leads_fields = "id,First_Name,Last_Name,LinkedIn_URL,LH_Status,LH_Last_Update"

    linked_helper_csv_export_enabled = linked_helper_csv_export_enabled_raw in {"1", "true", "yes", "on"}
    if linked_helper_mode == "webhook" and linked_helper_csv_export_enabled_raw == "":
        linked_helper_csv_export_enabled = True

    return Config(
        zoho_client_id=zoho_client_id,
        zoho_client_secret=zoho_client_secret,
        zoho_refresh_token=zoho_refresh_token,
        zoho_token_url=f"{zoho_accounts_base_url}/oauth/v2/token",
        zoho_leads_url=f"{zoho_api_base_url}/Leads",
        zoho_notes_url=f"{zoho_api_base_url}/Notes",
        linked_helper_campaign_id=campaign_id,
        linked_helper_status_endpoints=status_endpoints,
        sync_interval_seconds=interval,
        zoho_leads_fields=zoho_leads_fields,
        linked_helper_mode=linked_helper_mode,
        webhook_host=webhook_host,
        webhook_port=webhook_port,
        webhook_path=webhook_path,
        webhook_secret=webhook_secret,
        linked_helper_csv_export_enabled=linked_helper_csv_export_enabled,
        linked_helper_csv_export_path=linked_helper_csv_export_path,
    )


def _mask_secret(value: str, visible_prefix: int = 6) -> str:
    clean = (value or "").strip()
    if not clean:
        return "MISSING"
    prefix = clean[:visible_prefix]
    return f"{prefix}... (len={len(clean)})"


def main() -> None:
    logger = configure_logging()

    try:
        config = load_config()
    except Exception as exc:
        logger.error("Configuration error: %s", exc)
        raise

    cache = SafeCache(CACHE_FILE)
    service = SyncService(config=config, logger=logger, cache=cache)

    logger.info("Starting Zoho CRM <-> Linked Helper sync service")
    logger.info("Linked Helper mode: %s", config.linked_helper_mode)
    logger.info("Sync interval: %s seconds", config.sync_interval_seconds)
    logger.info("Zoho token URL: %s", config.zoho_token_url)
    logger.info(
        "Credential diagnostics: client_id=%s client_secret=%s refresh_token=%s",
        _mask_secret(config.zoho_client_id),
        _mask_secret(config.zoho_client_secret),
        _mask_secret(config.zoho_refresh_token),
    )

    if config.linked_helper_mode == "webhook":
        logger.info(
            "Webhook mode enabled. Endpoint: http://%s:%s%s",
            config.webhook_host,
            config.webhook_port,
            config.webhook_path,
        )
        service.run_webhook_server()
        return

    while True:
        cycle_start = time.time()
        try:
            service.run_sync_cycle()
        except Exception as exc:
            logger.error("Sync cycle failed unexpectedly but service will continue: %s", exc)

        elapsed = time.time() - cycle_start
        sleep_for = max(1, config.sync_interval_seconds - int(elapsed))
        logger.info("Sync cycle complete. Sleeping for %s seconds", sleep_for)
        time.sleep(sleep_for)


if __name__ == "__main__":
    main()
