"""HTTP client and sink base classes for ReLeased."""

from __future__ import annotations

import uuid
from http import HTTPStatus
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlparse

from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from hotglue_singer_sdk.target_sdk.auth import BearerTokenAuthenticator
from hotglue_singer_sdk.target_sdk.client import HotglueBaseSink, HotglueSink

if TYPE_CHECKING:
    import requests


def _http_error_fallback(response: requests.Response, text: str) -> str:
    return text or response.reason or f"HTTP {response.status_code}"


def _format_released_errors(body: dict) -> list[str]:
    parts: list[str] = []
    for err in body.get("Errors") or []:
        if not isinstance(err, dict):
            continue
        code = err.get("Code")
        message = err.get("Message")
        if code and message:
            parts.append(f"{code}: {message}")
        elif message:
            parts.append(str(message))
        elif code:
            parts.append(str(code))
    return parts


def format_released_api_error(response: requests.Response) -> str:
    """Prefer Re-Leased Errors[].Code/Message over empty Detail JSON."""
    text = (response.text or "").strip()
    try:
        body = response.json()
    except ValueError:
        return _http_error_fallback(response, text)

    if not isinstance(body, dict):
        return _http_error_fallback(response, text)

    parts = _format_released_errors(body)
    if parts:
        return "; ".join(parts)

    detail = body.get("Detail")
    title = body.get("Title")
    if detail:
        return f"{title}: {detail}" if title else str(detail)
    if title:
        return str(title)
    return _http_error_fallback(response, text)


class ReLeasedAuthenticator(BearerTokenAuthenticator):
    """Bearer auth using access_token (same config key as tap-released)."""

    @property
    def auth_headers(self) -> dict:
        """Return Authorization headers for the ReLeased API.

        Returns:
            Dict with a Bearer Authorization header.
        """
        return {"Authorization": f"Bearer {self._config['access_token']}"}


class ReLeasedSink(HotglueBaseSink):
    """ReLeased Base target sink class for sinks."""

    @property
    def base_url(self) -> str:
        """Return the ReLeased API base URL.

        Hardcoded so Hotglue OAuth api_url (entity auth callback) cannot
        override the destination host.
        """
        return "https://api.re-leased.com/api"

    @property
    def authenticator(self) -> Any:
        """Return the authenticator for outbound requests.

        Returns:
            A ReLeasedAuthenticator bound to this target.
        """
        return ReLeasedAuthenticator(self._target)

    @property
    def http_headers(self) -> dict:
        """Return extra HTTP headers for each request.

        Returns:
            Dict including a fresh Idempotency-Key.
        """
        return {"Idempotency-Key": str(uuid.uuid4())}

    def validate_response(self, response: requests.Response) -> None:
        """Raise with Re-Leased Errors[].Message (e.g. overpayment) visible."""
        if (
            response.status_code == HTTPStatus.TOO_MANY_REQUESTS
            or response.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR
        ):
            raise RetriableAPIError(self.response_error_message(response), response)
        if HTTPStatus.BAD_REQUEST <= response.status_code < HTTPStatus.INTERNAL_SERVER_ERROR:
            raise FatalAPIError(format_released_api_error(response))


class ReLeasedRecordSink(ReLeasedSink, HotglueSink):
    """Record sink base. All writes are scoped to config company_id (a Company)."""

    name = "ReLeasedRecordSink"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        """Pass the record through unchanged.

        Args:
            record: Singer record payload for this stream.
            context: SDK batch/context dict (unused here).

        Returns:
            The same record dict.
        """
        return record

    def _apply_sdk_id(self, record: dict, *, id_key: str = "Id") -> dict:
        """Copy SDK id from id-snapshot lookup onto the ReLeased id field.

        TargetHotglue.get_record_id sets lowercase id from
        {stream}_{flow}.snapshot.csv. ReLeased APIs use Id or
        GlobalIdentifier.
        """
        payload = dict(record)
        sdk_id = payload.pop("id", None)
        if sdk_id and not payload.get(id_key):
            payload[id_key] = str(sdk_id)
        return payload

    def _with_company_id(self, record: dict, *, id_key: str = "Id") -> dict:
        """Copy record and set CompanyId on create when id_key is absent.

        Args:
            record: Sink record (contact, invoice, credit note, etc.).
            id_key: Field that marks an existing ReLeased row. Default Id;
                contacts use GlobalIdentifier (the contact's API Id).

        Returns:
            A shallow copy of record, with CompanyId set from config when
            creating (no value at id_key).
        """
        payload = dict(record)
        if not payload.get(id_key):
            payload["CompanyId"] = self.config["company_id"]
        return payload

    def _company_params(self) -> dict[str, str]:
        """Query params for endpoints that take companyId (TaxTypes, accounts)."""
        return {"companyId": self.config["company_id"]}

    def _page_company_rows(
        self,
        endpoint: str,
        *,
        extra_params: dict[str, str] | None = None,
    ) -> list[dict]:
        """GET endpoint pages for this company into a flat Data list.

        Args:
            endpoint: API path (e.g. /tracking-categories).
            extra_params: Extra query params (e.g. category=Class).

        Returns:
            Concatenated Data rows from all pages.
        """
        rows: list[dict] = []
        params: dict[str, str] = {**self._company_params(), **(extra_params or {})}

        while True:
            response = self.request_api("GET", endpoint=endpoint, params=dict(params))
            body = response.json()
            rows.extend(body.get("Data") or [])

            next_url = (body.get("MetaData") or {}).get("NextPageUrl")
            if not next_url:
                break
            query = parse_qs(urlparse(next_url).query)
            from_id = (query.get("fromId") or [None])[0]
            if not from_id:
                break
            params = {**self._company_params(), **(extra_params or {}), "fromId": from_id}

        return rows

    def upsert_record(self, record: dict, context: dict) -> tuple[Any, bool, dict]:
        """POST to create, or PUT when Id is present (ReLeased API convention).

        Args:
            record: Already-preprocessed payload for the destination API.
            context: SDK batch/context dict (unused here).

        Returns:
            Tuple of (record_id, success, state_updates) where record_id
            is the ReLeased Id, success is always True on HTTP success,
            and state_updates may include is_updated.
        """
        state_updates: dict = {}
        method = "POST"
        if record.get("Id"):
            method = "PUT"
            state_updates["is_updated"] = True

        response = self.request_api(method, endpoint=self.endpoint, request_data=record)
        record_id = record["Id"] if method == "PUT" else response.json()["Data"]["Id"]
        return record_id, True, state_updates


class CodeKeyedSink(ReLeasedRecordSink):
    """Create-only sink for company-scoped endpoints keyed by a unique Code."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize with the company's Code to Id cache not yet loaded."""
        super().__init__(*args, **kwargs)
        self._existing_id_by_casefolded_code: dict[str, str] | None = None

    def _fetch_existing_id_by_casefolded_code(self) -> dict[str, str]:
        """Page GET endpoint for this Company into a casefolded Code to Id map."""
        existing_id_by_casefolded_code: dict[str, str] = {}
        params = self._company_params()

        while True:
            body = self.request_api("GET", endpoint=self.endpoint, params=params).json()
            for row in body.get("Data") or []:
                if row.get("Code") and row.get("Id"):
                    existing_id_by_casefolded_code[str(row["Code"]).casefold()] = row["Id"]

            next_url = (body.get("MetaData") or {}).get("NextPageUrl")
            from_id = (parse_qs(urlparse(next_url or "").query).get("fromId") or [None])[0]
            if not from_id:
                return existing_id_by_casefolded_code
            params = {**self._company_params(), "fromId": from_id}

    def _existing_id_for_code(self, code: str | None) -> str | None:
        """Return the Id of the company row with this Code, loading rows on first use."""
        if not code:
            return None
        if self._existing_id_by_casefolded_code is None:
            self._existing_id_by_casefolded_code = self._fetch_existing_id_by_casefolded_code()
        return self._existing_id_by_casefolded_code.get(str(code).casefold())

    def _create_and_cache_id(self, payload: dict) -> str:
        """POST payload with companyId and remember the new Id under its Code."""
        response = self.request_api(
            "POST",
            endpoint=self.endpoint,
            params=self._company_params(),
            request_data=payload,
        )
        record_id = response.json()["Data"]["Id"]
        if self._existing_id_by_casefolded_code is not None and payload.get("Code"):
            self._existing_id_by_casefolded_code[str(payload["Code"]).casefold()] = record_id
        return record_id
