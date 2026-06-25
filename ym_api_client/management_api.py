# -*- coding: utf-8 -*-
"""
Yandex Metrika Management API client.

Provides access to counter settings, goals, filters, grants, etc.
"""

import logging
from typing import Any, Dict, List, Optional

from ym_api_client.base import BaseApiClient

logger = logging.getLogger(__name__)


class ManagementApiClient:
    """Management API for Yandex Metrika."""

    def __init__(self, base_client: BaseApiClient):
        self._client = base_client

    # ---- Counters ----

    def list_counters(
        self,
        per_page: int = 100,
        offset: int = 0,
        field: Optional[str] = None,
        search_string: Optional[str] = None,
        status: Optional[str] = None,
        favorite: Optional[bool] = None,
    ) -> List[Dict[str, Any]]:
        """Get list of available counters.

        GET /management/v1/counters

        Args:
            per_page: Results per page (max 1000).
            offset: Pagination offset.
            field: Comma-separated fields to include (e.g. "id,name,site").
            search_string: Filter by site name or ID.
            status: Filter by status.
            favorite: Filter by favorite flag.

        Returns:
            List of counter dicts.
        """
        params: Dict[str, Any] = {
            "per_page": per_page,
            "offset": offset,
        }
        if field:
            params["field"] = field
        if search_string:
            params["search_string"] = search_string
        if status:
            params["status"] = status
        if favorite is not None:
            params["favorite"] = "1" if favorite else "0"

        response = self._client.get("management/v1/counters", params=params)
        return response.get("counters", [])

    def get_counter(self, counter_id: str) -> Dict[str, Any]:
        """Get info about a specific counter.

        GET /management/v1/counter/{counterId}
        """
        path = "management/v1/counter/{}".format(counter_id)
        return self._client.get(path)

    def get_counter_id_by_site(self, site_url: str) -> Optional[str]:
        """Find counter ID by site URL using search_string.

        Args:
            site_url: Domain or site URL to search for.

        Returns:
            Counter ID string or None if not found.
        """
        counters = self.list_counters(search_string=site_url)
        for c in counters:
            site = c.get("site", "").lower()
            if site_url.lower() in site:
                return str(c["id"])
        return None

    # ---- Goals ----

    def list_goals(
        self,
        counter_id: str,
        use_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get goals for a counter.

        GET /management/v1/counter/{counterId}/goals
        """
        path = "management/v1/counter/{}/goals".format(counter_id)
        params = {"useDeleted": "1" if use_deleted else "0"}
        response = self._client.get(path, params=params)
        return response.get("goals", [])

    # ---- Accounts ----

    def get_accounts(self) -> List[Dict[str, Any]]:
        """Get list of accounts with access.

        GET /management/v1/accounts
        """
        response = self._client.get("management/v1/accounts")
        return response.get("accounts", [])

    # ---- List all counter IDs (paginated) ----

    def list_all_counter_ids(self) -> List[str]:
        """Fetch all counter IDs with automatic pagination.

        Returns:
            List of counter ID strings.
        """
        all_counters = self._paginate_counters(per_page=1000, fields="id")
        return [str(c["id"]) for c in all_counters if "id" in c]

    # ---- Internal ----

    def _paginate_counters(
        self,
        per_page: int = 1000,
        fields: Optional[str] = "id,name,site",
    ) -> List[Dict[str, Any]]:
        """Fetch all counters with automatic pagination."""
        all_counters: List[Dict[str, Any]] = []
        offset = 0

        while True:
            batch = self.list_counters(per_page=per_page, offset=offset, field=fields)
            if not batch:
                break
            all_counters.extend(batch)
            if len(batch) < per_page:
                break
            offset += per_page

        return all_counters
