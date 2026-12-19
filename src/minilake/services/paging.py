"""The pages of a list answer. This module imports no service, so each service can import it."""

from typing import Any, Dict, Iterable, Optional

from minilake.errors import DatabricksError


class Page:
    """The paging parameters of a list request. A page token is the offset of the next page."""

    def __init__(
        self, page_size: Optional[int] = None, max_results: Optional[int] = None, page_token: Optional[str] = None
    ):
        page_token = page_token or "0"
        self.size = page_size or max_results or 0
        self.start = int(page_token) if page_token.isdecimal() else -1
        if self.size < 0 or self.start < 0:
            raise DatabricksError(
                "INVALID_PARAMETER_VALUE",
                "The page size must be positive, and page_token must come from an earlier answer",
            )

    def of(self, key: str, items: Iterable[Any]) -> Dict[str, Any]:
        """One page of the items under `key`. Without a size, it has every item."""
        items = list(items)
        end = self.start + (self.size or len(items))
        page: Dict[str, Any] = {key: items[self.start : end]}
        return page | ({"next_page_token": str(end)} if end < len(items) else {})
