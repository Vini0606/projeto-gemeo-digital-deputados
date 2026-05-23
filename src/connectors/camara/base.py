from collections.abc import Generator
from typing import Any

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)


class BaseCamaraConnector:
    BASE_URL = "https://dadosabertos.camara.leg.br/api/v2"

    def __init__(self, timeout: int = 30):
        self.client = httpx.Client(
            base_url=self.BASE_URL,
            timeout=timeout,
            headers={"Accept": "application/json"},
        )

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=4, max=20),
    )
    def _get(self, endpoint: str, params: dict | None = None) -> Any:
        response = self.client.get(endpoint, params=params)
        response.raise_for_status()
        return response.json()

    def _paginate(
        self, endpoint: str, params: dict | None = None
    ) -> Generator[list[dict], None, None]:
        current_params = params or {}
        current_params.setdefault("itens", 100)

        while endpoint:
            data = self._get(endpoint, params=current_params)
            yield data["dados"]

            next_link = next(
                (l["href"] for l in data.get("links", []) if l["rel"] == "next"), None
            )
            if next_link:
                endpoint = next_link.replace(self.BASE_URL, "")
                current_params = {}
            else:
                endpoint = None
