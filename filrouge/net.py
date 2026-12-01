"""net — accès HTTP robuste pour l'ingestion.

Volontairement minimal et lisible : retries avec backoff exponentiel, un
limiteur de débit simple (pour respecter les quotas : OpenAQ 60 req/min,
GDELT 1 req / 5 s…), et un helper de pagination générique.

Dépend de `requests` (voir requirements.txt).
"""
from __future__ import annotations

import time
from typing import Any, Callable, Iterator

import requests


class RateLimiter:
    """Limiteur de débit minimal : garantit un intervalle mini entre appels.

    Exemple : RateLimiter(per_minute=60) pour OpenAQ, RateLimiter(min_interval=5)
    pour GDELT.
    """

    def __init__(self, per_minute: float | None = None, min_interval: float = 0.0):
        if per_minute:
            min_interval = max(min_interval, 60.0 / per_minute)
        self.min_interval = min_interval
        self._last = 0.0

    def wait(self) -> None:
        if self.min_interval <= 0:
            return
        elapsed = time.monotonic() - self._last
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last = time.monotonic()


def get(
    url: str,
    *,
    params: dict | None = None,
    headers: dict | None = None,
    retries: int = 4,
    backoff: float = 1.5,
    timeout: int = 30,
    limiter: RateLimiter | None = None,
) -> requests.Response:
    """GET avec retries + backoff exponentiel. Lève après `retries` échecs.

    Retente sur les erreurs réseau et les codes 429 / 5xx (quota, indisponibilité
    passagère) — exactement les cas rencontrés en sourcing d'API réelles.
    """
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        if limiter:
            limiter.wait()
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"{resp.status_code} sur {resp.url}")
            resp.raise_for_status()
            return resp
        except (requests.RequestException,) as exc:  # réseau, timeout, HTTPError ci-dessus
            last_exc = exc
            if attempt < retries:
                sleep = backoff ** attempt
                time.sleep(sleep)
            else:
                break
    raise RuntimeError(f"Échec GET après {retries + 1} tentatives : {url}") from last_exc


def get_json(url: str, **kwargs: Any) -> Any:
    """GET renvoyant le JSON décodé."""
    return get(url, **kwargs).json()


def paginate(
    fetch_page: Callable[[int], list],
    *,
    start_page: int = 1,
    max_pages: int | None = None,
) -> Iterator[Any]:
    """Itère sur des pages jusqu'à une page vide (ou `max_pages`).

    `fetch_page(page) -> list` : renvoie la liste d'items d'une page, [] si épuisé.
    Découple la logique de pagination du reste du pipeline.
    """
    page = start_page
    seen = 0
    while True:
        items = fetch_page(page)
        if not items:
            return
        for item in items:
            yield item
        seen += 1
        page += 1
        if max_pages is not None and seen >= max_pages:
            return
