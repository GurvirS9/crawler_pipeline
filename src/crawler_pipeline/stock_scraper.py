"""
stock_scraper.py
================
Stock / free-image-site scraper for the Digital Asset Protection Crawler Pipeline.

Supports three sites, each with an official free JSON API:
  • Unsplash  — https://unsplash.com/developers   (50 req/hr free)
  • Pexels    — https://www.pexels.com/api/        (200 req/hr free)
  • Pixabay   — https://pixabay.com/api/docs/      (5 000 req/hr free)

Usage (via main.py):
    python main.py --standalone --source stock
    python main.py --standalone --source stock --keywords "nature,landscape" --limit 20
    python main.py --standalone --source stock --output ./my_assets

Output layout:
    assets/
    ├── <sha256>_unsplash.jpg
    ├── <sha256>_pexels.jpg
    ├── <sha256>_pixabay.jpg
    └── stock_manifest.json

If an API key is missing the corresponding site is skipped with a warning.
"""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import json
from pathlib import Path
from typing import Optional

import aiohttp

from .config import PipelineConfig, StockConfig
from .crawler import BaseCrawler
from .utils import get_logger, async_retry, MediaItem

logger = get_logger("stock_scraper")

# ── MIME → extension mapping ───────────────────────────────────────────────────
_IMAGE_MIME: dict[str, str] = {
    "image/jpeg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
    "image/gif": "gif",
}

# ── API endpoints ──────────────────────────────────────────────────────────────
_UNSPLASH_SEARCH = "https://api.unsplash.com/search/photos"
_PEXELS_SEARCH   = "https://api.pexels.com/v1/search"
_PIXABAY_SEARCH  = "https://pixabay.com/api/"


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _sha256_url(url: str) -> str:
    """Return the SHA-256 hex digest of *url* (used as filename stem)."""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def _ext_from_url(url: str) -> str:
    """Derive a file extension from a URL; defaults to 'jpg'."""
    url_lower = url.lower().split("?")[0]
    for ext in ("jpg", "jpeg", "png", "webp", "gif"):
        if url_lower.endswith(f".{ext}"):
            return "jpg" if ext == "jpeg" else ext
    return "jpg"


def _ext_from_content_type(ct: str) -> Optional[str]:
    base = ct.split(";")[0].strip().lower()
    return _IMAGE_MIME.get(base)


# ─────────────────────────────────────────────────────────────────────────────
# Stock Manifest  (mirrors standalone.Manifest, kept separate to avoid coupling)
# ─────────────────────────────────────────────────────────────────────────────

class StockManifest:
    """
    Thin wrapper around stock_manifest.json.

    Provides O(1) URL-seen lookup and flushes to disk after each save.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._entries: list[dict] = []
        self._seen_urls: set[str] = set()
        self._load()

    def _load(self) -> None:
        if self._path.exists():
            try:
                data = json.loads(self._path.read_text(encoding="utf-8"))
                self._entries = data if isinstance(data, list) else []
                self._seen_urls = {e["media_url"] for e in self._entries if "media_url" in e}
                logger.info("Stock manifest loaded — %d existing entries.", len(self._entries))
            except (json.JSONDecodeError, OSError) as exc:
                logger.warning("Could not load stock manifest (%s) — starting fresh.", exc)

    def is_seen(self, media_url: str) -> bool:
        return media_url in self._seen_urls

    def add(self, entry: dict) -> None:
        self._entries.append(entry)
        self._seen_urls.add(entry["media_url"])
        self._flush()

    def _flush(self) -> None:
        try:
            self._path.write_text(
                json.dumps(self._entries, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
        except OSError as exc:
            logger.error("Failed to write stock manifest: %s", exc)


# ─────────────────────────────────────────────────────────────────────────────
# API clients — each returns a list of dicts with keys:
#   media_url, post_url, site, keyword
# ─────────────────────────────────────────────────────────────────────────────

class UnsplashClient:
    """
    Thin async client for the Unsplash Search Photos endpoint.

    Docs: https://unsplash.com/documentation#search-photos
    Rate: 50 req/hr (demo) — upgradeable to 5 000 req/hr on approval.
    """

    def __init__(self, access_key: str) -> None:
        self._key = access_key

    async def search(
        self,
        keyword: str,
        limit: int,
        session: aiohttp.ClientSession,
    ) -> list[dict]:
        if not self._key:
            logger.warning("Unsplash: UNSPLASH_ACCESS_KEY not set — skipping.")
            return []

        per_page = min(limit, 30)  # API max per page is 30
        params = {
            "query": keyword,
            "per_page": per_page,
            "client_id": self._key,
        }
        try:
            async with session.get(
                _UNSPLASH_SEARCH,
                params=params,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
        except Exception as exc:
            logger.error("Unsplash search error for %r: %s", keyword, exc)
            return []

        results = []
        for photo in data.get("results", []):
            # Use the "full" size; fall back to "regular"
            media_url = photo.get("urls", {}).get("full") or photo.get("urls", {}).get("regular")
            if not media_url:
                continue
            post_url = photo.get("links", {}).get("html", media_url)
            results.append({
                "media_url": media_url,
                "post_url": post_url,
                "site": "unsplash",
                "keyword": keyword,
                "timestamp": photo.get("created_at", datetime.datetime.utcnow().isoformat() + "Z"),
            })

        logger.info("Unsplash: %d result(s) for %r", len(results), keyword)
        return results[:limit]


class PexelsClient:
    """
    Thin async client for the Pexels Search Photos endpoint.

    Docs: https://www.pexels.com/api/documentation/#photos-search
    Rate: 200 req/hr, 20 000 req/month (free).
    """

    def __init__(self, api_key: str) -> None:
        self._key = api_key

    async def search(
        self,
        keyword: str,
        limit: int,
        session: aiohttp.ClientSession,
    ) -> list[dict]:
        if not self._key:
            logger.warning("Pexels: PEXELS_API_KEY not set — skipping.")
            return []

        per_page = min(limit, 80)  # API max per page is 80
        params = {"query": keyword, "per_page": per_page}
        headers = {"Authorization": self._key}
        try:
            async with session.get(
                _PEXELS_SEARCH,
                params=params,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
        except Exception as exc:
            logger.error("Pexels search error for %r: %s", keyword, exc)
            return []

        results = []
        for photo in data.get("photos", []):
            # "original" is the largest size
            src = photo.get("src", {})
            media_url = src.get("original") or src.get("large2x") or src.get("large")
            if not media_url:
                continue
            post_url = photo.get("url", media_url)
            results.append({
                "media_url": media_url,
                "post_url": post_url,
                "site": "pexels",
                "keyword": keyword,
                "timestamp": datetime.datetime.utcnow().isoformat() + "Z",
            })

        logger.info("Pexels: %d result(s) for %r", len(results), keyword)
        return results[:limit]


class PixabayClient:
    """
    Thin async client for the Pixabay Image Search API.

    Docs: https://pixabay.com/api/docs/
    Rate: 5 000 req/hr (very generous free tier).
    """

    def __init__(self, api_key: str) -> None:
        self._key = api_key

    async def search(
        self,
        keyword: str,
        limit: int,
        session: aiohttp.ClientSession,
    ) -> list[dict]:
        if not self._key:
            logger.warning("Pixabay: PIXABAY_API_KEY not set — skipping.")
            return []

        per_page = min(max(limit, 3), 200)  # API: min 3, max 200
        params = {
            "key": self._key,
            "q": keyword,
            "per_page": per_page,
            "image_type": "photo",
            "safesearch": "true",
        }
        try:
            async with session.get(
                _PIXABAY_SEARCH,
                params=params,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
        except Exception as exc:
            logger.error("Pixabay search error for %r: %s", keyword, exc)
            return []

        results = []
        for hit in data.get("hits", []):
            # "largeImageURL" is the largest freely downloadable URL
            media_url = hit.get("largeImageURL") or hit.get("webformatURL")
            if not media_url:
                continue
            post_url = hit.get("pageURL", media_url)
            results.append({
                "media_url": media_url,
                "post_url": post_url,
                "site": "pixabay",
                "keyword": keyword,
                "timestamp": datetime.datetime.utcnow().isoformat() + "Z",
            })

        logger.info("Pixabay: %d result(s) for %r", len(results), keyword)
        return results[:limit]


# ─────────────────────────────────────────────────────────────────────────────
# Pipeline Crawler Integration
# ─────────────────────────────────────────────────────────────────────────────

class StockCrawler(BaseCrawler):
    """
    Stock image crawler.
    Uses Unsplash, Pexels, and Pixabay APIs to fetch media items
    and pushes them into the shared pipeline queue.
    """

    source = "stock"

    def __init__(
        self,
        fetch_queue: asyncio.Queue,
        keywords: Optional[list[str]] = None,
        crawl_limit: Optional[int] = None,
    ) -> None:
        super().__init__(fetch_queue, keywords=keywords, crawl_limit=crawl_limit)
        self._limit = crawl_limit if crawl_limit is not None else StockConfig.STOCK_LIMIT
        self._unsplash = UnsplashClient(StockConfig.UNSPLASH_ACCESS_KEY)
        self._pexels = PexelsClient(StockConfig.PEXELS_API_KEY)
        self._pixabay = PixabayClient(StockConfig.PIXABAY_API_KEY)
        self._session: Optional[aiohttp.ClientSession] = None

    def _crawl_interval(self) -> float:
        # Stock photos don't update as fast as social media
        return 300.0

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def crawl_once(self) -> None:
        session = await self._get_session()
        for keyword in self.keywords:
            self._log.info("Stock API: searching for %r (limit=%d)", keyword, self._limit)
            try:
                results = await asyncio.gather(
                    self._unsplash.search(keyword, self._limit, session),
                    self._pexels.search(keyword, self._limit, session),
                    self._pixabay.search(keyword, self._limit, session),
                )
                for site_results in results:
                    for res in site_results:
                        item = MediaItem(
                            post_url=res["post_url"],
                            media_url=res["media_url"],
                            source=res["site"],
                            timestamp=res["timestamp"],
                            media_type="image",
                            keyword_matched=res["keyword"],
                        )
                        await self._enqueue(item)
                await asyncio.sleep(1.0)
            except Exception as exc:
                self._log.error("StockCrawler error for keyword=%r: %s", keyword, exc, exc_info=True)

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()


# ─────────────────────────────────────────────────────────────────────────────
# Standalone Runner
# ─────────────────────────────────────────────────────────────────────────────

class StockRunner:
    """
    Orchestrates a single stock-image scrape-and-save pass.

    Queries Unsplash, Pexels, and Pixabay for each keyword and saves images to:
        <output_dir>/<sha256>_<site>.<ext>

    Sites whose API key is missing are skipped gracefully.

    Parameters
    ----------
    output_dir : Path | None
        Root directory for saved assets (default: StockConfig.ASSETS_DIR → ./assets).
    keywords : list[str] | None
        Keywords to search. Defaults to PipelineConfig.KEYWORDS.
    limit : int | None
        Max images per site per keyword. Defaults to StockConfig.STOCK_LIMIT.
    """

    def __init__(
        self,
        output_dir: Optional[Path] = None,
        keywords: Optional[list[str]] = None,
        limit: Optional[int] = None,
    ) -> None:
        self._output_dir = output_dir or Path(StockConfig.ASSETS_DIR)
        self._keywords: list[str] = keywords or PipelineConfig.KEYWORDS
        self._limit: int = limit if limit is not None else StockConfig.STOCK_LIMIT

        self._unsplash = UnsplashClient(StockConfig.UNSPLASH_ACCESS_KEY)
        self._pexels   = PexelsClient(StockConfig.PEXELS_API_KEY)
        self._pixabay  = PixabayClient(StockConfig.PIXABAY_API_KEY)

        # Ensure the root assets directory exists (flat layout — no per-site subdirs)
        self._output_dir.mkdir(parents=True, exist_ok=True)

        self._manifest = StockManifest(self._output_dir / "stock_manifest.json")
        self._stats = {
            "scraped": 0,
            "downloaded": 0,
            "skipped_dup": 0,
            "skipped_type": 0,
            "errors": 0,
        }

    # ── Download ───────────────────────────────────────────────────────────────

    @async_retry(
        max_attempts=3,
        delay_seconds=2.0,
        backoff_factor=2.0,
        exceptions=(aiohttp.ClientError, asyncio.TimeoutError),
    )
    async def _fetch_image(
        self,
        url: str,
        session: aiohttp.ClientSession,
    ) -> tuple[bytes, str]:
        """
        Download *url* and return (raw_bytes, extension).
        Raises ValueError for unsupported content types (not retried).
        """
        timeout = aiohttp.ClientTimeout(total=60)
        async with session.get(url, timeout=timeout, allow_redirects=True) as resp:
            resp.raise_for_status()
            ct = resp.headers.get("Content-Type", "")
            ext = _ext_from_content_type(ct) or _ext_from_url(str(resp.url))
            if ext is None:
                raise ValueError(f"Unsupported content type: {ct!r}")
            chunks: list[bytes] = []
            size = 0
            async for chunk in resp.content.iter_chunked(65536):
                size += len(chunk)
                if size > 50 * 1024 * 1024:
                    raise ValueError("File exceeds 50 MB limit — skipping.")
                chunks.append(chunk)
            return b"".join(chunks), ext

    # ── Save ───────────────────────────────────────────────────────────────────

    async def _save(
        self,
        session: aiohttp.ClientSession,
        item: dict,
    ) -> None:
        """Download and persist one stock image."""
        media_url = item["media_url"]
        site      = item["site"]
        keyword   = item["keyword"]

        self._stats["scraped"] += 1

        if self._manifest.is_seen(media_url):
            logger.debug("Already saved, skipping: %s", media_url)
            self._stats["skipped_dup"] += 1
            return

        try:
            raw, ext = await self._fetch_image(media_url, session)
        except ValueError as exc:
            logger.warning("Skipping %s — %s", media_url, exc)
            self._stats["skipped_type"] += 1
            return
        except Exception as exc:
            logger.error("Download failed for %s: %s", media_url, exc)
            self._stats["errors"] += 1
            return

        # Path: assets/<sha256>_<site>.<ext>  (flat — no per-site subdirs)
        stem     = _sha256_url(media_url)
        filename = f"{stem}_{site}.{ext}"
        abs_path = self._output_dir / filename

        if abs_path.exists():
            logger.debug("File already on disk, skipping: %s", abs_path)
            self._stats["skipped_dup"] += 1
            return

        try:
            abs_path.write_bytes(raw)
        except OSError as exc:
            logger.error("Could not write %s: %s", abs_path, exc)
            self._stats["errors"] += 1
            return

        entry = {
            "file": filename,
            "site": site,
            "post_url": item["post_url"],
            "media_url": media_url,
            "keyword_matched": keyword,
            "timestamp": item["timestamp"],
            "saved_at": datetime.datetime.utcnow().isoformat() + "Z",
            "file_size_bytes": len(raw),
        }
        self._manifest.add(entry)
        self._stats["downloaded"] += 1
        logger.info(
            "✅ Saved  [%s] %s → %s  (%d KB)",
            site, media_url, filename, len(raw) // 1024,
        )

    # ── Main entry ─────────────────────────────────────────────────────────────

    async def run(self) -> None:
        """Run a single full stock-image scrape-and-save pass."""
        logger.info("=" * 64)
        logger.info("Stock image scrape — Digital Asset Protection Pipeline")
        logger.info("Sites            : Unsplash, Pexels, Pixabay")
        logger.info("Output directory : %s", self._output_dir.resolve())
        logger.info("Limit per site   : %d per keyword", self._limit)
        logger.info("Keywords         : %s", ", ".join(self._keywords))
        logger.info("=" * 64)

        # Warn for any missing keys up-front
        if not StockConfig.UNSPLASH_ACCESS_KEY:
            logger.warning("UNSPLASH_ACCESS_KEY not set — Unsplash will be skipped.")
        if not StockConfig.PEXELS_API_KEY:
            logger.warning("PEXELS_API_KEY not set — Pexels will be skipped.")
        if not StockConfig.PIXABAY_API_KEY:
            logger.warning("PIXABAY_API_KEY not set — Pixabay will be skipped.")

        connector = aiohttp.TCPConnector(limit=10)
        async with aiohttp.ClientSession(connector=connector) as session:
            for keyword in self._keywords:
                logger.info("── Keyword: %r ──", keyword)
                for client in (self._unsplash, self._pexels, self._pixabay):
                    items = await client.search(keyword, self._limit, session)
                    for item in items:
                        await self._save(session, item)

        logger.info("=" * 64)
        logger.info("Stock scrape complete.")
        logger.info(
            "  Scraped: %d   Downloaded: %d   Duplicates: %d   "
            "Type-skipped: %d   Errors: %d",
            self._stats["scraped"],
            self._stats["downloaded"],
            self._stats["skipped_dup"],
            self._stats["skipped_type"],
            self._stats["errors"],
        )
        logger.info("Manifest → %s", (self._output_dir / "stock_manifest.json").resolve())
        logger.info("=" * 64)
