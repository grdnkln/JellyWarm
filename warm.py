#!/usr/bin/env python3
"""Warm Jellyfin resized images at the sizes current web clients request."""

import http.client
import json
import logging
import math
import os
import queue
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict

LOG = logging.getLogger("jellywarm")

LOG_TAIL_BYTES = int(os.environ.get("LOG_TAIL_BYTES", str(2_147_483_648)))
# How many not-yet-warmed image requests may sit in memory. The scanner
# waits once the queue is full, so a large library does not become a
# large queue. The record of what has already been warmed is in SQLite.
DEFAULT_QUEUE_MAX = 1000
DEFAULT_DB_PATH = "/config/jellywarm/warmed.db"
# A library page requests one shape dozens of times. One or two hits is a
# stray URL, not a client layout, and warming it would resize the library.
MIN_SHAPE_COUNT = 3
FIXED_HEIGHT_FRACTION = 0.80
PAGE_SIZE = 200
IMAGE_TIMEOUT = 180
# Jellyfin is down, starting, or rejecting the API key. Every worker waits
# this long before trying again, so a restart does not become a request flood.
# An error about one item (bad id, missing image) does not use this pause.
BACKOFF_SECONDS = 5
UNAVAILABLE_HTTP = frozenset({401, 403, 408, 429, 502, 503, 504})
SKIP_COLLECTIONS = {"playlists", "livetv", "photos"}
ALPHA_TYPES = {
    "movies": "Movie",
    "tvshows": "Series,Season",
    "boxsets": "BoxSet",
}
# Used only when the access log has no usable client traffic.
FALLBACK_SHAPES = (
    {"image_type": "Primary", "quality": 96, "fill_width": 446, "fill_height": None, "max_width": None, "max_height": None, "blur": None, "count": 0},
    {"image_type": "Primary", "quality": 96, "fill_width": 360, "fill_height": None, "max_width": None, "max_height": None, "blur": None, "count": 0},
    {"image_type": "Primary", "quality": 96, "fill_width": 426, "fill_height": None, "max_width": None, "max_height": None, "blur": None, "count": 0},
    {"image_type": "Thumb", "quality": 96, "fill_width": 710, "fill_height": 400, "max_width": None, "max_height": None, "blur": None, "count": 0},
    {"image_type": "Backdrop", "quality": 96, "fill_width": 710, "fill_height": 400, "max_width": None, "max_height": None, "blur": None, "count": 0},
)


def _header_age(headers):
    """Jellyfin's Age header is seconds since the resized file was written.

    Zero means this response created the file. One or more means it was
    already in the resized-image cache.
    """
    raw = headers.get("Age")
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return int(str(raw).strip())
    except ValueError:
        return None


def image_was_cached(age):
    return age is not None and age >= 1


def params_key(params):
    """Stable identity of a resize, independent of dict ordering."""
    return json.dumps(params, sort_keys=True, separators=(",", ":"))


def queue_max():
    raw = os.environ.get("JELLYWARM_QUEUE_MAX", str(DEFAULT_QUEUE_MAX)).strip()
    try:
        limit = int(raw)
    except ValueError:
        raise SystemExit(f"JELLYWARM_QUEUE_MAX must be a positive integer, got {raw!r}")
    if limit < 1:
        raise SystemExit(f"JELLYWARM_QUEUE_MAX must be a positive integer, got {limit}")
    return limit


class WarmDB:
    """Warmed images on disk. Survives a container restart.

    Lookups and inserts are per item, so the process never loads the
    whole map into memory.
    """

    def __init__(self, path):
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.path = path
        self.conn = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS warmed (
                item_id TEXT NOT NULL,
                image_type TEXT NOT NULL,
                params TEXT NOT NULL,
                warmed_at TEXT NOT NULL,
                PRIMARY KEY (item_id, image_type, params)
            )
            """
        )
        self.conn.commit()
        self._lock = threading.Lock()
        self.count = self.conn.execute("SELECT COUNT(*) FROM warmed").fetchone()[0]

    def warmed_keys(self, item_id):
        with self._lock:
            rows = self.conn.execute(
                "SELECT image_type, params FROM warmed WHERE item_id = ?",
                (item_id,),
            ).fetchall()
        return {(image_type, params) for image_type, params in rows}

    def mark(self, item_id, image_type, params):
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO warmed (item_id, image_type, params, warmed_at)
                VALUES (?, ?, ?, ?)
                """,
                (
                    item_id,
                    image_type,
                    params_key(params),
                    time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                ),
            )
            self.conn.commit()
            if cur.rowcount:
                self.count += 1
                return True
        return False


def js_round(value):
    """Match JavaScript Math.round for positive numbers (half away from zero)."""
    return int(math.floor(value + 0.5))


def worker_count():
    raw = os.environ.get("JELLYWARM_WORKERS", "").strip()
    if not raw:
        LOG.info("JELLYWARM_WORKERS is unset; using 1 worker")
        return 1
    try:
        workers = int(raw)
    except ValueError:
        raise SystemExit(f"JELLYWARM_WORKERS must be a positive integer, got {raw!r}")
    if workers < 1:
        raise SystemExit(f"JELLYWARM_WORKERS must be a positive integer, got {workers}")
    LOG.info("workers=%d from JELLYWARM_WORKERS", workers)
    return workers


class Jellyfin:
    def __init__(self, base, token):
        self.base = base.rstrip("/")
        self.headers = {
            "Accept": "image/webp,image/jpeg;q=0.8",
            "Authorization": (
                'MediaBrowser Client="jellywarm", Device="jellywarm", '
                f'DeviceId="jellywarm", Version="1.0", Token="{token}"'
            ),
        }
        self._cv = threading.Condition()
        self._unavailable_until = 0.0
        self._down = False
        self._probe_in_flight = False

    def before_request(self):
        """Wait out a shared pause. While Jellyfin is down, only one worker probes."""
        while True:
            with self._cv:
                delay = self._unavailable_until - time.monotonic()
                if delay > 0:
                    self._cv.wait(timeout=delay)
                    continue
                if self._down and self._probe_in_flight:
                    self._cv.wait(timeout=BACKOFF_SECONDS)
                    continue
                if self._down:
                    self._probe_in_flight = True
                return

    def note_unavailable(self, reason):
        """Pause every worker. A second failure inside the window stays quiet."""
        with self._cv:
            now = time.monotonic()
            fresh = now >= self._unavailable_until
            if fresh:
                self._unavailable_until = now + BACKOFF_SECONDS
            self._down = True
            self._probe_in_flight = False
            self._cv.notify_all()
        if fresh:
            LOG.warning(
                "Jellyfin unreachable (%s); pausing workers for %d seconds",
                reason, BACKOFF_SECONDS,
            )

    def note_reachable(self):
        with self._cv:
            if not self._down and not self._probe_in_flight:
                return
            was_down = self._down
            self._down = False
            self._probe_in_flight = False
            self._unavailable_until = 0.0
            self._cv.notify_all()
        if was_down:
            LOG.info("Jellyfin is accepting requests again")

    def request_json(self, path, **params):
        query = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None and v != ""})
        url = self.base + path
        if query:
            url += "?" + query
        req = urllib.request.Request(url, headers={**self.headers, "Accept": "application/json"})
        while True:
            self.before_request()
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    body = resp.read()
                    status = resp.status
            except urllib.error.HTTPError as exc:
                exc.close()
                if exc.code in (401, 403):
                    raise SystemExit(f"Jellyfin rejected the API key ({exc.code}) for {path}")
                if exc.code in UNAVAILABLE_HTTP:
                    self.note_unavailable(f"HTTP {exc.code}")
                    continue
                raise
            except (
                urllib.error.URLError,
                TimeoutError,
                ConnectionError,
                http.client.HTTPException,
            ) as exc:
                reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
                text = str(reason).strip() or type(exc).__name__
                self.note_unavailable(text)
                continue
            if status >= 400:
                raise RuntimeError(f"{status} from {path}")
            self.note_reachable()
            return json.loads(body)

    def request_image(self, item_id, image_type, params):
        """Fetch one resized image.

        A down server, a 401/403, or a 502/503/504 pauses every worker.
        After the pause, one worker retries that same image; the others
        wait until Jellyfin answers. A 400, 404, or 500 is about this id
        only: record it and move on without pausing anyone else.
        """
        query = urllib.parse.urlencode(params)
        url = f"{self.base}/Items/{item_id}/Images/{image_type}"
        if query:
            url += "?" + query
        req = urllib.request.Request(url, headers=self.headers)
        while True:
            self.before_request()
            try:
                with urllib.request.urlopen(req, timeout=IMAGE_TIMEOUT) as resp:
                    age = _header_age(resp.headers)
                    total = 0
                    while True:
                        chunk = resp.read(65536)
                        if not chunk:
                            break
                        total += len(chunk)
                    self.note_reachable()
                    return resp.status, total, age, None
            except urllib.error.HTTPError as exc:
                exc.close()
                if exc.code in UNAVAILABLE_HTTP:
                    self.note_unavailable(f"HTTP {exc.code}")
                    continue
                self.note_reachable()
                if exc.code == 404:
                    return 404, 0, None, None
                return exc.code, 0, None, f"HTTP {exc.code}"
            except (
                urllib.error.URLError,
                TimeoutError,
                ConnectionError,
                http.client.HTTPException,
            ) as exc:
                reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
                text = str(reason).strip() or type(exc).__name__
                self.note_unavailable(text)



def load_token():
    token = os.environ.get("JELLYFIN_API_KEY", "").strip()
    if not token:
        raise SystemExit(
            "Set JELLYFIN_API_KEY to an API key from the Jellyfin "
            "dashboard (Administration > API Keys)"
        )
    LOG.info("using the Jellyfin API key from the environment")
    return token


def primary_host(host):
    host = (host or "").lower()
    if host.startswith("jellyfin2.") or host.startswith("jellyfin2-"):
        return False
    return host.startswith("jellyfin.") or host.startswith("pvr.")


def image_type_of(path):
    for kind in ("Primary", "Thumb", "Backdrop", "Logo", "Banner", "Art", "Disc"):
        if f"/Images/{kind}" in path:
            return kind
    return None


def query_value(query, name):
    """Read a query parameter without caring about its capitalisation."""
    wanted = name.lower()
    for key, values in query.items():
        if key.lower() == wanted and values and values[0] != "":
            return values[0]
    return None


def parse_access_log(path):
    """Return client image requests as dicts from the tail of the Traefik log."""
    if not os.path.isfile(path):
        LOG.warning("access log %s is missing", path)
        return []
    size = os.path.getsize(path)
    start = max(0, size - LOG_TAIL_BYTES)
    LOG.info("reading %s tail of %d bytes", path, LOG_TAIL_BYTES)
    records = []
    ignored_progress = 0
    with open(path, "rb") as handle:
        handle.seek(start)
        if start:
            handle.readline()
        for line in handle:
            if b"/Images/" not in line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not primary_host(row.get("RequestHost")):
                continue
            if row.get("RequestMethod") not in (None, "GET"):
                continue
            full = row.get("RequestPath") or ""
            if "?" not in full and row.get("RequestQuery"):
                full = full + "?" + row["RequestQuery"]
            kind = image_type_of(full.split("?", 1)[0])
            if not kind:
                continue
            query = urllib.parse.parse_qs(full.split("?", 1)[1] if "?" in full else "", keep_blank_values=False)
            if query_value(query, "percentPlayed") is not None:
                # Each playback position is its own cache entry.
                ignored_progress += 1
                continue

            blur = query_value(query, "blur")
            if blur not in (None, "0"):
                continue
            records.append({
                "image_type": kind,
                "quality": query_value(query, "quality"),
                "fill_width": query_value(query, "fillWidth"),
                "fill_height": query_value(query, "fillHeight"),
                "max_width": query_value(query, "maxWidth"),
                "max_height": query_value(query, "maxHeight"),
                "blur": blur,
            })
    LOG.info(
        "parsed %d image requests for the primary Jellyfin host (%d playback-progress overlays ignored)",
        len(records), ignored_progress,
    )
    return records


def _int(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def select_shapes(records):
    """Keep every size clients request often enough to be a real layout.

    When a width is paired with many heights, height is computed per item
    from PrimaryImageAspectRatio. When one height dominates, it is fixed.
    A request with no dimensions is the original file, so there is nothing
    to resize.
    """
    groups = defaultdict(Counter)
    for rec in records:
        fill_width = _int(rec["fill_width"])
        fill_height = _int(rec["fill_height"])
        max_width = _int(rec["max_width"])
        max_height = _int(rec["max_height"])
        quality = _int(rec["quality"])
        if fill_width is None and max_width is None and max_height is None:
            continue
        if quality is None:
            continue
        # Poster height follows the artwork. Other image types use the
        # exact height the client sent, so those stay separate shapes.
        grouped_height = None if rec["image_type"] == "Primary" else fill_height
        key = (
            rec["image_type"],
            quality,
            fill_width,
            grouped_height,
            max_width,
            max_height,
            rec["blur"],
        )
        groups[key][fill_height if rec["image_type"] == "Primary" else grouped_height] += 1

    shapes = []
    for key, heights in groups.items():
        image_type, quality, fill_width, grouped_height, max_width, max_height, blur = key
        total = sum(heights.values())
        fixed_height = grouped_height
        if image_type == "Primary" and fill_width is not None:
            (top_height, top_count) = heights.most_common(1)[0]
            if top_height is not None and top_count >= total * FIXED_HEIGHT_FRACTION:
                fixed_height = top_height
        shapes.append({
            "image_type": image_type,
            "quality": quality,
            "fill_width": fill_width,
            "fill_height": fixed_height,
            "max_width": max_width,
            "max_height": max_height,
            "blur": blur,
            "count": total,
            "height_mode": "aspect" if image_type == "Primary" and fill_width is not None and fixed_height is None else "fixed",
        })

    chosen = []
    skipped = 0
    shapes.sort(key=lambda shape: shape["count"], reverse=True)
    for shape in shapes:
        label = _shape_label(shape)
        if shape["count"] < MIN_SHAPE_COUNT:
            skipped += 1
            LOG.info(
                "skip %s requests=%d (seen fewer than %d times)",
                label, shape["count"], MIN_SHAPE_COUNT,
            )
            continue
        chosen.append(shape)
        LOG.info("keep %s requests=%d", label, shape["count"])
    LOG.info("shapes kept=%d skipped=%d", len(chosen), skipped)
    return chosen


def _shape_label(shape):
    parts = [shape["image_type"], f"quality={shape['quality']}"]
    if shape["fill_width"] is not None:
        parts.append(f"fillWidth={shape['fill_width']}")
        if shape["height_mode"] == "fixed":
            parts.append(f"fillHeight={shape['fill_height']}")
        else:
            parts.append("fillHeight=aspect")
    if shape["max_width"] is not None:
        parts.append(f"maxWidth={shape['max_width']}")
    if shape["max_height"] is not None:
        parts.append(f"maxHeight={shape['max_height']}")
    if shape["blur"] is not None:
        parts.append(f"blur={shape['blur']}")
    return " ".join(parts)


def shape_params(shape, item):
    params = {"quality": shape["quality"]}
    if shape["blur"] is not None:
        params["blur"] = shape["blur"]
    if shape["fill_width"] is not None:
        params["fillWidth"] = shape["fill_width"]
        if shape["fill_height"] is not None:
            params["fillHeight"] = shape["fill_height"]
        else:
            aspect = item.get("PrimaryImageAspectRatio")
            if not aspect:
                return None
            params["fillHeight"] = max(1, js_round(shape["fill_width"] / aspect))
    if shape["max_width"] is not None:
        params["maxWidth"] = shape["max_width"]
    if shape["max_height"] is not None:
        params["maxHeight"] = shape["max_height"]
    return params


def item_has_image(item, image_type):
    if image_type == "Backdrop":
        return bool(item.get("BackdropImageTags"))
    tags = item.get("ImageTags") or {}
    return image_type in tags


def jobs_for(item, shapes, phase, library):
    jobs = []
    for shape in shapes:
        if not item_has_image(item, shape["image_type"]):
            continue
        params = shape_params(shape, item)
        if params is None:
            continue
        jobs.append({
            "id": item["Id"],
            "name": item.get("Name") or item["Id"],
            "library": library,
            "phase": phase,
            "image_type": shape["image_type"],
            "params": params,
        })
    return jobs


class Progress:
    def __init__(self, db, work):
        self.db = db
        self.work = work
        self.done = 0
        self.cached = 0
        self.resized = 0
        self.missing = 0
        self.errors = 0
        self.started = time.perf_counter()
        self.last_log = self.started
        self.phase = ""
        self.library = ""
        self.lock = threading.Lock()
        self._warned_age = False

    def add(self, job, status, age, error):
        with self.lock:
            self._add(job, status, age, error)

    def _add(self, job, status, age, error):
        self.done += 1
        self.phase = job["phase"]
        self.library = job["library"]
        if error or status >= 500 or status == 0:
            self.errors += 1
            LOG.warning(
                "failed %s %s %s (%s)",
                job["library"], job["name"], job["image_type"], error or status,
            )
        elif status == 404:
            self.missing += 1
        elif image_was_cached(age):
            self.cached += 1
        else:
            if age is None and not self._warned_age:
                self._warned_age = True
                LOG.warning("response had no Age header; counting it as a new resize")
            self.resized += 1
        now = time.perf_counter()
        if self.done % 200 == 0 or now - self.last_log >= 20:
            self.last_log = now
            self.log()

    def log(self):
        elapsed = time.perf_counter() - self.started
        rate = self.done / elapsed if elapsed else 0
        LOG.info(
            "progress done=%d cached=%d resized=%d missing=%d errors=%d "
            "warmed=%d queue=%d %.1f img/s phase=%s library=%s",
            self.done, self.cached, self.resized, self.missing, self.errors,
            self.db.count, self.work.qsize(), rate, self.phase, self.library,
        )


def _fmt_seconds(seconds):
    seconds = int(seconds)
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}h{minutes:02d}m"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


def list_views(jf):
    payload = jf.request_json("/Library/MediaFolders")
    views = []
    for item in payload.get("Items") or []:
        collection = item.get("CollectionType") or ""
        if collection in SKIP_COLLECTIONS:
            LOG.info("skip library %s (%s)", item.get("Name"), collection)
            continue
        views.append(item)
        LOG.info("library %s id=%s type=%s", item.get("Name"), item["Id"], collection or "mixed")
    return views


def admin_user_id(jf):
    """Items/Latest rejects a request with no user. Any administrator sees every library."""
    users = jf.request_json("/Users")
    for user in users:
        if (user.get("Policy") or {}).get("IsAdministrator"):
            LOG.info("recent-items query as %s", user.get("Name"))
            return user["Id"]
    raise SystemExit("Jellyfin has no administrator account, so recently added items cannot be listed")


def fetch_latest(jf, user_id, view):
    limit = int(os.environ.get("RECENT_PER_LIBRARY", "32"))
    try:
        payload = jf.request_json(
            "/Items/Latest",
            userId=user_id,
            ParentId=view["Id"],
            Limit=limit,
            Fields="PrimaryImageAspectRatio,ImageTags,BackdropImageTags,DateCreated,SeriesId,SeriesPrimaryImageTag",
        )
    except (urllib.error.URLError, RuntimeError, TimeoutError) as exc:
        LOG.warning("latest failed for %s: %s", view.get("Name"), exc)
        return []
    if isinstance(payload, dict):
        payload = payload.get("Items") or []
    for item in payload:
        item["_library"] = view.get("Name") or ""
    return payload


def fetch_by_ids(jf, ids):
    found = {}
    ids = list(ids)
    for offset in range(0, len(ids), 50):
        batch = ids[offset:offset + 50]
        payload = jf.request_json(
            "/Items",
            Ids=",".join(batch),
            Fields="PrimaryImageAspectRatio,ImageTags,BackdropImageTags,DateCreated",
            Limit=len(batch),
        )
        for item in payload.get("Items") or []:
            found[item["Id"]] = item
    return found


def iter_alpha(jf, view):
    collection = view.get("CollectionType") or ""
    include = ALPHA_TYPES.get(collection)
    if not include:
        LOG.info("no alphabetical pass for %s (%s)", view.get("Name"), collection or "mixed")
        return
    start = 0
    total = None
    while True:
        payload = jf.request_json(
            "/Items",
            ParentId=view["Id"],
            Recursive="true",
            IncludeItemTypes=include,
            SortBy="SortName",
            SortOrder="Ascending",
            StartIndex=start,
            Limit=PAGE_SIZE,
            Fields="PrimaryImageAspectRatio,ImageTags,BackdropImageTags",
        )
        items = payload.get("Items") or []
        total = payload.get("TotalRecordCount", 0)
        LOG.info(
            "alphabetical %s %d-%d of %d",
            view.get("Name"), start + 1 if items else start, start + len(items), total,
        )
        for item in items:
            item["_library"] = view.get("Name") or ""
            yield item
        start += len(items)
        if not items or start >= total:
            break


def put_work(work, job, paused):
    """Enqueue one image. Wait while the queue is full so the scan stays bounded."""
    while True:
        try:
            work.put(job, block=False)
        except queue.Full:
            if not paused["on"]:
                paused["on"] = True
                LOG.info("work queue full (%d); scanner pausing", work.maxsize)
            time.sleep(10)
            continue
        if paused["on"]:
            paused["on"] = False
            LOG.info("work queue has room; scanner resuming")
        return


def scan_library(jf, views, shapes, db, work, enqueue):
    """Walk the library and queue images that are not already in the database.

    Only the recently-added ids are remembered, so the alphabetical walk
    does not keep a copy of the whole library. The work queue caps how
    many image jobs exist in memory at once.
    """
    user_id = admin_user_id(jf)
    latest = []
    for view in views:
        batch = fetch_latest(jf, user_id, view)
        LOG.info("recent %s: %d items", view.get("Name"), len(batch))
        latest.extend(batch)
    latest.sort(key=lambda item: item.get("DateCreated") or "", reverse=True)

    series_ids = []
    for item in latest:
        sid = item.get("SeriesId")
        if sid and item.get("SeriesPrimaryImageTag"):
            series_ids.append(sid)
    series = fetch_by_ids(jf, series_ids) if series_ids else {}

    ordered = []
    recent_ids = set()
    for item in latest:
        if item["Id"] not in recent_ids:
            ordered.append((item, "recent"))
            recent_ids.add(item["Id"])
        sid = item.get("SeriesId")
        if sid and sid in series and sid not in recent_ids:
            series[sid]["_library"] = item.get("_library") or ""
            ordered.append((series[sid], "recent"))
            recent_ids.add(sid)

    queued = 0
    skipped = 0
    samples = 0
    paused = {"on": False}

    def consider(item, phase):
        nonlocal queued, skipped, samples
        known = db.warmed_keys(item["Id"])
        for job in jobs_for(item, shapes, phase, item.get("_library") or ""):
            if (job["image_type"], params_key(job["params"])) in known:
                skipped += 1
                continue
            if samples < 5:
                samples += 1
                LOG.info(
                    "sample %s %s %s %s %s",
                    job["phase"], job["library"], job["name"], job["image_type"], job["params"],
                )
            if enqueue:
                put_work(work, job, paused)
            queued += 1

    for item, phase in ordered:
        consider(item, phase)
    for view in sorted(views, key=lambda item: (item.get("Name") or "").lower()):
        for item in iter_alpha(jf, view):
            if item["Id"] in recent_ids:
                continue
            consider(item, "alpha")
    return queued, skipped


def warm_one(jf, job, progress, db):
    status, nbytes, age, error = jf.request_image(job["id"], job["image_type"], job["params"])
    if error is None and status == 200 and nbytes <= 0:
        error = "empty response"
    progress.add(job, status, age, error)
    if error is None and status == 200:
        db.mark(job["id"], job["image_type"], job["params"])


def worker_loop(jf, work, db, progress):
    while True:
        job = work.get()
        try:
            warm_one(jf, job, progress, db)
        except Exception:
            LOG.exception("worker failed on %s %s", job.get("library"), job.get("name"))
        finally:
            work.task_done()


def load_shapes():
    records = parse_access_log(os.environ.get("TRAEFIK_ACCESS_LOG", "/logs/access.log"))
    shapes = select_shapes(records)
    if shapes:
        return shapes
    LOG.warning("no client image sizes in the log; using the known web UI sizes")
    shapes = [dict(shape, height_mode="aspect" if shape["fill_height"] is None else "fixed") for shape in FALLBACK_SHAPES]
    for shape in shapes:
        LOG.info("keep fallback %s", _shape_label(shape))
    return shapes


def sleep_until_next():
    seconds = int(os.environ.get("WARM_INTERVAL_SECONDS", "21600"))
    LOG.info("sleeping %s", _fmt_seconds(seconds))
    end = time.time() + seconds
    while time.time() < end:
        time.sleep(min(5, end - time.time()))


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    db_path = os.environ.get("JELLYWARM_DB", DEFAULT_DB_PATH)
    db = WarmDB(db_path)
    limit = queue_max()
    work = queue.Queue(maxsize=limit)
    LOG.info("warmed database %s holds %d images, queue limit %d", db_path, db.count, limit)

    token = load_token()
    base = os.environ.get("JELLYFIN_URL", "http://jellyfin:8096")
    jf = Jellyfin(base, token)
    dry_run = os.environ.get("WARM_DRY_RUN") == "1"
    if not dry_run:
        progress = Progress(db, work)
        for number in range(worker_count()):
            thread = threading.Thread(
                target=worker_loop,
                args=(jf, work, db, progress),
                name=f"warm-{number}",
                daemon=True,
            )
            thread.start()
    while True:
        try:
            LOG.info("scan starting, server=%s", base)
            shapes = load_shapes()
            views = list_views(jf)
            queued, skipped = scan_library(jf, views, shapes, db, work, enqueue=not dry_run)
            LOG.info(
                "scan queued=%d already_warm=%d db=%d",
                queued, skipped, db.count,
            )
        except SystemExit as exc:
            if dry_run:
                raise
            LOG.error("%s", exc)
            time.sleep(300)
            continue
        except Exception:
            LOG.exception("scan failed; retrying in 5 minutes")
            time.sleep(300)
            continue
        if dry_run:
            LOG.info("dry run, not requesting images")
            return
        sleep_until_next()


if __name__ == "__main__":
    main()
