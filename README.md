NOTE: This whole project was vibe coded and custom made for my media server environment. It may or may not be suitable for yours.

# JellyWarm

Pre-warms Jellyfin's resized-image cache. Uncached poster, thumb, and backdrop requests make Jellyfin resize on demand. A library page can ask for hundreds of those images at once, and the client then waits on that work.

JellyWarm reads recent Traefik access logs, finds the image sizes real web clients request, walks the library, and asks Jellyfin for those same resized images ahead of time. Later client requests hit the cache.

The record of images already requested lives in SQLite, so a restart does not walk the whole library again.

## Deployment requirements

A proficient operator needs these pieces in place. The exact compose file is an environment choice; the requirements are not.

- Jellyfin, reachable from the container, with an API key.
- Traefik access logs in JSON form, mounted read-only. The default path is `/logs/access.log`. The scanner keeps `GET` image requests whose host starts with `jellyfin.` or `pvr.`, and ignores `jellyfin2.` hosts.
- A writable directory for the SQLite database. The default path is `/config/jellywarm/warmed.db`. The process runs as uid 1000.
- Outbound HTTP from the container to Jellyfin. The image is Python 3.12 Alpine and uses only the standard library.

The image is built from this repository. A release tag is the usual deploy pin.

If the access log is missing or has no usable client traffic, JellyWarm falls back to a small set of common web UI sizes.

## What it warms

A size is kept only when clients requested it at least three times. One or two hits are treated as a stray URL. Poster height follows the item's aspect ratio unless one height dominates that width. Playback-progress overlays (`percentPlayed`) are ignored, because each position is its own cache entry.

The scan has two passes:

1. Recently added items in each library, newest first. For an episode, the series poster is included when Jellyfin has one.
2. An alphabetical walk of movies, series and seasons, and box sets.

Playlists, Live TV, and photo libraries are skipped. Images already recorded in the database are not requested again.

A missing image (HTTP 404) is skipped. A 400 or 500 for one item is logged and the scan continues. Jellyfin being down, a rejected key, or a 502/503/504 pauses every worker, then one worker retries.

## Environment

| Variable | Meaning |
| --- | --- |
| `JELLYFIN_URL` | Jellyfin base URL. Defaults to `http://jellyfin:8096`. |
| `JELLYFIN_API_KEY` | Jellyfin API key. Required. |
| `TRAEFIK_ACCESS_LOG` | Traefik JSON access log. Defaults to `/logs/access.log`. |
| `JELLYWARM_DB` | SQLite database path. Defaults to `/config/jellywarm/warmed.db`. |
| `WARM_INTERVAL_SECONDS` | Seconds to sleep after a scan. Defaults to 21600. |
| `RECENT_PER_LIBRARY` | Recently added items taken from each library. Defaults to 32. |
| `JELLYWARM_WORKERS` | Concurrent image requests. Defaults to 1. |
| `JELLYWARM_QUEUE_MAX` | Maximum image jobs held in memory. Defaults to 1000. The scanner waits when the queue is full. |
| `LOG_TAIL_BYTES` | Bytes read from the end of the access log. Defaults to 2147483648. |
| `WARM_DRY_RUN` | `1` scans and logs without requesting images, then exits. |

## Source layout

- `warm.py` is the scanner, workers, and SQLite record.

## Build

```
docker build -t jellywarm:v0.1.0 .
```
