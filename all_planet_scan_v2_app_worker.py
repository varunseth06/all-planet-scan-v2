from __future__ import annotations

import traceback
from multiprocessing.synchronize import Event as ProcessEvent
from multiprocessing.queues import Queue
from typing import Any

from all_planet_scan_v2 import AllPlanetScanV2Cancelled, AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package


def run_all_planet_scan_v2_package_worker(
    config: AllPlanetScanV2Config,
    progress_queue: Queue,
    result_queue: Queue,
    cancel_event: ProcessEvent,
) -> None:
    """Run the heavy All Planet Scan package build outside the Streamlit UI process."""

    def progress_callback(update: dict[str, Any]) -> None:
        progress_queue.put(dict(update))

    def cancel_checker() -> bool:
        return cancel_event.is_set()

    try:
        result = build_all_planet_scan_v2_enriched_package(
            config,
            progress_callback=progress_callback,
            cancel_checker=cancel_checker,
        )
    except AllPlanetScanV2Cancelled as exc:
        result_queue.put({"status": "cancelled", "message": str(exc) or "All Planet Scan v2 was canceled."})
    except Exception as exc:  # pragma: no cover - surfaced by app integration tests/manual use.
        result_queue.put(
            {
                "status": "failed",
                "error": str(exc),
                "traceback_text": traceback.format_exc(),
            }
        )
    else:
        # The UI reads the selected artifact from disk; don't copy the full scan over IPC.
        result.pop("rows", None)
        result_queue.put({"status": "complete", "result": result})
