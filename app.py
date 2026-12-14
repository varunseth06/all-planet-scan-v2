from __future__ import annotations

from datetime import date
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import multiprocessing as multiprocessing_module
import queue
import threading
import time as time_module
import traceback

import pandas as pd
import streamlit as st

from all_planet_scan_v2 import AllPlanetScanV2Cancelled, AllPlanetScanV2Config, AllPlanetScanV2StaleArtifactError
from all_planet_scan_v2_vedic import (
    AllPlanetScanV2EnrichedExportError,
    AllPlanetScanV2VedicFeatureError,
    EXPORT_SCHEMA_VERSION,
    build_all_planet_scan_v2_enriched_package,
    validate_enriched_scan_export,
)
from all_planet_scan_v2_field_summary import FIELD_SUMMARY_COLUMNS, FIELD_SUMMARY_SCHEMA, FIELD_SUMMARY_VERSION
from all_planet_scan_v2_app_worker import run_all_planet_scan_v2_package_worker


PAGE_ALL_PLANET = "All Planet Scan v2"
ASTRO_SCAN_MAX_DATE = date(2500, 12, 31)
ALL_PLANET_SCAN_V2_MIN_DATE = date(1970, 1, 1)
RULE_ANALYSIS_ACTUALS_MISSING_MESSAGE = (
    "Rule-analysis CSV could not be generated because SOXX historical actuals file was not found."
)
FULL_MATRIX_ACTUALS_MISSING_MESSAGE = (
    "Full matrix SOXX 12:00 CSV could not be generated because SOXX historical actuals file was not found."
)
INTRADAY_REACTION_MISSING_MESSAGE = (
    "Intraday event-reaction CSV requires a real SOXX 1-minute or 5-minute OHLCV file."
)


class _AllPlanetScanV2BackgroundJob:
    def __init__(self, config: AllPlanetScanV2Config, execution_mode: str = "process") -> None:
        self.config = config
        self.execution_mode = execution_mode
        self.cancel_event = threading.Event()
        self._process_cancel_event = None
        self._progress_queue = None
        self._result_queue = None
        self._lock = threading.Lock()
        self.result: dict | None = None
        self.error: str = ""
        self.traceback_text: str = ""
        self.progress: dict[str, object] = {
            "status": "queued",
            "progress": 0.0,
            "stage_index": 0,
            "stage_total": 0,
            "stage_name": "Queued",
            "message": "Waiting to start All Planet Scan v2",
            "detail": "",
            "started_at": time_module.time(),
            "updated_at": time_module.time(),
        }
        self.thread: threading.Thread | None = None
        self.process = None
        if execution_mode == "thread":
            self.thread = threading.Thread(target=self._run_thread, name="all-planet-scan-v2-worker", daemon=True)
        elif execution_mode == "process":
            context = multiprocessing_module.get_context("spawn")
            self._process_cancel_event = context.Event()
            self._progress_queue = context.Queue()
            self._result_queue = context.Queue()
            self.process = context.Process(
                target=run_all_planet_scan_v2_package_worker,
                args=(self.config, self._progress_queue, self._result_queue, self._process_cancel_event),
                name="all-planet-scan-v2-worker",
                daemon=True,
            )
        else:
            raise ValueError(f"Unsupported All Planet Scan v2 execution mode: {execution_mode}")

    def start(self) -> None:
        if self.execution_mode == "thread":
            assert self.thread is not None
            self.thread.start()
        else:
            assert self.process is not None
            self.process.start()

    def request_cancel(self) -> None:
        self.cancel_event.set()
        if self._process_cancel_event is not None:
            self._process_cancel_event.set()
        self._update_progress(
            {
                "status": "cancel_requested",
                "message": "Cancel requested. Waiting for the current scanner checkpoint to stop.",
                "detail": "Long exact-aspect scans stop at cooperative checkpoints.",
            }
        )

    def cancel_requested(self) -> bool:
        return self.cancel_event.is_set()

    def is_alive(self) -> bool:
        if self.execution_mode == "thread":
            return bool(self.thread and self.thread.is_alive())
        return bool(self.process and self.process.is_alive())

    def join(self, timeout: float | None = None) -> None:
        if self.execution_mode == "thread":
            if self.thread is not None:
                self.thread.join(timeout=timeout)
        elif self.process is not None:
            self.process.join(timeout=timeout)

    def snapshot(self) -> dict[str, object]:
        self._drain_process_queues()
        with self._lock:
            data = dict(self.progress)
            data["alive"] = self.is_alive()
            data["result"] = self.result
            data["error"] = self.error
            data["traceback_text"] = self.traceback_text
            return data

    def _drain_process_queues(self) -> None:
        if self.execution_mode != "process" or self.progress["status"] in {"failed", "complete", "cancelled"}:
            return
        # A process that already exited has flushed both queues before we read them.
        exited = self.process is not None and self.process.exitcode is not None
        assert self._progress_queue is not None
        assert self._result_queue is not None
        while True:
            try:
                update = self._progress_queue.get_nowait()
            except queue.Empty:
                break
            clean_update = dict(update)
            clean_update["status"] = "running"
            self._update_progress(clean_update)
        while True:
            try:
                message = self._result_queue.get_nowait()
            except queue.Empty:
                break
            status = str(message.get("status", ""))
            if status == "complete":
                self.result = message.get("result")
                self._update_progress(
                    {
                        "status": "complete",
                        "progress": 1.0,
                        "stage_index": self.progress.get("stage_total", 0),
                        "message": "All Planet Scan v2 complete.",
                        "detail": "",
                    }
                )
            elif status == "cancelled":
                self._update_progress(
                    {
                        "status": "cancelled",
                        "progress": float(self.progress.get("progress", 0.0) or 0.0),
                        "message": str(message.get("message", "")) or "All Planet Scan v2 was canceled.",
                        "detail": "",
                    }
                )
            elif status == "failed":
                self.error = str(message.get("error", ""))
                self.traceback_text = str(message.get("traceback_text", ""))
                self._update_progress(
                    {
                        "status": "failed",
                        "message": f"All Planet Scan v2 failed: {self.error}",
                        "detail": "",
                    }
                )
        if exited:
            self.process.join(timeout=0)
            if self.progress["status"] in {"queued", "running", "cancel_requested"}:
                self.error = "The scanner stopped unexpectedly. Try a shorter date range."
                self._update_progress({"status": "failed", "message": self.error})

    def _update_progress(self, update: dict[str, object]) -> None:
        with self._lock:
            self.progress.update(update)
            self.progress["updated_at"] = time_module.time()

    def _progress_callback(self, update: dict[str, object]) -> None:
        clean_update = dict(update)
        clean_update["status"] = "running"
        self._update_progress(clean_update)

    def _run_thread(self) -> None:
        self._update_progress({"status": "running", "message": "Starting All Planet Scan v2"})
        try:
            result = build_all_planet_scan_v2_enriched_package(
                self.config,
                progress_callback=self._progress_callback,
                cancel_checker=self.cancel_requested,
            )
        except AllPlanetScanV2Cancelled as exc:
            self._update_progress(
                {
                    "status": "cancelled",
                    "progress": float(self.progress.get("progress", 0.0) or 0.0),
                    "message": str(exc) or "All Planet Scan v2 was canceled.",
                    "detail": "",
                }
            )
        except Exception as exc:  # pragma: no cover - exercised by app-level failures.
            self.error = str(exc)
            self.traceback_text = traceback.format_exc()
            self._update_progress(
                {
                    "status": "failed",
                    "message": f"All Planet Scan v2 failed: {exc}",
                    "detail": "",
                }
            )
        else:
            self.result = result
            self._update_progress(
                {
                    "status": "complete",
                    "progress": 1.0,
                    "stage_index": self.progress.get("stage_total", 0),
                    "message": "All Planet Scan v2 complete.",
                    "detail": "",
                }
            )


def _format_duration_seconds(seconds: float) -> str:
    seconds = max(0.0, seconds)
    minutes, whole_seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes}m {whole_seconds}s"
    if minutes:
        return f"{minutes}m {whole_seconds}s"
    return f"{whole_seconds}s"


def _render_all_planet_v2_progress(snapshot: dict[str, object]) -> None:
    progress = float(snapshot.get("progress", 0.0) or 0.0)
    started_at = float(snapshot.get("started_at", time_module.time()) or time_module.time())
    elapsed = max(0.0, time_module.time() - started_at)
    eta = ""
    if 0.01 < progress < 1.0:
        eta = _format_duration_seconds(elapsed * (1.0 - progress) / progress)
    stage_index = int(snapshot.get("stage_index", 0) or 0)
    stage_total = int(snapshot.get("stage_total", 0) or 0)
    stage_label = f"{stage_index}/{stage_total}" if stage_total else "Queued"
    st.progress(progress)
    metrics = st.columns(4)
    metrics[0].metric("Progress", f"{progress * 100:.1f}%")
    metrics[1].metric("Stage", stage_label)
    metrics[2].metric("Elapsed", _format_duration_seconds(elapsed))
    metrics[3].metric("ETA", eta or "calculating")
    st.caption(f"{snapshot.get('stage_name', 'All Planet Scan v2')}: {snapshot.get('message', '')}")
    detail = str(snapshot.get("detail", "") or "")
    if detail:
        st.caption(detail)


@st.fragment(run_every=1.0)
def _render_all_planet_v2_progress_fragment() -> None:
    job = st.session_state.get("all_planet_scan_v2_job")
    if job is None:
        return

    snapshot = job.snapshot()
    status = str(snapshot.get("status", ""))
    if status in {"queued", "running", "cancel_requested"}:
        _render_all_planet_v2_progress(snapshot)
        if st.button(
            "Cancel Scan",
            key="all_planet_v2_progress_cancel_button",
            disabled=status == "cancel_requested",
        ):
            job.request_cancel()
            st.warning("Cancel requested. The scan will stop at the next safe checkpoint.")
        return

    st.session_state.pop("all_planet_scan_v2_job", None)
    if status == "complete":
        st.session_state["all_planet_scan_v2_result"] = snapshot["result"]
        st.success("All Planet Scan v2 complete.")
        st.rerun(scope="app")
    elif status == "cancelled":
        st.session_state.pop("all_planet_scan_v2_result", None)
        st.session_state.pop("all_planet_scan_v2_workspace", None)
        st.warning("All Planet Scan v2 was canceled. No completed result is active.")
        st.rerun(scope="app")
    elif status == "failed":
        st.session_state.pop("all_planet_scan_v2_result", None)
        st.session_state["all_planet_scan_v2_error"] = str(snapshot.get("error", "")) or "All Planet Scan v2 failed."
        st.session_state.pop("all_planet_scan_v2_workspace", None)
        st.rerun(scope="app")


def _validated_all_planet_v2_download_payload(result: dict, download_kind: str = "rule_analysis") -> tuple[Path, bytes, pd.DataFrame]:
    """Resolve and validate the active All Planet Scan v2 app download artifact."""

    required_keys = {"raw_csv_path", "feature_csv_path", "csv_path", "receiver_matrix_actuals_csv_path"}
    missing_keys = sorted(key for key in required_keys if key not in result)
    if missing_keys:
        raise AllPlanetScanV2EnrichedExportError(f"All Planet Scan v2 result is missing keys: {missing_keys}")
    raw_path = Path(result["raw_csv_path"])
    feature_path = Path(result["feature_csv_path"])
    csv_path = Path(result["csv_path"])
    validate_enriched_scan_export(raw_path, feature_path, csv_path)
    rule_analysis_value = result.get("receiver_matrix_actuals_csv_path")
    if not rule_analysis_value:
        raise AllPlanetScanV2EnrichedExportError(RULE_ANALYSIS_ACTUALS_MISSING_MESSAGE)
    rule_analysis_path = Path(rule_analysis_value)
    if not rule_analysis_path.exists():
        raise AllPlanetScanV2EnrichedExportError(f"All Planet Scan v2 rule-analysis CSV is missing: {rule_analysis_path}")
    full_matrix_value = result.get("full_matrix_target_soxx_12pm_csv_path")
    full_matrix_path = Path(full_matrix_value) if full_matrix_value else None
    intraday_value = result.get("intraday_event_reaction_csv_path")
    intraday_path = Path(intraday_value) if intraday_value else None
    if download_kind == "full_matrix":
        if full_matrix_path is None:
            raise AllPlanetScanV2EnrichedExportError(FULL_MATRIX_ACTUALS_MISSING_MESSAGE)
        if not full_matrix_path.exists():
            raise AllPlanetScanV2EnrichedExportError(f"All Planet Scan v2 full matrix SOXX 12:00 CSV is missing: {full_matrix_path}")
        download_path = full_matrix_path
    elif download_kind == "intraday":
        if intraday_path is None:
            raise AllPlanetScanV2EnrichedExportError(INTRADAY_REACTION_MISSING_MESSAGE)
        if not intraday_path.exists():
            raise AllPlanetScanV2EnrichedExportError(
                f"All Planet Scan v2 intraday event-reaction CSV is missing: {intraday_path}"
            )
        download_path = intraday_path
    else:
        download_path = rule_analysis_path
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows = [dict(row) for row in reader]
    missing_summary_columns = [column for column in FIELD_SUMMARY_COLUMNS if column not in fieldnames]
    if missing_summary_columns:
        raise AllPlanetScanV2EnrichedExportError(
            f"All Planet Scan v2 app download is missing field-summary columns: {missing_summary_columns}"
        )
    if not rows:
        raise AllPlanetScanV2EnrichedExportError("All Planet Scan v2 app download has no rows.")
    export_versions = {row.get("export_schema_version", "") for row in rows}
    if export_versions != {EXPORT_SCHEMA_VERSION}:
        raise AllPlanetScanV2EnrichedExportError(f"All Planet Scan v2 app download has stale export schema: {sorted(export_versions)}")
    summary_schemas = {row.get("field_summary_schema", "") for row in rows}
    summary_versions = {row.get("field_summary_version", "") for row in rows}
    if summary_schemas != {FIELD_SUMMARY_SCHEMA} or summary_versions != {FIELD_SUMMARY_VERSION}:
        raise AllPlanetScanV2EnrichedExportError("All Planet Scan v2 app download has stale field-summary metadata.")
    with rule_analysis_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        rule_rows = [dict(row) for row in reader]
    if not rule_rows:
        raise AllPlanetScanV2EnrichedExportError("All Planet Scan v2 rule-analysis CSV has no rows.")
    with download_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        download_rows = [dict(row) for row in reader]
    if not download_rows:
        raise AllPlanetScanV2EnrichedExportError(f"All Planet Scan v2 download CSV has no rows: {download_path}")
    return download_path, download_path.read_bytes(), pd.DataFrame(download_rows).fillna("")


def _persist_all_planet_v2_intraday_upload(uploaded_file: object, run_root: Path) -> Path:
    """Persist a Streamlit upload for the process worker without trusting its filename."""

    data = uploaded_file.getvalue()
    if not data:
        raise AllPlanetScanV2EnrichedExportError(INTRADAY_REACTION_MISSING_MESSAGE)
    digest = sha256(data).hexdigest()
    original_name = Path(str(getattr(uploaded_file, "name", "soxx_intraday.csv"))).name
    safe_name = "".join(character for character in original_name if character.isalnum() or character in {"-", "_", "."})
    if not safe_name.lower().endswith(".csv"):
        safe_name = f"{safe_name or 'soxx_intraday'}.csv"
    path = run_root / f"{digest}_{safe_name[-100:]}"
    path.write_bytes(data)
    return path


def render_all_planet_scan_v2_page() -> None:
    st.title(PAGE_ALL_PLANET)
    st.caption("Raw astronomical scan of planets, nodes, eclipses, stations, ingresses, and exact aspects.")
    st.info(
        "Each scan produces one selected CSV. SOXX daily actuals cover July 13, 2001 through June 2, 2026."
    )
    error = st.session_state.pop("all_planet_scan_v2_error", None)
    if error:
        st.error(error)

    # Streamlit recreates script classes on rerun, but retains the session's job.
    job = st.session_state.get("all_planet_scan_v2_job")
    scan_active = job is not None
    col1, col2 = st.columns([1, 1])
    with col1:
        start_date = st.date_input(
            "Start Date",
            value=date(2025, 2, 15),
            min_value=ALL_PLANET_SCAN_V2_MIN_DATE,
            max_value=ASTRO_SCAN_MAX_DATE,
            key="all_planet_v2_start_date",
            disabled=scan_active,
        )
    with col2:
        end_date = st.date_input(
            "End Date",
            value=date(2025, 4, 15),
            min_value=ALL_PLANET_SCAN_V2_MIN_DATE,
            max_value=ASTRO_SCAN_MAX_DATE,
            key="all_planet_v2_end_date",
            disabled=scan_active,
        )

    download_choice = st.radio(
        "All Planet Scan v2 download",
        [
            "Rule-analysis CSV",
            "Full matrix SOXX 12:00 CSV",
            "Intraday event-reaction CSV",
        ],
        index=0,
        horizontal=True,
        key="all_planet_v2_download_choice",
        disabled=scan_active,
    )
    intraday_upload = None
    if download_choice == "Intraday event-reaction CSV":
        intraday_upload = st.file_uploader(
            "Upload SOXX intraday OHLCV CSV",
            type=["csv"],
            key="all_planet_v2_intraday_price_upload",
            disabled=scan_active,
        )
        st.caption("A real SOXX 1-minute file is preferred; 5-minute OHLCV is accepted.")

    run_clicked = st.button("Run Scan", type="primary", key="all_planet_v2_run_button", disabled=scan_active)

    if run_clicked:
        max_days = 31 if download_choice == "Intraday event-reaction CSV" else 366
        if not 0 <= (end_date - start_date).days < max_days:
            st.warning(f"Choose a date range of 1 to {max_days} days for this hosted scan.")
            return
        workspace = TemporaryDirectory(prefix="aps-")
        run_root = Path(workspace.name)
        intraday_path = None
        if download_choice == "Intraday event-reaction CSV":
            if intraday_upload is None:
                st.warning(INTRADAY_REACTION_MISSING_MESSAGE)
            else:
                try:
                    intraday_path = _persist_all_planet_v2_intraday_upload(intraday_upload, run_root)
                except (AllPlanetScanV2EnrichedExportError, OSError) as exc:
                    st.warning(str(exc))
        if download_choice != "Intraday event-reaction CSV" or intraday_path is not None:
            config = AllPlanetScanV2Config(
                start_date=start_date,
                end_date=end_date,
                storage_root=run_root,
                intraday_price_csv_path=intraday_path,
            )
            # The background worker ultimately calls build_all_planet_scan_v2_enriched_package(config).
            job = _AllPlanetScanV2BackgroundJob(config)
            job.start()
            st.session_state["all_planet_scan_v2_workspace"] = workspace
            st.session_state["all_planet_scan_v2_range"] = (start_date, end_date)
            st.session_state["all_planet_scan_v2_upload_id"] = getattr(intraday_upload, "file_id", None)
            st.session_state["all_planet_scan_v2_job"] = job
            st.session_state.pop("all_planet_scan_v2_result", None)
            st.rerun()

    job = st.session_state.get("all_planet_scan_v2_job")
    if job is not None:
        _render_all_planet_v2_progress_fragment()
        return

    result = st.session_state.get("all_planet_scan_v2_result")
    if not result or st.session_state.get("all_planet_scan_v2_range") != (start_date, end_date):
        return
    if download_choice == "Intraday event-reaction CSV" and (
        intraday_upload is None or intraday_upload.file_id != st.session_state.get("all_planet_scan_v2_upload_id")
    ):
        return

    download_kind = (
        "full_matrix"
        if download_choice == "Full matrix SOXX 12:00 CSV"
        else "intraday"
        if download_choice == "Intraday event-reaction CSV"
        else "rule_analysis"
    )

    try:
        if download_kind == "rule_analysis":
            download_path, download_bytes, rows = _validated_all_planet_v2_download_payload(result)
        else:
            download_path, download_bytes, rows = _validated_all_planet_v2_download_payload(
                result, download_kind
            )
    except (AllPlanetScanV2StaleArtifactError, AllPlanetScanV2VedicFeatureError, AllPlanetScanV2EnrichedExportError, OSError) as exc:
        st.session_state.pop("all_planet_scan_v2_result", None)
        if str(exc) in {
            RULE_ANALYSIS_ACTUALS_MISSING_MESSAGE,
            FULL_MATRIX_ACTUALS_MISSING_MESSAGE,
            INTRADAY_REACTION_MISSING_MESSAGE,
        }:
            st.warning(str(exc))
        else:
            st.error("All Planet Scan v2 rule-analysis CSV is stale or unavailable. Rerun the scan before downloading.")
        return

    st.caption(f"Selected date range: {start_date.isoformat()} to {end_date.isoformat()}")
    metrics = st.columns(3)
    metrics[0].metric("CSV rows", len(rows))
    metrics[1].metric("Scan duration seconds", result["scan_duration_seconds"])
    metrics[2].metric("Canonical dataset hash", str(result["canonical_dataset_hash"])[:12])

    download_label = (
        "Download full matrix SOXX 12:00 CSV"
        if download_kind == "full_matrix"
        else "Download intraday event-reaction CSV"
        if download_kind == "intraday"
        else "Download rule-analysis CSV"
    )
    st.download_button(
        download_label,
        data=download_bytes,
        file_name=download_path.name,
        mime="text/csv",
        key="all_planet_v2_rule_analysis_csv_download",
    )
    st.markdown("#### First 100 Rows")
    st.dataframe(rows.head(100), width="stretch", hide_index=True)


def dataframe_to_markdown(df: pd.DataFrame) -> str:
    """Render a simple markdown table without requiring pandas' tabulate extra."""
    if df.empty:
        return "_No rows._"
    columns = [str(column) for column in df.columns]
    lines = [
        "| " + " | ".join(columns) + " |",
        "| " + " | ".join("---" for _ in columns) + " |",
    ]
    for _, row in df.iterrows():
        values = [str(row[column]).replace("\n", " ") for column in df.columns]
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    st.set_page_config(page_title=PAGE_ALL_PLANET, layout="wide")
    render_all_planet_scan_v2_page()
