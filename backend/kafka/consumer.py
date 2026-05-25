"""
backend/kafka/consumer.py
─────────────────────────────────────────────────────
StreamProcessor — consumes clinical_trial_events from Kafka,
accumulates events in a rolling window buffer, validates schema,
and exposes streaming metadata.
"""
from __future__ import annotations

import json
import logging
import os
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional, Tuple

from kafka import KafkaConsumer  # type: ignore
from kafka.errors import KafkaError  # type: ignore

REQUIRED_COLUMNS = [
    "patient_id", "patient_name", "age", "gender", "diagnosis",
    "treatment_group", "visit_date", "glucose_level", "side_effects", "severity",
]
VALID_SEVERITIES = {"Low", "Medium", "High", "Critical"}


class StreamProcessor:
    """
    Consumes from Kafka topic clinical_trial_events.
    Fills window_buffer until len >= window_threshold.
    All events written to stream_events.jsonl as they arrive.
    """

    def __init__(
        self,
        run_id: str,
        config: Dict[str, Any],
        etl_logger: logging.Logger,
        audit_service: Any,
        output_dir: str,
        streaming_state: Any = None,
    ) -> None:
        self.run_id = run_id
        self.config = config
        self.etl_logger = etl_logger
        self.audit_service = audit_service
        self.output_dir = output_dir
        self.streaming_state = streaming_state

        kafka_cfg = config.get("kafka", {})
        self._bootstrap_servers: str = kafka_cfg.get("bootstrap_servers", "localhost:9092")
        self._topic: str = kafka_cfg.get("topic", "clinical_trial_events")
        self._window_threshold: int = kafka_cfg.get("window_threshold", 500)
        self._consumer_timeout_ms: int = kafka_cfg.get("consumer_timeout_ms", 180000)

        self.window_buffer: Deque[Dict] = deque()
        self.schema_errors: List[Dict] = []
        self.events_received: int = 0
        self.events_valid: int = 0
        self.events_invalid: int = 0
        self.consumer_lag_samples: List[int] = []
        self.api_timeouts: int = 0
        self.is_done: bool = False

        self._jsonl_path = os.path.join(output_dir, "stream_events.jsonl")

    # ── Public API ────────────────────────────────────────────────────────────

    def consume_and_process(self) -> List[Dict]:
        """
        Read events from Kafka after the producer has finished publishing.
        Returns list of valid events from window_buffer (up to window_threshold).
        """
        os.makedirs(self.output_dir, exist_ok=True)
        group_id = f"clinical_observability_{self.run_id}"

        kafka_cfg = self.config.get("kafka", {})
        delay_ms = int(kafka_cfg.get("inter_message_delay_ms", 50))
        publish_budget_s = (self._window_threshold * delay_ms) / 1000.0
        max_wait_s = max(
            self._consumer_timeout_ms / 1000.0,
            publish_budget_s + 60,
        )

        try:
            consumer = KafkaConsumer(
                bootstrap_servers=self._bootstrap_servers,
                auto_offset_reset="earliest",
                group_id=group_id,
                enable_auto_commit=True,
                max_poll_records=100,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                request_timeout_ms=15000,
                session_timeout_ms=30000,
                heartbeat_interval_ms=3000,
            )
            consumer.subscribe([self._topic])
        except KafkaError as exc:
            self.etl_logger.error(f"[Consumer] Failed to create KafkaConsumer: {exc}")
            self.is_done = True
            return []

        self.etl_logger.info(
            f"[Consumer] Started | topic={self._topic} group={group_id} "
            f"threshold={self._window_threshold} max_wait_s={max_wait_s:.0f}"
        )

        if not self._wait_for_assignment(consumer, timeout_s=45):
            self.etl_logger.error("[Consumer] Timed out waiting for partition assignment")
            consumer.close()
            self.is_done = True
            return []

        # Read from the start of the topic for this new consumer group
        try:
            consumer.seek_to_beginning()
            self.etl_logger.info("[Consumer] Assigned partitions — reading from earliest offset")
        except Exception as exc:
            self.etl_logger.warning(f"[Consumer] seek_to_beginning failed: {exc}")

        started = time.time()
        last_message_at = started

        try:
            with open(self._jsonl_path, "w", encoding="utf-8") as jsonl_fh:
                while len(self.window_buffer) < self._window_threshold:
                    if time.time() - started > max_wait_s:
                        self.etl_logger.warning(
                            f"[Consumer] Max wait {max_wait_s:.0f}s exceeded — "
                            f"buffer={len(self.window_buffer)}/{self._window_threshold}"
                        )
                        break

                    records = consumer.poll(timeout_ms=1000)
                    if not records:
                        if (time.time() - last_message_at) > 10 and self.events_received > 0:
                            self.etl_logger.info(
                                "[Consumer] No new messages for 10s — stopping"
                            )
                            break
                        continue

                    for _tp, messages in records.items():
                        for message in messages:
                            if self._handle_message(message, jsonl_fh):
                                if len(self.window_buffer) >= self._window_threshold:
                                    self.etl_logger.info(
                                        f"[Consumer] Window threshold "
                                        f"{self._window_threshold} reached — stopping"
                                    )
                                    break
                        if len(self.window_buffer) >= self._window_threshold:
                            break

        except Exception as exc:
            self.etl_logger.error(f"[Consumer] Consumer loop error: {exc}")
        finally:
            try:
                consumer.close()
            except Exception:
                pass
            self.is_done = True
            if self.streaming_state is not None:
                self.streaming_state.set_consumer_done()

        self.etl_logger.info(
            f"[Consumer] Done | received={self.events_received} valid={self.events_valid} "
            f"invalid={self.events_invalid} in_buffer={len(self.window_buffer)}"
        )

        self._write_data_fingerprint()
        return list(self.window_buffer)

    def _wait_for_assignment(self, consumer: KafkaConsumer, timeout_s: int = 45) -> bool:
        """Kafka needs a rebalance before poll returns records."""
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            consumer.poll(timeout_ms=500)
            if consumer.assignment():
                return True
        return False

    def _handle_message(self, message: Any, jsonl_fh: Any) -> bool:
        """Process one Kafka message. Returns True if a valid event was added."""
        try:
            event = message.value
            if not isinstance(event, dict):
                self.events_invalid += 1
                return False

            self.events_received += 1

            # Only count events published for this pipeline run
            if str(event.get("run_id", "")) != self.run_id:
                return False

            lag = max(0, message.offset)
            self.consumer_lag_samples.append(lag)

            is_valid, errors = self._validate_event_schema(event)
            if not is_valid:
                self.events_invalid += 1
                self.schema_errors.append({
                    "event_id": event.get("event_id", "?"),
                    "errors": errors,
                })
                self.etl_logger.warning(
                    f"[Consumer] Schema error event_id={event.get('event_id','?')}: {errors}"
                )
                return False

            self.events_valid += 1
            self.window_buffer.append(event)
            jsonl_fh.write(json.dumps(event) + "\n")

            if self.streaming_state is not None:
                self.streaming_state.record_consumed(lag)

            return True

        except Exception as exc:
            self.events_invalid += 1
            self.etl_logger.error(f"[Consumer] Message processing error: {exc}")
            return False

    def _validate_event_schema(self, event: Dict) -> Tuple[bool, List[str]]:
        """Check all 10 required columns, numeric ranges, and severity values."""
        errors: List[str] = []

        for col in REQUIRED_COLUMNS:
            if col not in event:
                errors.append(f"Missing column: {col}")

        if errors:
            return False, errors

        try:
            age = float(event["age"])
            if not (0 <= age <= 130):
                errors.append(f"age out of range: {age}")
        except (TypeError, ValueError):
            errors.append(f"age not numeric: {event.get('age')}")

        try:
            gluc = float(event["glucose_level"])
            if not (0 <= gluc <= 2000):
                errors.append(f"glucose_level out of range: {gluc}")
        except (TypeError, ValueError):
            errors.append(f"glucose_level not numeric: {event.get('glucose_level')}")

        sev = str(event.get("severity", "")).strip().title()
        if sev not in VALID_SEVERITIES:
            errors.append(f"severity invalid: '{sev}' (expected one of {VALID_SEVERITIES})")

        return len(errors) == 0, errors

    def get_streaming_metadata(self) -> Dict[str, Any]:
        lag_samples = self.consumer_lag_samples
        return {
            "events_received": self.events_received,
            "events_valid": self.events_valid,
            "events_invalid": self.events_invalid,
            "schema_errors": self.schema_errors,
            "consumer_lag_avg": (
                round(sum(lag_samples) / len(lag_samples), 2) if lag_samples else 0.0
            ),
            "consumer_lag_max": max(lag_samples, default=0),
            "window_size": len(self.window_buffer),
            "api_timeouts": self.api_timeouts,
        }

    def _write_data_fingerprint(self) -> None:
        """Write data_fingerprint.json with MD5 hash, row count, and source."""
        import hashlib

        fp_path = os.path.join(self.output_dir, "data_fingerprint.json")
        raw = f"{self.run_id}-{self.events_valid}".encode()
        fingerprint = {
            "run_id": self.run_id,
            "md5_fingerprint": hashlib.md5(raw).hexdigest(),
            "row_count": self.events_valid,
            "events_in_window": len(self.window_buffer),
            "data_source": "kafka_stream",
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        os.makedirs(self.output_dir, exist_ok=True)
        with open(fp_path, "w", encoding="utf-8") as fh:
            json.dump(fingerprint, fh, indent=2)
