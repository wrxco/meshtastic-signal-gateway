from __future__ import annotations

import asyncio
import html
import logging
from collections import defaultdict
from collections.abc import Mapping
from threading import Lock


def _normalize_labels(labels: Mapping[str, str] | None) -> tuple[tuple[str, str], ...]:
    if not labels:
        return ()
    return tuple(sorted((str(k), str(v)) for k, v in labels.items()))


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)

    def inc(
        self,
        name: str,
        value: float = 1.0,
        *,
        labels: Mapping[str, str] | None = None,
    ) -> None:
        key = (name, _normalize_labels(labels))
        with self._lock:
            self._counters[key] += value

    def set_gauge(
        self,
        name: str,
        value: float,
        *,
        labels: Mapping[str, str] | None = None,
    ) -> None:
        key = (name, _normalize_labels(labels))
        with self._lock:
            self._gauges[key] = value

    def render_prometheus(self) -> str:
        lines: list[str] = []
        counters, gauges = self.snapshot()
        counters_sorted = sorted(counters.items(), key=lambda x: x[0])
        gauges_sorted = sorted(gauges.items(), key=lambda x: x[0])

        seen_types: set[tuple[str, str]] = set()

        for (name, labels), value in counters_sorted:
            if (name, "counter") not in seen_types:
                lines.append(f"# TYPE {name} counter")
                seen_types.add((name, "counter"))
            lines.append(_format_metric_line(name, value, labels))

        for (name, labels), value in gauges_sorted:
            if (name, "gauge") not in seen_types:
                lines.append(f"# TYPE {name} gauge")
                seen_types.add((name, "gauge"))
            lines.append(_format_metric_line(name, value, labels))

        if not lines:
            lines.append("# no metrics yet")

        return "\n".join(lines) + "\n"

    def snapshot(
        self,
    ) -> tuple[
        dict[tuple[str, tuple[tuple[str, str], ...]], float],
        dict[tuple[str, tuple[tuple[str, str], ...]], float],
    ]:
        with self._lock:
            return dict(self._counters), dict(self._gauges)

    def render_dashboard_html(self) -> str:
        counters, gauges = self.snapshot()

        def gauge_value(name: str, labels: Mapping[str, str] | None = None) -> float:
            return gauges.get((name, _normalize_labels(labels)), 0.0)

        def counter_value(name: str, labels: Mapping[str, str] | None = None) -> float:
            return counters.get((name, _normalize_labels(labels)), 0.0)

        def counter_sum(name: str, *, label_key: str, label_value: str) -> float:
            total = 0.0
            for (metric_name, labels), value in counters.items():
                if metric_name != name:
                    continue
                label_map = dict(labels)
                if label_map.get(label_key) == label_value:
                    total += value
            return total

        gateway_up = gauge_value("gateway_up")
        signal_up = gauge_value("gateway_adapter_up", {"adapter": "signal"})
        meshtastic_up = gauge_value("gateway_adapter_up", {"adapter": "meshtastic"})
        in_signal = counter_value("gateway_messages_in_total", {"source": "signal"})
        in_mesh = counter_value("gateway_messages_in_total", {"source": "mesh"})
        forwarded_signal_to_mesh = counter_value(
            "gateway_forwarded_total",
            {"direction": "signal_to_mesh"},
        )
        forwarded_mesh_to_signal = counter_value(
            "gateway_forwarded_total",
            {"direction": "mesh_to_signal"},
        )
        dropped_signal = counter_sum(
            "gateway_adapter_dropped_total",
            label_key="adapter",
            label_value="signal",
        )
        dropped_meshtastic = counter_sum(
            "gateway_adapter_dropped_total",
            label_key="adapter",
            label_value="meshtastic",
        )

        cards = [
            ("Gateway Up", f"{gateway_up:.0f}"),
            ("Signal Adapter Up", f"{signal_up:.0f}"),
            ("Meshtastic Adapter Up", f"{meshtastic_up:.0f}"),
            ("Messages In (Signal)", f"{in_signal:.0f}"),
            ("Messages In (Mesh)", f"{in_mesh:.0f}"),
            ("Forwarded Signal->Mesh", f"{forwarded_signal_to_mesh:.0f}"),
            ("Forwarded Mesh->Signal", f"{forwarded_mesh_to_signal:.0f}"),
            ("Dropped (Signal)", f"{dropped_signal:.0f}"),
            ("Dropped (Meshtastic)", f"{dropped_meshtastic:.0f}"),
        ]

        rows: list[str] = []
        for (name, labels), value in sorted(counters.items(), key=lambda item: item[0]):
            label_text = ", ".join(f"{k}={v}" for k, v in labels) if labels else "-"
            rows.append(
                "<tr>"
                f"<td>{html.escape(name)}</td>"
                "<td>counter</td>"
                f"<td>{html.escape(label_text)}</td>"
                f"<td>{value:.3f}</td>"
                "</tr>"
            )
        for (name, labels), value in sorted(gauges.items(), key=lambda item: item[0]):
            label_text = ", ".join(f"{k}={v}" for k, v in labels) if labels else "-"
            rows.append(
                "<tr>"
                f"<td>{html.escape(name)}</td>"
                "<td>gauge</td>"
                f"<td>{html.escape(label_text)}</td>"
                f"<td>{value:.3f}</td>"
                "</tr>"
            )

        cards_html = "".join(
            (
                "<div class='card'>"
                f"<div class='label'>{html.escape(label)}</div>"
                f"<div class='value'>{html.escape(value)}</div>"
                "</div>"
            )
            for label, value in cards
        )
        rows_html = "".join(rows) if rows else "<tr><td colspan='4'>No metrics yet</td></tr>"
        return (
            "<!doctype html>"
            "<html><head><meta charset='utf-8'>"
            "<meta http-equiv='refresh' content='5'>"
            "<title>Gateway Stats</title>"
            "<style>"
            "body{font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Arial,sans-serif;margin:24px;background:#f6f8fb;color:#111;}"
            "h1{margin:0 0 6px 0;font-size:24px;}"
            ".sub{color:#444;margin:0 0 18px 0;}"
            ".grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;margin-bottom:18px;}"
            ".card{background:#fff;border:1px solid #d8dee8;border-radius:10px;padding:12px;}"
            ".label{font-size:12px;color:#5a6475;margin-bottom:6px;}"
            ".value{font-size:22px;font-weight:700;}"
            "table{width:100%;border-collapse:collapse;background:#fff;border:1px solid #d8dee8;}"
            "th,td{border:1px solid #e5e9f0;padding:8px;font-size:13px;text-align:left;vertical-align:top;}"
            "th{background:#eef2f7;}"
            "code{background:#eef2f7;padding:2px 6px;border-radius:6px;}"
            "</style></head><body>"
            "<h1>Gateway Stats</h1>"
            "<p class='sub'>Auto-refresh every 5s. Prometheus endpoint: <code>/metrics</code></p>"
            f"<div class='grid'>{cards_html}</div>"
            "<table><thead><tr><th>Metric</th><th>Type</th><th>Labels</th><th>Value</th></tr></thead>"
            f"<tbody>{rows_html}</tbody></table>"
            "</body></html>"
        )


def _format_metric_line(name: str, value: float, labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return f"{name} {value}"

    rendered_labels = ",".join(f'{k}="{_escape_label_value(v)}"' for k, v in labels)
    return f"{name}{{{rendered_labels}}} {value}"


class MetricsServer:
    def __init__(
        self,
        *,
        registry: MetricsRegistry,
        bind_host: str,
        bind_port: int,
        enabled: bool,
    ) -> None:
        self._registry = registry
        self._bind_host = bind_host
        self._bind_port = bind_port
        self._enabled = enabled
        self._server: asyncio.AbstractServer | None = None
        self._logger = logging.getLogger("gateway.metrics")

    async def run(self) -> None:
        if not self._enabled:
            self._logger.info("Metrics server disabled")
            return

        try:
            self._server = await asyncio.start_server(
                self._handle_client,
                host=self._bind_host,
                port=self._bind_port,
            )
        except OSError:
            self._logger.exception(
                "Metrics server failed to bind on %s:%s; continuing without metrics endpoint",
                self._bind_host,
                self._bind_port,
            )
            return
        self._logger.info(
            "Metrics server listening on %s:%s",
            self._bind_host,
            self._bind_port,
        )
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is None:
            return

        self._server.close()
        await self._server.wait_closed()
        self._server = None

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request_head = await asyncio.wait_for(reader.read(8192), timeout=2.0)
        except Exception:
            writer.close()
            await writer.wait_closed()
            return

        first_line = request_head.split(b"\r\n", 1)[0].decode("utf-8", errors="replace")
        parts = first_line.split(" ")
        method = parts[0] if len(parts) > 0 else ""
        raw_path = parts[1] if len(parts) > 1 else ""
        path = raw_path.split("?", 1)[0]

        if method == "GET" and path == "/metrics":
            body = self._registry.render_prometheus().encode("utf-8")
            response = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("utf-8")
                + b"Connection: close\r\n\r\n"
                + body
            )
        elif method == "GET" and path in {"/", "/stats"}:
            body = self._registry.render_dashboard_html().encode("utf-8")
            response = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/html; charset=utf-8\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("utf-8")
                + b"Connection: close\r\n\r\n"
                + body
            )
        else:
            body = b"not found\n"
            response = (
                b"HTTP/1.1 404 Not Found\r\n"
                b"Content-Type: text/plain; charset=utf-8\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("utf-8")
                + b"Connection: close\r\n\r\n"
                + body
            )

        writer.write(response)
        await writer.drain()
        writer.close()
        await writer.wait_closed()
