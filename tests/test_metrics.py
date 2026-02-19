import asyncio
from contextlib import suppress

from app.core.metrics import MetricsRegistry, MetricsServer


def test_metrics_registry_prometheus_render():
    registry = MetricsRegistry()
    registry.inc("gateway_messages_in_total", labels={"source": "mesh"})
    registry.inc("gateway_messages_in_total", labels={"source": "mesh"})
    registry.set_gauge("gateway_up", 1.0)

    output = registry.render_prometheus()

    assert "# TYPE gateway_messages_in_total counter" in output
    assert 'gateway_messages_in_total{source="mesh"} 2.0' in output
    assert "# TYPE gateway_up gauge" in output
    assert "gateway_up 1.0" in output


def test_metrics_server_disabled_returns_cleanly():
    registry = MetricsRegistry()

    async def scenario() -> None:
        server = MetricsServer(
            registry=registry,
            bind_host="127.0.0.1",
            bind_port=9108,
            enabled=False,
        )
        await server.run()
        await server.stop()

    asyncio.run(scenario())


def test_metrics_dashboard_html_render():
    registry = MetricsRegistry()
    registry.set_gauge("gateway_up", 1.0)
    registry.inc("gateway_messages_in_total", labels={"source": "signal"})

    output = registry.render_dashboard_html()

    assert "Gateway Stats" in output
    assert "Gateway Up" in output
    assert "Messages In (Signal)" in output
    assert "/metrics" in output


def test_metrics_server_serves_stats_page():
    registry = MetricsRegistry()
    registry.set_gauge("gateway_up", 1.0)

    async def scenario() -> None:
        server = MetricsServer(
            registry=registry,
            bind_host="127.0.0.1",
            bind_port=0,
            enabled=True,
        )
        task = asyncio.create_task(server.run())

        for _ in range(100):
            if server._server and server._server.sockets:  # noqa: SLF001
                break
            await asyncio.sleep(0.01)
        assert server._server is not None  # noqa: SLF001
        sock = server._server.sockets[0]  # noqa: SLF001
        port = int(sock.getsockname()[1])

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET /stats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        data = await reader.read()
        writer.close()
        await writer.wait_closed()

        assert b"200 OK" in data
        assert b"Content-Type: text/html" in data
        assert b"Gateway Stats" in data

        await server.stop()
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    asyncio.run(scenario())
