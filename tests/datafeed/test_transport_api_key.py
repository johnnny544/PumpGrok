"""The paid RPC key is an x-api-key header, never a URL and never a log line."""

from __future__ import annotations

import logging
from typing import Any, ClassVar

import pytest

from pumpgrok.datafeed import transport
from pumpgrok.datafeed.transport import HttpxJsonRpc, WebsocketSession, make_read_transport

_KEY = "paid-rpc-key-sentinel"
_URL = "https://rpc.example.invalid"


class _FakeResponse:
    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, object]:
        return {"jsonrpc": "2.0", "result": "ok", "id": 1}


class _FakeClient:
    captured: ClassVar[dict[str, Any]] = {}

    def __init__(self, **kwargs: Any) -> None:
        _FakeClient.captured = kwargs

    async def __aenter__(self) -> _FakeClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def post(
        self, url: str, json: dict[str, object], headers: dict[str, str] | None = None
    ) -> _FakeResponse:
        _FakeClient.captured["url"] = url
        _FakeClient.captured["headers"] = headers
        return _FakeResponse()


class _FakeConnection:
    captured: ClassVar[dict[str, Any]] = {}

    def __init__(self, url: str, **kwargs: Any) -> None:
        _FakeConnection.captured = {"url": url, **kwargs}

    async def __aenter__(self) -> object:
        return object()

    async def __aexit__(self, *exc: object) -> bool:
        return False


async def test_http_transport_sends_api_key_header_and_does_not_log_it(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(transport.httpx, "AsyncClient", _FakeClient)
    with caplog.at_level(logging.DEBUG):
        body = await HttpxJsonRpc(api_key=_KEY).send(
            _URL, {"jsonrpc": "2.0", "id": 1, "method": "getHealth", "params": []}
        )
    assert body["result"] == "ok"
    assert _FakeClient.captured["headers"] == {"x-api-key": _KEY}
    assert _KEY not in caplog.text
    assert _FakeClient.captured["url"] == _URL


def test_make_read_transport_refuses_a_key_in_the_url() -> None:
    with pytest.raises(ValueError):
        make_read_transport(f"{_URL}/?api-key={_KEY}", api_key=_KEY)


async def test_websocket_session_sends_the_header_on_connect() -> None:
    session = WebsocketSession(
        "wss://rpc.example.invalid",
        connect_fn=_FakeConnection,
        additional_headers={"x-api-key": _KEY},
    )
    try:
        await session._open()
    finally:
        await session._teardown()
    assert _FakeConnection.captured["additional_headers"] == {"x-api-key": _KEY}
    assert _KEY not in _FakeConnection.captured["url"]
