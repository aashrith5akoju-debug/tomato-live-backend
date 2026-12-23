import os
from collections.abc import AsyncIterator

import httpx
import pytest

BASE_URL = os.getenv("TEST_BASE_URL", "http://127.0.0.1:8000")


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10.0) as ac:
        yield ac


async def test_dashboard_returns_200_html(client: httpx.AsyncClient) -> None:
    resp = await client.get("/dashboard")
    assert resp.status_code == 200
    assert "text/html" in resp.headers.get("content-type", "")
    assert "Tomato Live" in resp.text
    assert "/api/eval/actors" in resp.text
    assert "/api/payments/webhook" in resp.text
    assert "/api/support/ask" in resp.text
    assert "leaflet" in resp.text.lower()


async def test_static_index_served(client: httpx.AsyncClient) -> None:
    resp = await client.get("/static/index.html")
    assert resp.status_code == 200
    assert "text/html" in resp.headers.get("content-type", "")
