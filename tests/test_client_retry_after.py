"""The Python client's errors carry the server's Retry-After (roadmap M5-02, ADR-0033; section FH's scenario 12)."""

import httpx
import pytest

from receiptdb.client import ApiError, ReceiptClient


def client(status, headers=None):
    def reply(request):
        return httpx.Response(status, json={"error": "HTTPException", "detail": "rate limit"}, headers=headers or {})
    return ReceiptClient(http=httpx.Client(transport=httpx.MockTransport(reply), base_url="http://rdb"))


@pytest.mark.parametrize("status,headers,wait", [(429, {"Retry-After": "3"}, 3.0), (503, {"Retry-After": "1"}, 1.0),
                                                 (400, {}, None), (429, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}, None)])
def test_an_error_says_how_long_to_wait(status, headers, wait):
    with pytest.raises(ApiError) as e:
        client(status, headers)._call("GET", "/v1/status")
    assert e.value.status == status and e.value.retry_after == wait
