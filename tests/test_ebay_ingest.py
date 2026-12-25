import json
from pathlib import Path

import pytest

from include import ebay_ingest


FIXTURES_DIR = Path(__file__).parent / "fixtures"


class FakeResponse:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload
        self.text = ""

    def json(self):
        return self._payload


def read_fixture(filename):
    with (FIXTURES_DIR / filename).open(encoding="utf-8") as fixture:
        return json.load(fixture)


def setup_api_mocks(monkeypatch, search_responses):
    taxonomy_response = FakeResponse(
        200,
        read_fixture("ebay_taxonomy_response.json"),
    )
    requested_search = []

    def fake_get(url, headers=None, params=None, timeout=None):
        if url == ebay_ingest.TAXONOMY_URL:
            return taxonomy_response
        requested_search.append((headers.copy(), params.copy()))
        if not search_responses:
            raise AssertionError("Unexpected extra eBay search request.")
        return search_responses.pop(0)

    monkeypatch.setattr(ebay_ingest.requests, "get", fake_get)
    monkeypatch.setattr(ebay_ingest.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(ebay_ingest, "get_access_token", lambda: "test-token")
    return requested_search


def response_with_items(items):
    return FakeResponse(200, {"itemSummaries": items})


def test_valid_batch_is_extracted_from_saved_responses(monkeypatch):
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(200, read_fixture("ebay_search_response.json")),
            response_with_items([]),
        ],
    )

    items = ebay_ingest.scrape_all_ebay_categories()

    assert len(items) == 1
    assert items[0]["itemId"] == "v1|123456789|0"
    assert items[0]["scraped_category_id"] == "12345"
    assert len(requested_search) == 2


def test_empty_extraction_is_rejected(monkeypatch):
    setup_api_mocks(monkeypatch, [response_with_items([])])

    with pytest.raises(ValueError, match="no listing records"):
        ebay_ingest.scrape_all_ebay_categories()


@pytest.mark.parametrize(
    "items, message",
    [
        ([{"title": "Missing item id"}], "itemId"),
        ([{"itemId": 12345}], "itemId"),
        ([None], "object"),
    ],
)
def test_invalid_item_fields_are_rejected(monkeypatch, items, message):
    setup_api_mocks(monkeypatch, [response_with_items(items)])

    with pytest.raises(ValueError, match=message):
        ebay_ingest.scrape_all_ebay_categories()


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"itemSummaries": "not-a-list"},
    ],
)
def test_missing_or_wrong_type_page_field_is_rejected(monkeypatch, payload):
    setup_api_mocks(monkeypatch, [FakeResponse(200, payload)])

    with pytest.raises(ValueError):
        ebay_ingest.scrape_all_ebay_categories()


def test_duplicate_item_key_within_extraction_is_skipped(monkeypatch):
    duplicate = {"itemId": "v1|123456789|0"}
    setup_api_mocks(
        monkeypatch,
        [
            response_with_items([duplicate.copy(), duplicate.copy()]),
            response_with_items([]),
        ],
    )

    items = ebay_ingest.scrape_all_ebay_categories()

    assert len(items) == 1
    assert items[0]["itemId"] == duplicate["itemId"]


def test_same_item_in_different_categories_is_allowed(monkeypatch):
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(200, read_fixture("ebay_search_response.json")),
            response_with_items([]),
            FakeResponse(200, read_fixture("ebay_search_response.json")),
            response_with_items([]),
        ],
    )
    monkeypatch.setattr(
        ebay_ingest,
        "get_all_top_categories",
        lambda _token: [
            {"id": "12345", "name": "Cameras"},
            {"id": "67890", "name": "Electronics"},
        ],
    )

    items = ebay_ingest.scrape_all_ebay_categories()

    assert [item["scraped_category_id"] for item in items] == ["12345", "67890"]
    assert len(requested_search) == 4


def test_duplicate_item_key_on_later_page_is_skipped(monkeypatch):
    fixture_page = read_fixture("ebay_search_response.json")
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(200, fixture_page),
            FakeResponse(200, fixture_page),
            response_with_items([]),
        ],
    )

    items = ebay_ingest.scrape_all_ebay_categories()

    assert len(items) == 1
    assert len(requested_search) == 3


def test_401_refreshes_token_before_retrying(monkeypatch):
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(401),
            FakeResponse(200, read_fixture("ebay_search_response.json")),
            response_with_items([]),
        ],
    )
    tokens = iter(["expired-token", "refreshed-token"])
    monkeypatch.setattr(ebay_ingest, "get_access_token", lambda: next(tokens))

    items = ebay_ingest.scrape_all_ebay_categories()

    assert len(items) == 1
    assert requested_search[0][0]["Authorization"] == "Bearer expired-token"
    assert requested_search[1][0]["Authorization"] == "Bearer refreshed-token"


@pytest.mark.parametrize("status_code", [429, 500])
def test_retryable_http_status_retries_and_can_recover(monkeypatch, status_code):
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(status_code),
            FakeResponse(200, read_fixture("ebay_search_response.json")),
            response_with_items([]),
        ],
    )

    items = ebay_ingest.scrape_all_ebay_categories()

    assert len(items) == 1
    assert len(requested_search) == 3


@pytest.mark.parametrize("status_code", [429, 500])
def test_retryable_http_status_stops_at_retry_limit(monkeypatch, status_code):
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(status_code)
            for _ in range(ebay_ingest.MAX_API_RETRIES + 1)
        ],
    )

    with pytest.raises(RuntimeError, match="retries exhausted"):
        ebay_ingest.scrape_all_ebay_categories()

    assert len(requested_search) == ebay_ingest.MAX_API_RETRIES + 1


def test_failed_later_page_rejects_the_whole_extraction(monkeypatch):
    requested_search = setup_api_mocks(
        monkeypatch,
        [
            FakeResponse(200, read_fixture("ebay_search_response.json")),
            *[
                FakeResponse(500)
                for _ in range(ebay_ingest.MAX_API_RETRIES + 1)
            ],
        ],
    )

    with pytest.raises(RuntimeError, match="retries exhausted"):
        ebay_ingest.scrape_all_ebay_categories()

    assert len(requested_search) == ebay_ingest.MAX_API_RETRIES + 2
