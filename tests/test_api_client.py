from unittest.mock import Mock

import pytest
import requests

from api_client import RouteAPIClient, RouteAPIError


@pytest.fixture
def api_config() -> dict:
    return {
        "base_url": "http://route-api",
        "request_timeout_seconds": 7,
        "api": {
            "query_list": {
                "url": "/api/v1/routes/query_list",
                "method": "POST",
                "params": {"tag": ["night"], "page": 1, "page_size": 2},
            },
            "query_detail": {"url": "/api/v1/routes/query/{route_id}"},
        },
    }


def make_response(payload: dict) -> Mock:
    response = Mock()
    response.json.return_value = payload
    return response


def test_iter_routes_reads_all_pages(api_config: dict) -> None:
    client = RouteAPIClient(api_config)
    client.session.post = Mock(
        side_effect=[
            make_response(
                {
                    "code": 200,
                    "data": {
                        "pages": 2,
                        "list": [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}],
                    },
                }
            ),
            make_response(
                {
                    "code": 200,
                    "data": {"pages": 2, "list": [{"id": 3, "name": "C"}]},
                }
            ),
        ]
    )

    assert [route["id"] for route in client.iter_routes()] == [1, 2, 3]
    first_call = client.session.post.call_args_list[0]
    assert first_call.kwargs["json"]["tag"] == ["night"]
    assert first_call.kwargs["timeout"] == 7
    assert client.session.post.call_args_list[1].kwargs["json"]["page"] == 2


def test_iter_routes_handles_empty_result(api_config: dict) -> None:
    client = RouteAPIClient(api_config)
    client.session.post = Mock(
        return_value=make_response(
            {"code": 200, "data": {"pages": 0, "list": []}}
        )
    )

    assert list(client.iter_routes()) == []


def test_iter_routes_propagates_timeout(api_config: dict) -> None:
    client = RouteAPIClient(api_config)
    client.session.post = Mock(side_effect=requests.Timeout("timed out"))

    with pytest.raises(requests.Timeout):
        list(client.iter_routes())


def test_iter_routes_rejects_application_error(api_config: dict) -> None:
    client = RouteAPIClient(api_config)
    client.session.post = Mock(
        return_value=make_response({"code": 500, "message": "database unavailable"})
    )

    with pytest.raises(RouteAPIError, match="database unavailable"):
        list(client.iter_routes())
