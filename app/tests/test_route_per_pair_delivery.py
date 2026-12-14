import json
import logging
import uuid

import gundi_core.schemas.v2 as schemas_v2
import pytest

from app.conftest import async_return
from app.services.process_messages import process_observation_event
from app.tests.test_process_observation_batches_v2 import (
    _batch_attributes,
    _make_batch_event_dict,
)

PROVIDER_ID = "ddd0946d-15b0-4308-b93d-e0470b6d33b6"


def _pair_route(route_v2, destination, *, mapping_default, route_id=None):
    """A 1 provider -> 1 destination route with its own configuration."""
    configuration = route_v2.configuration.copy(
        deep=True, update={"id": str(uuid.uuid4())}
    )
    configuration.data = {"marker": mapping_default}
    return route_v2.copy(
        deep=True,
        update={
            "id": route_id or str(uuid.uuid4()),
            "destinations": [destination],
            "configuration": configuration,
            "filters": {},
        },
    )


def _serve(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection,
    routes,
    destination_integration_v2,
    default_route=None,
):
    """Portal mock: the connection lists `routes` as its routing rules and each
    route is served by id."""
    connection = connection.copy(
        update={
            "routing_rules": [
                schemas_v2.ConnectionRoute(id=r.id, name=r.name) for r in routes
            ],
            "default_route": (
                schemas_v2.ConnectionRoute(id=default_route.id, name=default_route.name)
                if default_route
                else None
            ),
        }
    )
    by_id = {str(r.id): r for r in routes}
    mock_gundi_client_v2.get_connection_details.return_value = async_return(connection)
    mock_gundi_client_v2.get_route_details.side_effect = (
        lambda route_id: async_return(by_id[str(route_id)])
    )
    mock_gundi_client_v2.get_integration_details.side_effect = (
        lambda integration_id: async_return(
            destination_integration_v2.copy(update={"id": str(integration_id)})
        )
    )
    mocker.patch("app.core.gundi._cache_db", mock_cache)
    mocker.patch("app.core.gundi.portal_v2", mock_gundi_client_v2)
    return connection


@pytest.fixture(autouse=True)
def no_delivery_marks(mocker):
    """Delivery marks live in Redis for an hour and the fixtures reuse one event and one
    destination id, so a mark left by an earlier run would skip the delivery under test."""
    mocker.patch(
        "app.services.event_handlers.is_destination_complete",
        mocker.AsyncMock(return_value=False),
    )
    mocker.patch(
        "app.services.event_handlers.set_destination_complete", mocker.AsyncMock()
    )


@pytest.fixture
def delivery_spies(mocker):
    seen = []

    async def transform(*, observation, destination, provider, route_configuration):
        seen.append((str(destination.id), route_configuration.data["marker"]))
        return {"transformed": True}

    mocker.patch(
        "app.services.event_handlers.transform_observation_v2", side_effect=transform
    )
    mocker.patch(
        "app.services.event_handlers.send_message_to_gcp_pubsub_dispatcher",
        mocker.AsyncMock(),
    )
    return seen


@pytest.mark.asyncio
async def test_each_destination_uses_its_own_route_configuration(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    d1 = route_v2.destinations[0]
    d2 = d1.copy(update={"id": str(uuid.uuid4()), "name": "Second"})
    routes = [
        _pair_route(route_v2, d1, mapping_default="first"),
        _pair_route(route_v2, d2, mapping_default="second"),
    ]
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        routes,
        destination_integration_v2,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert sorted(delivery_spies) == sorted(
        [(str(d1.id), "first"), (str(d2.id), "second")]
    )


@pytest.mark.asyncio
async def test_a_provider_without_a_default_route_still_delivers_through_its_routes(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    routes = [_pair_route(route_v2, route_v2.destinations[0], mapping_default="only")]
    connection = _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        routes,
        destination_integration_v2,
    )
    assert connection.default_route is None
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == [(str(route_v2.destinations[0].id), "only")]


@pytest.mark.asyncio
async def test_the_default_route_wins_a_destination_two_routes_reach(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    d1 = route_v2.destinations[0]
    default = _pair_route(route_v2, d1, mapping_default="default", route_id="f" * 8 + "-0000-4000-8000-000000000000")
    other = _pair_route(route_v2, d1, mapping_default="other", route_id="0" * 8 + "-0000-4000-8000-000000000000")
    # the other route is listed first: the default route still wins
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [other, default],
        destination_integration_v2,
        default_route=default,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == [(str(d1.id), "default")]


@pytest.mark.asyncio
async def test_without_a_default_route_the_oldest_route_wins_a_destination_two_routes_reach(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    d1 = route_v2.destinations[0]
    # the portal lists routing rules oldest first; the oldest has the highest id on purpose
    oldest = _pair_route(route_v2, d1, mapping_default="oldest", route_id="f" * 8 + "-0000-4000-8000-000000000000")
    newer = _pair_route(route_v2, d1, mapping_default="newer", route_id="0" * 8 + "-0000-4000-8000-000000000000")
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [oldest, newer],
        destination_integration_v2,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == [(str(d1.id), "oldest")]


@pytest.mark.asyncio
async def test_a_provider_whose_routes_are_all_off_discards_without_an_error_log(
    caplog,
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    """The portal leaves disabled routes out of routing_rules but keeps the default route."""
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [],
        destination_integration_v2,
        default_route=route_v2,
    )
    activity_publish = mocker.patch(
        "app.services.activity_logger.send_event_to_integration_events_topic",
        return_value=async_return(None),
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with caplog.at_level(logging.INFO):
        await process_observation_event(
            raw_observation_v2, raw_observation_v2_attributes
        )

    assert delivery_spies == []
    mock_gundi_client_v2.get_route_details.assert_not_called()
    activity_publish.assert_not_called()
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


@pytest.mark.asyncio
async def test_a_provider_with_no_routes_delivers_nothing(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    _serve(
        mocker, mock_cache, mock_gundi_client_v2, connection_v2, [], destination_integration_v2
    )
    mocker.patch(
        "app.services.activity_logger._cache_db",
        mocker.MagicMock(set=mocker.MagicMock(return_value=async_return(True))),
    )
    mocker.patch(
        "app.services.activity_logger.send_event_to_integration_events_topic",
        return_value=async_return(None),
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == []


@pytest.mark.asyncio
async def test_a_retry_after_a_failed_route_delivers_only_the_one_that_failed(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    """Each route's destination is marked when its delivery is done, so the redelivered
    message skips the one that succeeded."""
    marks = set()

    async def is_complete(event_id, destination_id):
        return (event_id, destination_id) in marks

    async def set_complete(event_id, destination_id):
        marks.add((event_id, destination_id))

    mocker.patch("app.services.event_handlers.is_destination_complete", is_complete)
    mocker.patch("app.services.event_handlers.set_destination_complete", set_complete)
    d1 = route_v2.destinations[0]
    d2 = d1.copy(update={"id": str(uuid.uuid4()), "name": "Second"})
    routes = [
        _pair_route(route_v2, d1, mapping_default="first", route_id="0" * 8 + "-0000-4000-8000-000000000000"),
        _pair_route(route_v2, d2, mapping_default="second", route_id="f" * 8 + "-0000-4000-8000-000000000000"),
    ]
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        routes,
        destination_integration_v2,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID
    publish = mocker.patch(
        "app.services.event_handlers.send_message_to_gcp_pubsub_dispatcher",
        mocker.AsyncMock(side_effect=[None, RuntimeError("topic unavailable"), None]),
    )

    with pytest.raises(RuntimeError):
        await process_observation_event(
            raw_observation_v2, raw_observation_v2_attributes
        )
    delivery_spies.clear()
    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == [(str(d2.id), "second")]
    assert publish.await_count == 3


@pytest.mark.asyncio
async def test_a_batch_applies_each_routes_own_configuration_and_source_filter(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
):
    mocker.patch("app.core.settings.ROUTING_FILTERS_ENABLED", True)
    d1 = route_v2.destinations[0]
    d2 = d1.copy(update={"id": str(uuid.uuid4()), "name": "Second"})
    first = _pair_route(route_v2, d1, mapping_default="first")
    second = _pair_route(route_v2, d2, mapping_default="second")
    routes = []
    for route, destination, allowed in (
        (first, d1, ["device-0", "device-1"]),
        (second, d2, ["device-2"]),
    ):
        rule = {
            "type": "list",
            "mode": "whitelist",
            "enabled": True,
            "by_provider": {PROVIDER_ID: allowed},
        }
        routes.append(
            schemas_v2.Route.parse_obj(
                {**json.loads(route.json()), "filters": {str(destination.id): rule}}
            )
        )
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        routes,
        destination_integration_v2,
    )

    async def transform(*, observation, destination, provider, route_configuration):
        return {
            "marker": route_configuration.data["marker"],
            "device": observation.external_source_id,
        }

    mocker.patch(
        "app.services.event_handlers.transform_observation_v2", side_effect=transform
    )
    send_mock = mocker.AsyncMock()
    mocker.patch(
        "app.services.event_handlers.send_message_to_gcp_pubsub_dispatcher", send_mock
    )
    mocker.patch(
        "app.services.event_handlers.send_events_to_routing_events_topic",
        mocker.AsyncMock(),
    )

    await process_observation_event(
        _make_batch_event_dict(observations_count=3, data_provider_id=PROVIDER_ID),
        _batch_attributes(3),
    )

    published = {}
    for call in send_mock.call_args_list:
        published.setdefault(str(call.kwargs["destination"].id), []).append(
            json.loads(call.kwargs["message"].decode("utf-8"))
        )
    flat = {
        destination_id: sorted((p["marker"], p["device"]) for p in payloads)
        for destination_id, payloads in published.items()
    }
    assert flat == {
        str(d1.id): [("first", "device-0"), ("first", "device-1")],
        str(d2.id): [("second", "device-2")],
    }
