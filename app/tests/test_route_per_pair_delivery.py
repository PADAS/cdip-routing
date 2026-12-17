import json
import logging
import uuid

import gundi_core.schemas.v2 as schemas_v2
from gundi_core.schemas.v2.gundi import LogLevel
import pytest

from app.conftest import async_return
from app.core.errors import ReferenceDataError
from gundi_client_v2.errors import GundiAPIError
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
    destinations=None,
):
    """Portal mock: the connection lists `routes` as its routing rules and each
    route is served by id."""
    connection = connection.copy(
        update={
            **({"destinations": destinations} if destinations else {}),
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
def per_route_delivery_on(per_route_on):
    """This file describes one delivery per route; the flag-off tests turn it back off."""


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
async def test_a_provider_whose_routes_are_all_off_discards_with_a_warning_and_no_error(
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
    mocker.patch(
        "app.services.activity_logger._cache_db",
        mocker.MagicMock(set=mocker.MagicMock(return_value=async_return(True))),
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
    activity_publish.assert_called_once()
    log = activity_publish.call_args.args[0].payload
    assert log.level == LogLevel.WARNING
    assert log.data["reason"] == "all_routes_off"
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


def _two_routes(route_v2):
    d1 = route_v2.destinations[0]
    d2 = d1.copy(update={"id": str(uuid.uuid4()), "name": "Second"})
    return (
        d1,
        d2,
        _pair_route(route_v2, d1, mapping_default="default"),
        _pair_route(route_v2, d2, mapping_default="other"),
    )


@pytest.fixture
def legacy_shape(mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2):
    """A default route reaching one destination plus a non-default route with a different
    configuration reaching another: the case where per-route delivery differs from before
    the route graph."""
    d1, d2, default, other = _two_routes(route_v2)
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [default, other],
        destination_integration_v2,
        default_route=default,
        destinations=[d1, d2],
    )
    return d1, d2


@pytest.mark.asyncio
async def test_with_per_route_delivery_off_every_destination_takes_the_default_routes_configuration(
    mocker, legacy_shape, delivery_spies, raw_observation_v2, raw_observation_v2_attributes
):
    mocker.patch("app.core.settings.ROUTING_PER_ROUTE_DELIVERY", False)
    d1, d2 = legacy_shape
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert sorted(delivery_spies) == sorted([(str(d1.id), "default"), (str(d2.id), "default")])


@pytest.mark.asyncio
async def test_with_per_route_delivery_on_each_destination_takes_its_own_routes_configuration(
    legacy_shape, delivery_spies, raw_observation_v2, raw_observation_v2_attributes
):
    d1, d2 = legacy_shape
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert sorted(delivery_spies) == sorted([(str(d1.id), "default"), (str(d2.id), "other")])


@pytest.mark.asyncio
@pytest.mark.parametrize("per_route, expected", [(False, "default"), (True, "other")])
async def test_a_batch_follows_the_per_route_delivery_flag(
    mocker, legacy_shape, delivery_spies, per_route, expected
):
    mocker.patch("app.core.settings.ROUTING_PER_ROUTE_DELIVERY", per_route)
    d1, d2 = legacy_shape

    await process_observation_event(
        _make_batch_event_dict(observations_count=2, data_provider_id=PROVIDER_ID),
        _batch_attributes(2),
    )

    assert {(d, m) for d, m in delivery_spies} == {(str(d1.id), "default"), (str(d2.id), expected)}


@pytest.fixture
def activity_log_spies(mocker):
    mocker.patch(
        "app.services.activity_logger._cache_db",
        mocker.MagicMock(set=mocker.MagicMock(return_value=async_return(True))),
    )
    return mocker.patch(
        "app.services.activity_logger.send_event_to_integration_events_topic",
        return_value=async_return(None),
    )


def _serve_with_a_route_that_fails(
    mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2
):
    d1, d2, healthy, broken = _two_routes(route_v2)
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [broken, healthy],
        destination_integration_v2,
        default_route=healthy,
    )
    served = mock_gundi_client_v2.get_route_details.side_effect

    def route_details(route_id):
        if str(route_id) == str(broken.id):
            raise RuntimeError("portal timeout")
        return served(route_id)

    mock_gundi_client_v2.get_route_details.side_effect = route_details
    return d1, broken


@pytest.mark.asyncio
async def test_a_route_that_fails_to_load_does_not_block_the_others_and_the_message_is_retried(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    activity_log_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    d1, broken = _serve_with_a_route_that_fails(
        mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with pytest.raises(ReferenceDataError) as excinfo:
        await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert str(broken.id) in str(excinfo.value)
    assert delivery_spies == [(str(d1.id), "default")]


@pytest.mark.asyncio
async def test_a_batch_route_that_fails_to_load_does_not_block_the_others_and_the_batch_is_retried(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    activity_log_spies,
):
    d1, broken = _serve_with_a_route_that_fails(
        mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2
    )

    with pytest.raises(ReferenceDataError) as excinfo:
        await process_observation_event(
            _make_batch_event_dict(observations_count=2, data_provider_id=PROVIDER_ID),
            _batch_attributes(2),
        )

    assert str(broken.id) in str(excinfo.value)
    assert {d for d, _ in delivery_spies} == {str(d1.id)}


@pytest.mark.asyncio
async def test_a_route_that_fails_to_load_holds_back_destinations_it_may_own(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    activity_log_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
):
    """The default route A fails and B reaches the same destination with another
    configuration: B must not deliver (and mark) it, or the retry would skip A's."""
    d1, _, a, b = _two_routes(route_v2)
    b = b.copy(update={"destinations": [d1]})
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [a, b],
        destination_integration_v2,
        default_route=a,
    )
    served = mock_gundi_client_v2.get_route_details.side_effect
    failing = {"on": True}

    def route_details(route_id):
        if failing["on"] and str(route_id) == str(a.id):
            raise RuntimeError("portal timeout")
        return served(route_id)

    mock_gundi_client_v2.get_route_details.side_effect = route_details
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with pytest.raises(ReferenceDataError):
        await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)
    assert delivery_spies == []

    failing["on"] = False
    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)
    assert delivery_spies == [(str(d1.id), "default")]


@pytest.mark.asyncio
async def test_a_route_that_loads_with_no_destinations_is_reported_and_skipped(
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
    d1, _, healthy, _ = _two_routes(route_v2)
    empty = healthy.copy(update={"id": str(uuid.uuid4()), "destinations": []})
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [healthy, empty],
        destination_integration_v2,
        default_route=healthy,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with caplog.at_level(logging.WARNING):
        await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == [(str(d1.id), "default")]
    assert any(str(empty.id) in r.getMessage() and "no destinations" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_a_batch_discards_when_every_route_is_off(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    activity_log_spies,
):
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [],
        destination_integration_v2,
        default_route=route_v2,
    )

    await process_observation_event(
        _make_batch_event_dict(observations_count=2, data_provider_id=PROVIDER_ID),
        _batch_attributes(2),
    )

    assert delivery_spies == []
    mock_gundi_client_v2.get_route_details.assert_not_called()
    assert activity_log_spies.call_args.args[0].payload.data["reason"] == "all_routes_off"


@pytest.mark.asyncio
async def test_a_batch_delivers_a_destination_two_routes_reach_once_through_the_oldest(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
):
    d1 = route_v2.destinations[0]
    first = _pair_route(route_v2, d1, mapping_default="first")
    second = _pair_route(route_v2, d1, mapping_default="second")
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [first, second],
        destination_integration_v2,
    )

    await process_observation_event(
        _make_batch_event_dict(observations_count=2, data_provider_id=PROVIDER_ID),
        _batch_attributes(2),
    )

    assert {(d, m) for d, m in delivery_spies} == {(str(d1.id), "first")}


def _mapped_route(route_v2, destination, provider_key):
    route = _pair_route(route_v2, destination, mapping_default="unused")
    route.configuration.data = {
        "field_mappings": {
            PROVIDER_ID: {
                "obv": {
                    str(destination.id): {
                        "default": provider_key,
                        "destination_field": "provider_key",
                    }
                }
            }
        }
    }
    return route


@pytest.fixture
def real_transformer_routes(
    mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2
):
    d1 = route_v2.destinations[0]
    d2 = d1.copy(update={"id": str(uuid.uuid4()), "name": "Second"})
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [_mapped_route(route_v2, d1, "key-one"), _mapped_route(route_v2, d2, "key-two")],
        destination_integration_v2,
    )
    send_mock = mocker.patch(
        "app.services.event_handlers.send_message_to_gcp_pubsub_dispatcher",
        mocker.AsyncMock(),
    )
    return d1, d2, send_mock


def _published_by_destination(send_mock):
    published = {}
    for call in send_mock.call_args_list:
        published[str(call.kwargs["destination"].id)] = (
            json.loads(call.kwargs["message"].decode("utf-8")),
            call.kwargs["attributes"],
        )
    return published


@pytest.mark.asyncio
async def test_each_destination_gets_the_payload_its_own_routes_mapping_produces(
    real_transformer_routes, raw_observation_v2, raw_observation_v2_attributes
):
    d1, d2, send_mock = real_transformer_routes
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    published = _published_by_destination(send_mock)
    assert {k: v[1]["provider_key"] for k, v in published.items()} == {
        str(d1.id): "key-one",
        str(d2.id): "key-two",
    }
    assert {k: v[0]["payload"]["provider_key"] for k, v in published.items()} == {
        str(d1.id): "key-one",
        str(d2.id): "key-two",
    }


@pytest.mark.asyncio
async def test_each_destination_gets_the_batch_its_own_routes_mapping_produces(
    real_transformer_routes,
):
    d1, d2, send_mock = real_transformer_routes

    await process_observation_event(
        _make_batch_event_dict(observations_count=2, data_provider_id=PROVIDER_ID),
        _batch_attributes(2),
    )

    published = _published_by_destination(send_mock)
    assert {k: v[0]["payload"]["provider_key"] for k, v in published.items()} == {
        str(d1.id): "key-one",
        str(d2.id): "key-two",
    }
    assert all(len(v[0]["payload"]["items"]) == 2 for v in published.values())


@pytest.mark.asyncio
async def test_a_filtered_drop_names_the_route_whose_rule_dropped_it(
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
    mocker.patch("app.core.settings.ROUTING_FILTERS_ENABLED", True)
    mocker.patch(
        "app.services.event_handlers.send_event_to_routing_events_topic", mocker.AsyncMock()
    )
    d1 = route_v2.destinations[0]
    route = _pair_route(route_v2, d1, mapping_default="first")
    route = schemas_v2.Route.parse_obj(
        {
            **json.loads(route.json()),
            "filters": {
                str(d1.id): {
                    "type": "list",
                    "mode": "whitelist",
                    "enabled": True,
                    "by_provider": {PROVIDER_ID: ["another-device"]},
                }
            },
        }
    )
    _serve(mocker, mock_cache, mock_gundi_client_v2, connection_v2, [route], destination_integration_v2)
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with caplog.at_level(logging.INFO):
        await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == []
    assert any(f"route {route.id}" in r.getMessage() for r in caplog.records)


def _serve_default_route(mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2):
    d1, d2, default, _ = _two_routes(route_v2)
    connection = _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [default],
        destination_integration_v2,
        default_route=default,
        destinations=[d1, d2],
    )
    return connection, default


@pytest.mark.asyncio
async def test_with_per_route_delivery_off_a_default_route_that_is_not_found_is_retried(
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
    mocker.patch("app.core.settings.ROUTING_PER_ROUTE_DELIVERY", False)
    _, default = _serve_default_route(
        mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2
    )
    mock_gundi_client_v2.get_route_details.side_effect = RuntimeError("portal timeout")
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with pytest.raises(ReferenceDataError) as excinfo:
        await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert f"Default route '{default.id}'" in str(excinfo.value)
    assert delivery_spies == []


@pytest.mark.asyncio
async def test_with_per_route_delivery_off_a_connection_without_destinations_delivers_nothing(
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
    mocker.patch("app.core.settings.ROUTING_PER_ROUTE_DELIVERY", False)
    connection, _ = _serve_default_route(
        mocker, mock_cache, mock_gundi_client_v2, connection_v2, route_v2, destination_integration_v2
    )
    mock_gundi_client_v2.get_connection_details.return_value = async_return(
        connection.copy(update={"destinations": []})
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == []


@pytest.mark.asyncio
async def test_a_route_the_portal_no_longer_has_is_skipped_and_the_connection_cache_dropped(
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
    """A 404 will not heal on retry, unlike a timeout: the other routes deliver, nothing
    is raised and the cached connection that still lists the route is dropped."""
    d1, d2, healthy, gone = _two_routes(route_v2)
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [gone, healthy],
        destination_integration_v2,
        default_route=healthy,
    )
    served = mock_gundi_client_v2.get_route_details.side_effect

    def route_details(route_id):
        if str(route_id) == str(gone.id):
            raise GundiAPIError(status_code=404, detail="Not found.")
        return served(route_id)

    mock_gundi_client_v2.get_route_details.side_effect = route_details
    mock_cache.delete.return_value = async_return(1)
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    await process_observation_event(raw_observation_v2, raw_observation_v2_attributes)

    assert delivery_spies == [(str(d1.id), "default")]
    mock_cache.delete.assert_called_once_with(f"connection_detail.{PROVIDER_ID}")


@pytest.mark.asyncio
async def test_a_route_that_would_deliver_back_to_its_provider_is_skipped(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
    caplog,
):
    """The return route of a symmetric pair (provider B, destination A) must not send
    A's data back to A if it ever reaches A's routing rules."""
    d1 = route_v2.destinations[0]
    provider_as_destination = d1.copy(update={"id": PROVIDER_ID, "name": "Provider"})
    forward = _pair_route(route_v2, d1, mapping_default="forward")
    back = _pair_route(route_v2, provider_as_destination, mapping_default="back")
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [forward, back],
        destination_integration_v2,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with caplog.at_level(logging.ERROR):
        await process_observation_event(
            raw_observation_v2, raw_observation_v2_attributes
        )

    assert delivery_spies == [(str(d1.id), "forward")]
    assert "back to the provider itself" in caplog.text


@pytest.mark.asyncio
async def test_a_route_that_does_not_list_the_provider_is_logged_as_an_error(
    mocker,
    mock_cache,
    mock_gundi_client_v2,
    connection_v2,
    route_v2,
    destination_integration_v2,
    delivery_spies,
    raw_observation_v2,
    raw_observation_v2_attributes,
    caplog,
):
    d1 = route_v2.destinations[0]
    other = route_v2.data_providers[0].copy(update={"id": str(uuid.uuid4())})
    foreign = _pair_route(route_v2, d1, mapping_default="foreign").copy(
        update={"data_providers": [other]}
    )
    _serve(
        mocker,
        mock_cache,
        mock_gundi_client_v2,
        connection_v2,
        [foreign],
        destination_integration_v2,
    )
    raw_observation_v2["payload"]["data_provider_id"] = PROVIDER_ID

    with caplog.at_level(logging.ERROR):
        await process_observation_event(
            raw_observation_v2, raw_observation_v2_attributes
        )

    assert "does not list it as a provider" in caplog.text


@pytest.mark.asyncio
async def test_route_loads_are_capped_and_a_cancellation_is_not_swallowed(mocker):
    import asyncio

    from app.core import gundi
    from app.services import event_handlers

    running = peak = 0

    async def slow_get_route(*, route_id, data_provider_id=None):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.01)
        running -= 1

    mocker.patch("app.services.event_handlers.get_route", slow_get_route)
    connection = mocker.MagicMock(
        default_route=None,
        routing_rules=[mocker.MagicMock(id=str(uuid.uuid4())) for _ in range(20)],
    )
    await event_handlers._resolve_deliveries(
        connection=connection, data_provider_id=PROVIDER_ID, current_span=mocker.MagicMock()
    )
    assert peak == event_handlers.MAX_CONCURRENT_ROUTE_LOADS

    mocker.patch(
        "app.core.gundi._cache_db",
        mocker.MagicMock(get=mocker.MagicMock(side_effect=asyncio.CancelledError)),
    )
    with pytest.raises(asyncio.CancelledError):
        await gundi.get_route(route_id=str(uuid.uuid4()))
