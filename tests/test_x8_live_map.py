"""An idle X8 is asked for its live map data, which carries names and rotation."""

import struct
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from custom_components.robovac_mqtt.api import tuya_mqtt as tm
from custom_components.robovac_mqtt.api.cloud import EufyLoginError

from .test_tuya_mqtt import _mmi_frame
from .test_unread_map_edits import make_robot_fixture  # noqa: F401

_MOD = "custom_components.robovac_mqtt.coordinator"
# Rooms 0 and 1; room 0 carries no id field.
_NAMES = b"\x07\x12\x05Attic" + b"\x08\x08\x01\x12\x04Barn"


async def stream_for(robot, *, subscribed=True):
    """Start the robot's live stream with a fake broker connection."""
    robot.hass.loop.call_soon_threadsafe = lambda func, *args: func(*args)
    robot.eufy_login.sendCloudCommand = AsyncMock()
    thing = robot.eufy_login.tuya_thing_client
    thing.sid, thing.login, thing.add_session_listener = "sid", AsyncMock(), MagicMock()
    with (
        patch(f"{_MOD}.build_connect_params", return_value=SimpleNamespace(sub_topic="t")),
        patch.object(tm.TuyaMobileMQTT, "start"),
        patch(f"{_MOD}.async_track_time_interval", return_value=MagicMock()),
    ):
        await robot.async_start_legacy_pose_stream()
    stream = robot._tuya_mqtt
    stream.connack_rc, stream.subscribed = 0, subscribed
    return stream


def push(stream, channel, body):
    stream._handle_message(None, None, SimpleNamespace(payload=_mmi_frame(channel, body)))


def logged(caplog):
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith("map test: ")]


@pytest.mark.asyncio
async def test_an_idle_robot_is_asked_once_its_map_is_loaded(make_robot):
    robot = make_robot("T2261")
    await stream_for(robot)
    await robot._async_legacy_map_keepalive()
    robot.eufy_login.sendCloudCommand.assert_not_called()

    assert await robot.async_ensure_legacy_map()
    for _ in range(10):
        await robot._async_legacy_map_keepalive()
    assert robot.eufy_login.sendCloudCommand.await_count == 3
    device, command = robot.eufy_login.sendCloudCommand.await_args.args
    assert device == "dev1" and list(command) == ["121"]


@pytest.mark.asyncio
async def test_other_models_are_not_asked(make_robot, caplog):
    robot = make_robot("T2266")
    stream = await stream_for(robot)
    await robot.async_ensure_legacy_map()
    caplog.clear()
    await robot._async_legacy_map_keepalive()
    push(stream, tm.MMI_ROOM_NAME, _NAMES)
    robot.eufy_login.sendCloudCommand.assert_not_called()
    assert not logged(caplog)


@pytest.mark.asyncio
async def test_an_unsubscribed_stream_is_reported_and_not_asked(make_robot, caplog):
    robot = make_robot("T2261")
    await stream_for(robot, subscribed=False)
    await robot.async_ensure_legacy_map()
    await robot._async_legacy_map_keepalive()
    robot.eufy_login.sendCloudCommand.assert_not_called()
    assert "map test: live stream connect code 0, subscribed False, 0 messages, 0 names" in (
        logged(caplog)
    )


@pytest.mark.asyncio
async def test_live_names_reach_the_rooms_and_the_log_holds_none(make_robot, caplog):
    robot = make_robot("T2261")
    stream = await stream_for(robot)
    await robot.async_ensure_legacy_map()
    for _ in range(2):
        push(stream, tm.MMI_ROOM_NAME, _NAMES)
        push(stream, tm.MMI_ROTATION, b"\x03\x08\xc3\x18")
        push(stream, tm.MMI_ROOM_NAME, b"")
    stream._handle_message(None, None, SimpleNamespace(payload=b"dev1-Attic"))

    assert [(room["id"], room["name"]) for room in robot.data.rooms] == [(0, "Attic"), (1, "Barn")]
    live = [line for line in logged(caplog) if "map test: live" in line]
    assert live == [
        "map test: live channel 0x6a, 17 bytes, names for rooms [0, 1]",
        "map test: live channel 0x74, 4 bytes, map turned by -1570 mrad",
        "map test: live channel 0x6a, 0 bytes, names for rooms []",
        "map test: live message of unknown form, 10 bytes",
    ]


@pytest.mark.asyncio
async def test_a_live_map_that_matches_the_file_is_not_fetched_again(make_robot, caplog):
    robot = make_robot("T2261")
    stream = await stream_for(robot)
    await robot.async_ensure_legacy_map()
    robot._spawn = MagicMock()
    robot._param_refetch_ts = -1e9
    push(stream, tm.MMI_PARAM, struct.pack("<6I", 40, 40, 64, 128, 0, 0))
    robot._spawn.assert_not_called()
    push(stream, tm.MMI_PARAM, struct.pack("<6I", 40, 40, 74, 128, 0, 0))
    robot._spawn.assert_called_once()
    robot._spawn.call_args.args[0].close()
    assert "map test: live map differs from the file: size False, origin True" in logged(caplog)


@pytest.mark.asyncio
async def test_every_dead_end_is_named_without_the_device_id(make_robot, caplog):
    robot = make_robot("T2261")
    await stream_for(robot)
    await robot.async_ensure_legacy_map()
    robot.eufy_login.sendCloudCommand.side_effect = EufyLoginError("to dev1: refused")
    await robot._async_legacy_map_keepalive()
    robot.tuya_schema = {"5": {}}
    await robot._async_legacy_map_keepalive()
    robot.eufy_login.tuya_client = None
    await robot._async_legacy_map_keepalive()

    stuck = make_robot("T2261")
    with patch(f"{_MOD}.build_connect_params", return_value=None), patch(
        f"{_MOD}.async_track_time_interval"
    ):
        await stuck.async_start_legacy_pose_stream()
    stuck.eufy_login.tuya_thing_client = None
    await stuck.async_start_legacy_pose_stream()

    text = "\n".join(logged(caplog))
    for line in (
        "asking for live map data failed: EufyLoginError",
        "this robot has no request for live map data",
        "not asked for, no cloud client",
        "the live stream did not start",
        "no live stream, the Tuya login is missing",
    ):
        assert line in text
    assert "dev1" not in text


@pytest.mark.asyncio
@pytest.mark.parametrize(("code", "asked"), [(1, 1), (128, 0)], ids=["granted", "refused"])
async def test_a_refused_subscription_is_not_called_subscribed(make_robot, code, asked):
    robot = make_robot("T2261")
    stream = await stream_for(robot, subscribed=False)
    await robot.async_ensure_legacy_map()
    stream._handle_subscribe(None, None, 1, [ReasonCode(PacketTypes.SUBACK, identifier=code)])
    await robot._async_legacy_map_keepalive()
    assert stream.subscribed is bool(asked)
    assert robot.eufy_login.sendCloudCommand.await_count == asked


@pytest.mark.asyncio
async def test_rooms_without_a_name_are_not_logged_as_named(make_robot, caplog):
    robot = make_robot("T2261")
    stream = await stream_for(robot)
    await robot.async_ensure_legacy_map()
    push(stream, tm.MMI_ROOM_NAME, b"\x02\x12\x00" + b"\x08\x08\x01\x12\x04Barn")
    await robot._async_legacy_map_keepalive()
    assert "map test: live channel 0x6a, 12 bytes, names for rooms [1]" in logged(caplog)
    assert any(line.endswith("1 messages, 1 names") for line in logged(caplog))
    assert [room["name"] for room in robot.data.rooms] == ["Room 0", "Barn"]
