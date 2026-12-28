"""Turning a legacy map keeps every layer on the same spot."""

import random

import pytest

from custom_components.robovac_mqtt.api.map_geometry import build_map_static
from custom_components.robovac_mqtt.api.map_rotation import (
    device_size,
    from_device,
    rotate_map_data,
    rotation_degrees,
    to_device,
)
from custom_components.robovac_mqtt.api.map_stream import (
    _pixel_plane,
    map_data_from_tuya_map,
)
from custom_components.robovac_mqtt.api.tuya_map import TuyaMap, TuyaMapRoom

W, H = 7, 5


@pytest.fixture(name="grid_map")
def grid_map_fixture():
    rng = random.Random(1)
    return map_data_from_tuya_map(
        TuyaMap(
            map_id=1, width=W, height=H, origin_x=-20, origin_y=30,
            rooms=[TuyaMapRoom(0), TuyaMapRoom(1)],
            grid=bytes(rng.choice((0, 4, 255, 249)) for _ in range(W * H)),
            forbidden_zones=[(20, -30, 40, -30, 40, -10, 20, -10)],
            virtual_walls=[(20, -30, 80, 20)],
            dock_pose=(10, 20, 0),
        )
    )


@pytest.mark.parametrize(
    ("mrad", "degrees"),
    [(0, 0), (1570, 90), (3140, 180), (4710, 270), (-1570, 270), (6280, 0), (1500, 90)],
)
def test_angle_is_a_quarter_turn(mrad, degrees):
    assert rotation_degrees(mrad) == degrees


@pytest.mark.parametrize("degrees", [0, 90, 180, 270])
def test_cells_rooms_and_dock_turn_together(grid_map, degrees):
    turned = rotate_map_data(grid_map, degrees)
    assert device_size(turned) == (W, H)
    assert (turned.width, turned.height) == ((H, W) if degrees % 180 else (W, H))
    before = _pixel_plane(grid_map.raw_pixels, W * H)
    after = _pixel_plane(turned.raw_pixels, W * H)
    for row in range(H):
        for col in range(W):
            new_col, new_row = from_device(turned, (col, row))
            assert to_device(turned, (new_col, new_row)) == (col, row)
            at = new_row * turned.width + new_col
            assert after[at] == before[row * W + col]
            assert turned.room_pixels[at] == grid_map.room_pixels[row * W + col]
    assert turned.dock_pixel == from_device(turned, grid_map.dock_pixel)
    assert rotate_map_data(turned, 0) == grid_map


def test_a_quarter_turn_is_clockwise_in_the_picture(grid_map):
    """The picture's top-left cell goes to its top right."""
    turned = rotate_map_data(grid_map, 90)
    assert from_device(turned, (0, H - 1)) == (turned.width - 1, turned.height - 1)
    # A border point: the picture's top-left corner becomes the top-right corner.
    assert from_device(turned, (0, H - 1), edge=True) == (turned.width, turned.height - 1)


def test_zone_covers_the_same_cells_after_a_turn(grid_map):
    def covered(md):
        zone = md.forbidden_zones[0]
        cols = [(x - md.origin_x) / 5 for x, _ in zone]
        tops = [md.height - 1 - (y - md.origin_y) / 5 for _, y in zone]
        return {
            (col, md.height - 1 - top)
            for top in range(md.height) for col in range(md.width)
            if min(cols) <= col < max(cols) and min(tops) <= top < max(tops)
        }

    cells = covered(grid_map)
    assert cells
    for degrees in (90, 180, 270):
        turned = rotate_map_data(grid_map, degrees)
        assert covered(turned) == {from_device(turned, cell) for cell in cells}


def test_the_card_gets_the_turned_grid(grid_map):
    payload = build_map_static(rotate_map_data(grid_map, 270), revision=1)
    assert (payload["width"], payload["height"]) == (H, W)
