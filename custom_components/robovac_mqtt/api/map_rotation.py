"""Turn a legacy map to the orientation the robot stores for it.

The robot keeps the angle apart from the grid, and the eufy app turns the finished
picture clockwise by it. Here the grid itself is turned, so images, room lookup and
drawn zones share one frame. Device coordinates pass through ``from_device`` and
``to_device``.
"""

from __future__ import annotations

import math
from dataclasses import replace

from .map_stream import MapData, _pixel_plane

Point = tuple[float, float]


def rotation_degrees(theta_mrad: int) -> int:
    """The stored angle as the nearest quarter turn clockwise: 0, 90, 180 or 270."""
    return round(math.degrees(theta_mrad / 1000) / 90) * 90 % 360


def device_size(md: MapData) -> tuple[int, int]:
    """Width and height of the grid as the device stores it."""
    return (md.height, md.width) if md.rotation % 180 else (md.width, md.height)


def _turn(point: Point, width: int, height: int, degrees: int, edge: int) -> Point:
    """Turn a stored ``(col, row)`` of a ``width`` x ``height`` grid clockwise.

    Rows count from the bottom of the picture. ``edge`` is 1 for outlines, whose
    points lie on cell borders, and 0 for points that name a cell.
    """
    col, row = point
    for _ in range(degrees % 360 // 90):
        col, row = row + edge, width - 1 - col
        width, height = height, width
    return col, row


def from_device(md: MapData, point: Point, *, edge: bool = False) -> Point:
    """A cell of the unturned grid as a cell of ``md``."""
    return _turn(point, *device_size(md), md.rotation, int(edge))


def to_device(md: MapData, point: Point, *, edge: bool = False) -> Point:
    """A cell of ``md`` as a cell of the unturned grid."""
    return _turn(point, md.width, md.height, 360 - md.rotation, int(edge))


def _turn_plane(plane: bytes, width: int, degrees: int) -> bytes:
    """Turn a one-byte-per-cell plane clockwise."""
    for _ in range(degrees % 360 // 90):
        height = len(plane) // width
        plane = b"".join(plane[col::width] for col in range(width - 1, -1, -1))
        width = height
    return plane


def _pack_2bpp(plane: bytes) -> bytes:
    """Pack cells of 0-3 into the four-per-byte form of ``MapData.raw_pixels``."""
    plane += bytes(-len(plane) % 4)
    packed = 0
    for slot in range(4):
        packed |= int.from_bytes(plane[slot::4], "big") << (2 * slot)
    return packed.to_bytes(len(plane) // 4, "big")


def rotate_map_data(md: MapData, rotation: int) -> MapData:
    """``md`` turned to ``rotation`` degrees clockwise from the device's own grid.

    For legacy maps, whose room mask has the size and origin of the grid.
    """
    degrees = (rotation - md.rotation) % 360
    if not degrees:
        return md
    width, height = md.width, md.height
    res = md.resolution or 5

    def cell(point: Point, edge: int) -> Point:
        return _turn(point, width, height, degrees, edge)

    def world(point: Point) -> Point:
        col, row = cell(
            ((point[0] - md.origin_x) / res, (point[1] - md.origin_y) / res), 1
        )
        return md.origin_x + col * res, md.origin_y + row * res

    swap = degrees % 180 != 0
    return replace(
        md,
        rotation=rotation % 360,
        raw_pixels=_pack_2bpp(
            _turn_plane(_pixel_plane(md.raw_pixels, width * height), width, degrees)
        ),
        room_pixels=(
            _turn_plane(md.room_pixels, md.room_outline_width, degrees)
            if md.room_pixels and md.room_outline_width else md.room_pixels
        ),
        width=height if swap else width,
        height=width if swap else height,
        room_outline_width=md.room_outline_height if swap else md.room_outline_width,
        room_outline_height=md.room_outline_width if swap else md.room_outline_height,
        dock_pixel=cell(md.dock_pixel, 0) if md.dock_pixel is not None else None,
        room_polygons={
            rid: [cell(point, 1) for point in poly]
            for rid, poly in md.room_polygons.items()
        },
        virtual_walls=[(world(a), world(b)) for a, b in md.virtual_walls],
        forbidden_zones=[[world(p) for p in zone] for zone in md.forbidden_zones],
        ban_mop_zones=[[world(p) for p in zone] for zone in md.ban_mop_zones],
    )
