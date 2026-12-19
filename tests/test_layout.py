from drivelog.layout import discover_segments, iter_signals, parse_route_dir


def test_parse_route_dir():
    assert parse_route_dir("b0c9d2329ad1606b|2018-07-27--06-03-57") == ("b0c9d2329ad1606b", "2018-07-27--06-03-57")


def test_discovers_segments_and_signals(raw):
    segs = discover_segments(raw)
    assert len(segs) == 4
    assert all(s.chunk == "Chunk_1" for s in segs)
    assert "|" in segs[0].route_id and "|" not in segs[0].file_key
    names = {sig.name for sig in iter_signals(segs[0])}
    assert {"CAN/speed", "CAN/steering_angle", "CAN/wheel_speed", "IMU/accelerometer"} <= names


def test_new_signal_is_discovered_not_ignored(raw):
    import numpy as np
    from drivelog.synth import _signal
    seg = discover_segments(raw)[0]
    _signal(seg.path, "CAN/brand_new_thing", np.arange(5.0), np.ones(5))
    assert "CAN/brand_new_thing" in {s.name for s in iter_signals(seg)}
