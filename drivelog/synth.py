"""Synthetic segments in the exact comma2k19 on-disk format.

Used by the tests and for a first end-to-end run before any real data is
downloaded. Sensors deliberately run at different rates with a small clock
offset, like the real ones, so alignment code has something real to handle.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np

from .layout import PROCESSED


def _save(path: Path, arr: np.ndarray) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:  # comma2k19 stores .npy data in extension-less files
        np.save(f, arr)


def _signal(seg_dir: Path, name: str, t: np.ndarray, value: np.ndarray) -> None:
    base = seg_dir / PROCESSED / name
    _save(base / "t", t)
    _save(base / "value", value)


def make_segment(seg_dir: Path, seed: int, t0: float = 0.0, highway: bool = True) -> None:
    rng = np.random.default_rng(seed)
    dur = 60.0
    # CAN speed ~ 100 Hz, steering ~ 80 Hz offset by 3 ms, IMU ~ 100 Hz, radar ~ 20 Hz
    t_speed = t0 + np.arange(0, dur, 0.01)
    t_steer = t0 + 0.003 + np.arange(0, dur, 0.0125)
    t_imu = t0 + 0.001 + np.arange(0, dur, 0.01)
    t_radar = t0 + np.arange(0, dur, 0.05)

    base = 29.0 if highway else 12.0  # m/s; 29 m/s ~ 65 mph
    speed = base + 1.5 * np.sin(t_speed / 9.0)
    # Fixed script per segment, so tests know what to expect:
    #   ~8 s lane change (left then right steering lobes), 20-28 s tailgating (radar),
    #   33-36 s hard brake, 42 s cut-in (radar), 52 s swerve (short steering spike).
    brake_at = t0 + rng.uniform(33, 36)  # one hard-brake event per segment
    # brake at 6 m/s^2 for 8 m/s, hold, then accelerate back at 1.5 m/s^2
    speed -= np.interp(t_speed, [brake_at, brake_at + 8 / 6, brake_at + 4, brake_at + 4 + 8 / 1.5], [0, 8, 8, 0])
    true_speed = speed.copy()  # the IMU sees the true motion, CAN adds quantisation-like noise
    speed = speed + rng.normal(0, 0.05, t_speed.size)
    steer = 1.5 * np.sin(t_steer / 5.0) + rng.normal(0, 0.2, t_steer.size)
    lane_change = t0 + rng.uniform(7, 9)
    lobe = lambda c, w: np.exp(-((t_steer - c) ** 2) / (2 * w ** 2))
    steer += 4.0 * (lobe(lane_change - 1.2, 0.5) - lobe(lane_change + 1.2, 0.5))  # left, then back right
    steer += 12.0 * lobe(t0 + 52.0, 0.15)  # swerve: a fast 12 deg jab, ~0.5 s long

    _signal(seg_dir, "CAN/speed", t_speed, speed.reshape(-1, 1))
    _signal(seg_dir, "CAN/steering_angle", t_steer, steer)
    wheels = np.repeat(np.interp(t_speed, t_speed, speed)[:, None], 4, axis=1) + rng.normal(0, 0.03, (t_speed.size, 4))
    _signal(seg_dir, "CAN/wheel_speed", t_speed, wheels)
    # highway routes look like the Toyota (tracks 0x210..), the others like the Honda (0x430..)
    _signal(seg_dir, "CAN/radar", *_radar(rng, t_radar, t0, addr_offset=0 if highway else 0x430 - 0x210))
    # IMU frame as on the real devices: x forward, y right, z down (gravity reads -9.81 on z);
    # gyro z is the yaw rate about the down axis, so a left turn (positive steering) is negative.
    t_mid = np.interp(t_imu, t_speed, true_speed)
    accel = np.stack([np.gradient(t_mid, t_imu) + rng.normal(0, 0.05, t_imu.size),
                      rng.normal(0, 0.3, t_imu.size), -9.81 + rng.normal(0, 0.05, t_imu.size)], axis=1)
    _signal(seg_dir, "IMU/accelerometer", t_imu, accel)
    gyro = rng.normal(0, 0.01, (t_imu.size, 3))
    gyro[:, 2] -= np.deg2rad(np.interp(t_imu, t_steer, steer)) * t_mid / 40.0  # crude bicycle model
    _signal(seg_dir, "IMU/gyro", t_imu, gyro)


def _radar(rng, t_scan: np.ndarray, t0: float, addr_offset: int = 0):
    """Real comma2k19 radar layout: one row per track per 20 Hz scan, 7 columns
    [dRel m, yRel m, vRel m/s, aRel (NaN), yvRel (NaN), track address, new_track].
    Tracks of one scan arrive spread over ~10 ms.
      528: lead car in our lane. 40 m, closes to 18 m by t0+22 and holds it to t0+28
           (tailgating: ~0.6 s headway at highway speed), then drops back to 45 m.
      533: next-lane car (yRel 3.6 m) at 26 m that moves into our lane over t0+41..42.5
           (a cut-in: the lead switches from 528 at 45 m to 533 at 26 m, ~0.9 s headway) and leaves at t0+50.
      529, 531: adjacent-lane traffic."""
    rows_t, rows_v = [], []
    lead = np.interp(t_scan - t0, [0, 20, 22, 28, 32, 60], [40, 40, 18, 18, 45, 45])
    cut_y = np.interp(t_scan - t0, [0, 41, 42.5, 50, 51.5, 60], [3.6, 3.6, 0.0, 0.0, 3.6, 3.6])
    lead_v = np.gradient(lead, t_scan)
    for i, ts in enumerate(t_scan):
        tracks = [(528, lead[i], rng.normal(0, 0.2), lead_v[i]),
                  (529, 60 + 5 * np.sin(ts / 7), 3.6 + rng.normal(0, 0.2), 0.0),
                  (533, 26.0, cut_y[i] + rng.normal(0, 0.1), 0.0),
                  (531, 25 + 3 * np.cos(ts / 5), -3.6 + rng.normal(0, 0.2), 0.0)]
        jitter = np.sort(rng.choice([0, 0, 0.0028, 0.0083], len(tracks)))
        for (addr, d, y, vr), j in zip(tracks, jitter):
            rows_t.append(ts + j)
            rows_v.append([d, y, vr, np.nan, np.nan, addr + addr_offset, 0.0])
    return np.array(rows_t), np.array(rows_v)


def make_dataset(out: Path, routes: int = 2, segments_per_route: int = 3, chunk: str = "Chunk_1", seed: int = 0) -> list[Path]:
    out = Path(out)
    made = []
    for r in range(routes):
        dongle = f"{seed + r:016x}"
        route_dir = out / chunk / f"{dongle}|2018-{r % 12 + 1:02d}-15--08-00-00"
        for s in range(segments_per_route):
            seg_dir = route_dir / str(s)
            make_segment(seg_dir, seed=seed * 1000 + r * 100 + s, t0=1000.0 + 60.0 * s, highway=(r % 2 == 0))
            (seg_dir / "video.hevc").write_bytes(b"\0" * 1024)  # stand-in for the big file we skip
            made.append(seg_dir)
    return made
