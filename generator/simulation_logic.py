# generator/simulation_logic.py

import random
import math
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Any, List, Tuple, Optional

import yaml


@dataclass
class Zone:
    zone_id: str
    weight: float
    centre_lat: Optional[float]
    centre_lon: Optional[float]


class SimulationEngine:
    """
    Shared realism + edge-case engine.
    Handles:
      - zone skew
      - time multipliers (lunch/dinner/weekend)
      - lateness
      - duplicates
      - missing steps
      - impossible durations
      - cancellation
      - courier offline mid-delivery
      - geo jitter
    """

    def __init__(self, config_path: str):
        with open(config_path, "r", encoding="utf-8") as f:
            self.cfg = yaml.safe_load(f)

        self.rng = random.Random()

        # ---- simulation config ----
        sim = self.cfg.get("simulation", {})
        self.lunch_mult = float(sim.get("lunch_peak_multiplier", 2.5))
        self.dinner_mult = float(sim.get("dinner_peak_multiplier", 3.0))
        self.weekend_mult = float(sim.get("weekend_multiplier", 1.4))

        # ---- edge cases ----
        ec = self.cfg.get("edge_cases", {})
        self.p_late = float(ec.get("late_event_probability", 0.05))
        self.max_late = int(ec.get("max_late_seconds", 120))
        self.p_dup = float(ec.get("duplicate_probability", 0.02))
        self.p_missing = float(ec.get("missing_step_probability", 0.02))
        self.p_impossible = float(ec.get("impossible_duration_probability", 0.01))
        self.p_offline_mid = float(ec.get("courier_offline_mid_delivery_probability", 0.01))
        self.p_cancel = float(ec.get("cancel_probability", 0.06))

        # ---- zones ----
        zones_cfg = self.cfg.get("zones", {})
        weights = zones_cfg.get("zone_weights", {})
        centres = zones_cfg.get("zone_centres", {})

        self.zones: List[Zone] = []
        for zid, w in weights.items():
            centre = centres.get(zid)
            lat = centre[0] if centre else None
            lon = centre[1] if centre else None
            self.zones.append(Zone(zid, float(w), lat, lon))

        if not self.zones:
            self.zones.append(Zone("zone_1", 1.0, None, None))

    # ------------------------------------------------------------------
    # Demand realism
    # ------------------------------------------------------------------

    def choose_zone(self) -> Zone:
        ids = [z.zone_id for z in self.zones]
        weights = [z.weight for z in self.zones]
        zid = self.rng.choices(ids, weights=weights, k=1)[0]
        return next(z for z in self.zones if z.zone_id == zid)

    def get_time_multiplier(self, dt: datetime) -> float:
        hour = dt.hour
        weekday = dt.weekday()

        mult = 1.0

        if 12 <= hour < 14:
            mult *= self.lunch_mult

        if 19 <= hour < 22:
            mult *= self.dinner_mult

        if weekday >= 5:
            mult *= self.weekend_mult

        return mult

    # ------------------------------------------------------------------
    # Edge case decisions
    # ------------------------------------------------------------------

    def should_cancel(self) -> bool:
        return self.rng.random() < self.p_cancel

    def should_skip(self) -> bool:
        return self.rng.random() < self.p_missing

    def should_go_offline(self) -> bool:
        return self.rng.random() < self.p_offline_mid

    def maybe_late(self, event: Dict[str, Any]) -> Dict[str, Any]:
        if self.rng.random() < self.p_late:
            lag_ms = self.rng.randint(1, self.max_late) * 1000
            event = dict(event)
            event["ingest_time"] += lag_ms
        return event

    def maybe_duplicate(self, event: Dict[str, Any]) -> List[Dict[str, Any]]:
        if self.rng.random() < self.p_dup:
            return [event, dict(event)]
        return [event]

    def maybe_impossible(self, event: Dict[str, Any]) -> Dict[str, Any]:
        if self.rng.random() < self.p_impossible:
            shift = self.rng.choice([-1, 1]) * self.rng.randint(3600, 7200) * 1000
            event = dict(event)
            event["event_time"] += shift
        return event

    # ------------------------------------------------------------------
    # Geo jitter
    # ------------------------------------------------------------------

    def jitter(self, zone: Zone, meters: float = 400.0) -> Tuple[Optional[float], Optional[float]]:
        if zone.centre_lat is None or zone.centre_lon is None:
            return None, None

        lat = zone.centre_lat
        lon = zone.centre_lon

        dlat = (self.rng.uniform(-1, 1) * meters) / 111000
        dlon = (self.rng.uniform(-1, 1) * meters) / (
            111000 * max(0.2, math.cos(math.radians(lat)))
        )

        return lat + dlat, lon + dlon
