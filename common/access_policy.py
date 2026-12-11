"""Testbed access: node funding, the daily fair share, and pausing experiments.

The pure rules both the website and the orchestrator apply. Who may use the
testbed at all (research access, contributors, the research wallet) is
:mod:`common.research_access`. Nothing here touches the network or a
database, so every rule is tested directly, the same arrangement as
:mod:`common.bandwidth_policy`.

Nodes
-----
Each node is funded in one of three ways (the website's label in brackets):

* ``leoscope``  -- (LEOScope Funded) LEOScope pays its Starlink subscription
                   and runs it;
* ``hosted``    -- (Standby/Paid) LEOScope pays the subscription, a research
                   group hosts it (site, power, upkeep). Admins switch it
                   between standby and paid by hand;
* ``volunteer`` -- (Volunteer) the host pays its own subscription.

A group that hosts a ``hosted`` or ``volunteer`` node is a *contributor*: it
uses the testbed without buying research access.

The daily fair share
--------------------
A node's day is shared equally between the groups that use it. While the
experiments scheduled on a node fit into its day, nobody is limited. When
they do not, each group keeps up to an equal share of the day (max-min
fairness), and the newest experiments of a group past its share pause for that
day. A node's daily data budget is split equally between the groups using it
that day; a group that has used its part pauses on that node until midnight
UTC. Admins' experiments and those of exempt groups are never paused, and the
time they take comes off the day first. Paid research access never lifts these
limits.
"""

import calendar
from datetime import datetime, timedelta
from fractions import Fraction
from typing import Dict, List, Optional, Tuple

from common import job_events as je

# ---------------------------------------------------------------------------
# vocabulary
# ---------------------------------------------------------------------------
FUNDING_LEOSCOPE = "leoscope"
FUNDING_HOSTED = "hosted"
FUNDING_VOLUNTEER = "volunteer"
FUNDINGS = (FUNDING_LEOSCOPE, FUNDING_HOSTED, FUNDING_VOLUNTEER)
#: Nodes whose subscription LEOScope pays.
POOL_FUNDINGS = (FUNDING_LEOSCOPE, FUNDING_HOSTED)
#: Nodes that make the group hosting them a contributor.
CONTRIBUTOR_FUNDINGS = (FUNDING_HOSTED, FUNDING_VOLUNTEER)

HOLD_NO_ACCESS = "no_access"
HOLD_TIME_SHARE = "time_share"
HOLD_DATA_SHARE = "data_share"
HOLD_REASONS = (HOLD_NO_ACCESS, HOLD_DATA_SHARE, HOLD_TIME_SHARE)

DAY_SECONDS = 86400
#: How many days ahead a new experiment is checked against the fair share.
#: Later days are checked by the orchestrator's observer as they come close.
FAIR_SHARE_HORIZON_DAYS = 7

#: Experiments paused for a day, written by the orchestrator's observer.
HOLDS_COLLECTION = "job_holds"
#: How long after a pause is lifted an occurrence that did not run is still put
#: down to the pause (the node syncs its jobs every few seconds).
HOLD_RELEASE_SLACK_SECS = 60


class PolicyError(ValueError):
    """Settings an admin cannot have meant."""


def group_key(group_id: Optional[str], userid: Optional[str]) -> str:
    """Who an experiment counts against: its group, or its owner when they have none."""
    if group_id:
        return str(group_id)
    return "user:%s" % str(userid or "").strip().lower()


def cycle_of(when: datetime) -> str:
    """``YYYY-MM`` of ``when``: pauses for no access are told about once a month."""
    return "%04d-%02d" % (when.year, when.month)


def month_label(cycle: str) -> str:
    year, month = (int(part) for part in str(cycle).split("-"))
    return "%s %d" % (calendar.month_name[month], year)


def hold_covers(periods: List[dict], when: datetime, slack_secs: int = HOLD_RELEASE_SLACK_SECS) -> bool:
    """Whether a pause with these ``[{"from", "to"}]`` periods explains an occurrence at ``when`` not running.

    An open period (``to`` is ``None``) runs on. A node may take a few
    seconds to sync after a pause is lifted, so ``slack_secs`` past its end
    still count.
    """
    for period in periods or []:
        start, end = period.get("from"), period.get("to")
        if start is None or when < start:
            continue
        if end is None or when < end + timedelta(seconds=slack_secs):
            return True
    return False


# ---------------------------------------------------------------------------
# experiments as the fair share sees them
# ---------------------------------------------------------------------------
def cron_string(schedule) -> str:
    """A job document's ``schedule`` (a dict of fields, or already a string) as a cron string."""
    if isinstance(schedule, str):
        return schedule
    schedule = schedule or {}
    return "%s %s %s %s %s" % (schedule.get("minute", "*"), schedule.get("hour", "*"),
                               schedule.get("day_of_month", "*"), schedule.get("month", "*"),
                               schedule.get("day_of_week", "*"))


def job_spec(doc: dict, exempt: bool = False) -> dict:
    """The parts of a stored job (``jobs`` collection) the fair share needs."""
    return {
        "jobid": doc.get("id") or doc.get("jobid"),
        "nodeid": doc.get("nodeid"),
        "userid": doc.get("userid"),
        "group_id": doc.get("group_id") or None,
        "key": group_key(doc.get("group_id"), doc.get("userid")),
        "type": str(doc.get("type") or "").lower(),
        "cron": cron_string(doc.get("schedule")) if str(doc.get("type") or "").lower() == "cron" else "",
        "start_date": doc.get("start_date"),
        "end_date": doc.get("end_date"),
        "length_secs": max(0, int(doc.get("length_secs") or 0)),
        "created_at": doc.get("created_at"),
        "exempt": bool(exempt),
    }


def occurrences(spec: dict, lower_excl: datetime, upper_incl: datetime, zone: str = "UTC",
                limit: int = 5000) -> List[datetime]:
    """Fire times of a job in ``(lower_excl, upper_incl]``, naive UTC. Unreadable schedules have none."""
    try:
        if spec["type"] == "cron":
            return je.cron_occurrences(spec["cron"], spec["start_date"], spec["end_date"],
                                       lower_excl, upper_incl, zone_name=zone or "UTC", limit=limit)
        if spec["type"] == "atq":
            return je.atq_occurrences(spec["start_date"], lower_excl, upper_incl)
    except (KeyError, TypeError, ValueError, OverflowError):
        return []
    return []


def next_occurrence(spec: dict, now: datetime, zone: str = "UTC", horizon_days: int = 400) -> Optional[datetime]:
    """The job's first fire time after ``now``, or ``None`` within ``horizon_days``."""
    found = occurrences(spec, now, now + timedelta(days=horizon_days), zone, limit=1)
    return found[0] if found else None


def day_of(when: datetime) -> str:
    return when.strftime("%Y-%m-%d")


def day_start(day: str) -> datetime:
    return datetime.strptime(day, "%Y-%m-%d")


def day_seconds(spec: dict, day: str, now: Optional[datetime] = None, zone: str = "UTC") -> Tuple[int, int]:
    """``(total, still_to_come)``: the experiment time a job takes on ``day`` (UTC).

    An occurrence counts on the day it fires. ``still_to_come`` counts only
    the occurrences after ``now``: pausing the job can give those back, not
    the ones that already ran.
    """
    start = day_start(day)
    fires = occurrences(spec, start - timedelta(microseconds=1), start + timedelta(seconds=DAY_SECONDS - 1), zone)
    total = len(fires) * spec["length_secs"]
    later = sum(1 for fire in fires if now is None or fire > now) * spec["length_secs"]
    return total, later


def max_min_allocation(capacity, demands: Dict[str, int]) -> Dict[str, Fraction]:
    """Max-min fair shares of ``capacity``.

    Everyone gets their demand while all demands fit. Otherwise the groups
    asking least are served in full, and the rest share what is left equally.
    """
    allocation: Dict[str, Fraction] = {}
    remaining = Fraction(max(0, capacity))
    ordered = sorted(demands, key=lambda key: (demands[key], key))
    for index, key in enumerate(ordered):
        fair = remaining / (len(ordered) - index)
        if demands[key] <= fair:
            allocation[key] = Fraction(demands[key])
            remaining -= demands[key]
        else:
            for rest in ordered[index:]:
                allocation[rest] = fair
            break
    return allocation


def _newest_first(specs: List[dict]) -> List[dict]:
    def created(spec):
        value = spec.get("created_at")
        try:
            return je.parse_utc(value) if value else datetime.min
        except (TypeError, ValueError, OverflowError):
            return datetime.min
    return sorted(specs, key=lambda spec: (created(spec), spec["jobid"]), reverse=True)


def format_duration(seconds) -> str:
    seconds = int(seconds)
    hours, minutes = seconds // 3600, seconds % 3600 // 60
    if hours and minutes:
        return "%dh %02dm" % (hours, minutes)
    if hours:
        return "%dh" % hours
    return "%dm" % minutes if minutes else "%ds" % seconds


def node_day_holds(nodeid: str, specs: List[dict], day: str, now: datetime, *, zone: str = "UTC",
                   capacity_secs: int = DAY_SECONDS, data_budget_bytes: Optional[int] = None,
                   usage_bytes: Optional[Dict[str, int]] = None, time_share: bool = True,
                   data_share: bool = True) -> Tuple[Dict[str, Tuple[str, str]], Dict[str, dict]]:
    """Which experiments on one node pause on ``day``, and each group's share.

    :param specs: :func:`job_spec` of the node's experiments that may run that
        day (those already paused for another reason left out).
    :param usage_bytes: data each group moved on the node that day so far,
        exempt groups and admins left out.
    :return: ``({jobid: (reason, detail)}, {key: summary})``. A group's
        summary has its scheduled time, its time share (``None`` while the
        node has room), the data it moved and its data share.
    """
    usage_bytes = {key: int(value) for key, value in (usage_bytes or {}).items() if int(value or 0) > 0}
    holds: Dict[str, Tuple[str, str]] = {}
    seconds = {spec["jobid"]: day_seconds(spec, day, now, zone) for spec in specs}
    demand: Dict[str, int] = {}
    exempt_demand = 0
    for spec in specs:
        total = seconds[spec["jobid"]][0]
        if spec["exempt"]:
            exempt_demand += total
        elif total:
            demand[spec["key"]] = demand.get(spec["key"], 0) + total

    active = sorted(set(demand) | set(usage_bytes))
    summary = {key: {"demand_secs": demand.get(key, 0), "allocation_secs": None,
                     "used_bytes": usage_bytes.get(key, 0), "data_share_bytes": None} for key in active}

    # Data: an equal part of the day's budget for each group using the node today.
    data_held = set()
    if data_share and data_budget_bytes and active:
        part = data_budget_bytes // len(active)
        for key in active:
            summary[key]["data_share_bytes"] = part
            used = usage_bytes.get(key, 0)
            if used < part:
                continue
            data_held.add(key)
            detail = ("your group has moved %s on node %s today, its equal part of the node's daily "
                      "data budget (%s shared by %d group%s). It runs again after midnight UTC."
                      % (_bytes(used), nodeid, _bytes(data_budget_bytes), len(active),
                         "" if len(active) == 1 else "s"))
            for spec in specs:
                if spec["key"] == key and not spec["exempt"]:
                    holds[spec["jobid"]] = (HOLD_DATA_SHARE, detail)

    # Time: max-min shares of what the exempt experiments leave of the day.
    if time_share:
        sharing = {key: value for key, value in demand.items() if key not in data_held}
        allocation = max_min_allocation(capacity_secs - exempt_demand, sharing)
        constrained = sum(sharing.values()) > capacity_secs - exempt_demand
        for key, share in allocation.items():
            if constrained:
                summary[key]["allocation_secs"] = int(share)
            if sharing[key] <= share:
                continue
            excess = sharing[key] - share
            detail = ("node %s is fully booked on %s, so each group using it keeps an equal share of "
                      "the day. Your group's share is %s and it scheduled %s, so some of its "
                      "experiments pause that day, the newest first."
                      % (nodeid, day, format_duration(share), format_duration(sharing[key])))
            mine = [s for s in specs if s["key"] == key and not s["exempt"]]
            paused = []
            for spec in _newest_first(mine):
                if excess <= 0:
                    break
                later = seconds[spec["jobid"]][1]
                if later <= 0:
                    continue  # already ran today; pausing it gives nothing back
                holds[spec["jobid"]] = (HOLD_TIME_SHARE, detail)
                paused.append(spec)
                excess -= later
            # A whole experiment pauses at a time, which can overshoot the share:
            # any paused one that fits back in runs after all, oldest first.
            room = -excess if excess < 0 else 0
            for spec in reversed(paused):
                later = seconds[spec["jobid"]][1]
                if later <= room:
                    del holds[spec["jobid"]]
                    room -= later
    return holds, summary


def schedule_refusal(new_spec: dict, others: List[dict], days: List[str], now: datetime, *,
                     zone: str = "UTC", capacity_secs: int = DAY_SECONDS,
                     held: Optional[set] = None) -> Optional[str]:
    """Why a new experiment would take its group past its share of a node's day, or ``None``.

    Checked for each of ``days``, against the node's other experiments that
    are not paused that day (``held`` is a set of ``(jobid, day)``). A group
    is only refused when the node is fully booked that day and the new
    experiment takes it past an equal share; with room to spare, anything fits.
    """
    if new_spec["exempt"]:
        return None
    held = held or set()
    for day in days:
        mine = day_seconds(new_spec, day, None, zone)[0]
        if mine == 0:
            continue
        demand: Dict[str, int] = {}
        exempt_demand = 0
        for spec in others:
            if (spec["jobid"], day) in held:
                continue
            total = day_seconds(spec, day, None, zone)[0]
            if spec["exempt"]:
                exempt_demand += total
            elif total:
                demand[spec["key"]] = demand.get(spec["key"], 0) + total
        key = new_spec["key"]
        demand[key] = demand.get(key, 0) + mine
        allocation = max_min_allocation(capacity_secs - exempt_demand, demand)
        if demand[key] > allocation[key]:
            already = demand[key] - mine
            return ("node %s is fully booked on %s: %d groups share it, so each keeps an equal share "
                    "of %s. Your group already has %s scheduled there that day and this experiment "
                    "adds %s. Shorten it, run it less often, or pick another day or node."
                    % (new_spec["nodeid"], day, len(demand), format_duration(allocation[key]),
                       format_duration(already), format_duration(mine)))
    return None


def _bytes(value) -> str:
    value = float(value or 0)
    for unit, scale in (("TB", 1e12), ("GB", 1e9), ("MB", 1e6), ("kB", 1e3)):
        if value >= scale:
            return "%.3g %s" % (value / scale, unit)
    return "%d B" % int(value)
