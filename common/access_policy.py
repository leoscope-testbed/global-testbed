"""Testbed access: who may use LEOScope in a month, what they pay, and the daily fair share.

The pure rules behind the monthly access plan. The website (pricing, the
calendar, the admin calculator) and the orchestrator (who may schedule, which
jobs pause) both import this module, so both sides apply the same rules.
Nothing here touches the network or a database, so every rule is tested
directly, the same arrangement as :mod:`common.bandwidth_policy`.

Nodes
-----
Each node is funded in one of three ways:

* ``leoscope``  -- LEOScope pays its Starlink subscription and runs it;
* ``hosted``    -- LEOScope pays the subscription, a research group hosts it
                   (site, power, upkeep);
* ``volunteer`` -- the host pays its own subscription.

The subscriptions LEOScope pays (``leoscope`` and ``hosted`` nodes) form the
month's *pool cost*. A group that hosts a ``hosted`` or ``volunteer`` node is a
*contributor*: it uses the testbed free and may donate.

Who pays
--------
Every other group pays an equal monthly price to use the testbed in a month
that was offered (announced). Three numbers set the price, each a share of one
reference node's monthly cost:

* the **ceiling**: no group pays more. The supervisor who funds LEOScope pays
  the rest, and only when the equal price would be above it;
* the **floor**: the price never goes below it. The surplus goes to a reserve
  fund that covers future gaps before the funder does;
* the **funder's budget**: the most the funder pays in a month. When a month
  would need more, the least-used pool nodes go to standby until it fits;
  the price never goes above the ceiling to make it fit.

Donations reduce what is left to pay before the price is set, so they lower
the funder's part first and only then the price. The reserve only ever lowers
the funder's part.

The daily fair share
--------------------
A node's day is shared equally between the groups that use it. While the
experiments scheduled on a node fit into its day, nobody is limited. When
they do not, each group keeps up to an equal share of the day (max-min
fairness), and the newest experiments of a group past its share pause for that
day. A node's daily data budget is split equally between the groups using it
that day; a group that has used its part pauses on that node until midnight
UTC. Admins' experiments and those of exempt groups are never paused, and the
time they take comes off the day first.
"""

import calendar
from datetime import datetime, timedelta
from fractions import Fraction
from typing import Dict, Iterable, List, Optional, Tuple

from common import job_events as je

# ---------------------------------------------------------------------------
# vocabulary
# ---------------------------------------------------------------------------
FUNDING_LEOSCOPE = "leoscope"
FUNDING_HOSTED = "hosted"
FUNDING_VOLUNTEER = "volunteer"
FUNDINGS = (FUNDING_LEOSCOPE, FUNDING_HOSTED, FUNDING_VOLUNTEER)
#: Nodes whose subscription LEOScope pays, and so are in the month's pool cost.
POOL_FUNDINGS = (FUNDING_LEOSCOPE, FUNDING_HOSTED)
#: Nodes that make the group hosting them a contributor.
CONTRIBUTOR_FUNDINGS = (FUNDING_HOSTED, FUNDING_VOLUNTEER)

STATUS_EXEMPT = "exempt"            # LEOScope's own team: never pays, never paused
STATUS_CONTRIBUTOR = "contributor"  # hosts a node: free, donations welcome
STATUS_SUBSCRIBER = "subscriber"    # has a paid place for the month
STATUS_OPEN = "open"                # nothing is required that month
STATUS_NONE = "none"                # must subscribe to use the testbed that month

HOLD_NO_ACCESS = "no_access"
HOLD_TIME_SHARE = "time_share"
HOLD_DATA_SHARE = "data_share"
HOLD_REASONS = (HOLD_NO_ACCESS, HOLD_DATA_SHARE, HOLD_TIME_SHARE)

NOTICE_ANNOUNCE = "announce"
NOTICE_REMINDER = "reminder"
NOTICE_CLOSING = "closing"
NOTICE_KINDS = (NOTICE_ANNOUNCE, NOTICE_REMINDER, NOTICE_CLOSING)
#: Notices go out at this hour (UTC) of their day, not at midnight.
NOTICE_HOUR_UTC = 9

DAY_SECONDS = 86400
MAX_TERM_MONTHS = 3
#: How many days ahead a new experiment is checked against the fair share.
#: Later days are checked by the orchestrator's observer as they come close.
FAIR_SHARE_HORIZON_DAYS = 7

SEAT_ACTIVE = "active"        # a paid place for the month
SEAT_CANCELLED = "cancelled"  # cancelled before the month closed, or by an admin
SEAT_WAIVED = "waived"        # the group became a contributor or exempt by the close

# Shared collections, in the one ``leotest`` database. The website owns all of
# them except ``job_holds``, which the orchestrator's observer writes.
SETTINGS_COLLECTION = "access_settings"
SETTINGS_ID = "current"
CYCLES_COLLECTION = "access_cycles"
SEATS_COLLECTION = "access_seats"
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


# ---------------------------------------------------------------------------
# money: integer minor units (pence/cents), exact arithmetic
# ---------------------------------------------------------------------------
def _ceil(value: Fraction) -> int:
    return -((-value.numerator) // value.denominator)


def _round_half_up(value: Fraction) -> int:
    return (2 * value.numerator + value.denominator) // (2 * value.denominator)


def parse_share(value, name: str, maximum: Optional[Fraction] = None) -> Fraction:
    """A share like ``"0.5"`` or ``0.5`` as an exact fraction, at least 0 (and at most ``maximum``)."""
    try:
        share = Fraction(str(value).strip())
    except (ValueError, ZeroDivisionError):
        raise PolicyError("%s must be a number, e.g. 0.5." % name)
    if share < 0:
        raise PolicyError("%s cannot be negative." % name)
    if maximum is not None and share > maximum:
        raise PolicyError("%s can be at most %s." % (name, maximum))
    return share


def price_limits(reference_minor: int, ceiling_share, floor_share, funder_share) -> Dict[str, int]:
    """The ceiling, floor and funder's budget in minor units, from shares of one node's cost."""
    if not isinstance(reference_minor, int) or reference_minor <= 0:
        raise PolicyError("The reference node cost must be more than zero.")
    ceiling_share = parse_share(ceiling_share, "The price ceiling", Fraction(10))
    floor_share = parse_share(floor_share, "The price floor", Fraction(10))
    funder_share = parse_share(funder_share, "The funder's monthly budget", Fraction(1000))
    if floor_share > ceiling_share:
        raise PolicyError("The price floor cannot be above the price ceiling.")
    if ceiling_share <= 0:
        raise PolicyError("The price ceiling must be more than zero.")
    return {
        "ceiling_minor": _round_half_up(reference_minor * ceiling_share),
        "floor_minor": _round_half_up(reference_minor * floor_share),
        "funder_max_minor": _round_half_up(reference_minor * funder_share),
    }


def price_month(cost_minor: int, caps: Dict[str, int], donations_minor: int, reserve_minor: int,
                floor_minor: int, ceiling_minor: int) -> dict:
    """Who pays what towards a month's pool cost.

    :param caps: ``{seat_id: cap}``. A seat never pays more than its cap (the
        ceiling when it was bought), so a later change to the ceiling cannot
        charge anyone more than they agreed to.
    :return: ``price_minor`` (the equal price; ``None`` with no seats),
        ``charges`` per seat, ``paid_minor``, ``reserve_draw_minor``,
        ``funder_minor`` (what the funder pays) and ``surplus_minor`` (what goes
        to the reserve). Always::

            paid + donations + reserve_draw + funder == cost + surplus

        with every amount a whole, non-negative number of minor units.
    """
    for name, value in (("cost", cost_minor), ("donations", donations_minor), ("reserve", reserve_minor),
                        ("floor", floor_minor), ("ceiling", ceiling_minor)):
        if not isinstance(value, int) or value < 0:
            raise ValueError("%s must be a non-negative whole number of minor units" % name)
    if floor_minor > ceiling_minor:
        raise ValueError("floor must not be above ceiling")
    if any(not isinstance(cap, int) or cap < 0 for cap in caps.values()):
        raise ValueError("caps must be non-negative whole numbers of minor units")

    seats = len(caps)
    remaining = cost_minor - donations_minor
    if seats == 0:
        price = None
    elif cost_minor == 0:
        price = 0  # no pool nodes this month: nothing to share
    else:
        price = max(floor_minor, min(ceiling_minor, _ceil(Fraction(remaining, seats))))
    charges = {seat: min(cap, price) for seat, cap in caps.items()} if price is not None else {}
    paid = sum(charges.values())
    gap = remaining - paid
    reserve_draw = min(reserve_minor, gap) if gap > 0 else 0
    funder = gap - reserve_draw if gap > 0 else 0
    surplus = -gap if gap < 0 else 0
    assert paid + donations_minor + reserve_draw + funder == cost_minor + surplus
    return {
        "seats": seats,
        "cost_minor": cost_minor,
        "donations_minor": donations_minor,
        "price_minor": price,
        "charges": charges,
        "paid_minor": paid,
        "reserve_draw_minor": reserve_draw,
        "funder_minor": funder,
        "surplus_minor": surplus,
    }


def plan_month(candidates: List[dict], caps: Dict[str, int], donations_minor: int, reserve_minor: int,
               floor_minor: int, ceiling_minor: int, funder_max_minor: int) -> dict:
    """Which pool nodes stay active in a month, and its prices.

    ``candidates`` are ``{"nodeid", "cost_minor", "usage_seconds"}``. While the
    funder would pay more than ``funder_max_minor``, the least-used node goes
    to standby (ties: the dearer one, then by id). The price never rises above
    the ceiling to keep a node.
    """
    if not isinstance(funder_max_minor, int) or funder_max_minor < 0:
        raise ValueError("funder_max must be a non-negative whole number of minor units")
    kept = sorted(candidates, key=lambda c: c["nodeid"])
    dropped = []
    while True:
        pricing = price_month(sum(int(c["cost_minor"]) for c in kept), caps, donations_minor,
                              reserve_minor, floor_minor, ceiling_minor)
        if pricing["funder_minor"] <= funder_max_minor or not kept:
            break
        victim = min(kept, key=lambda c: (int(c.get("usage_seconds") or 0), -int(c["cost_minor"]), c["nodeid"]))
        kept.remove(victim)
        dropped.append(victim)
    return {"kept": kept, "dropped": dropped, "pricing": pricing}


def single_seat_price(cost_minor: int, donations_minor: int, floor_minor: int, ceiling_minor: int) -> int:
    """The price one group alone would pay: what a late joiner pays in a month nobody else subscribed to."""
    return price_month(cost_minor, {"one": ceiling_minor}, donations_minor, 0, floor_minor,
                       ceiling_minor)["price_minor"]


def prorated(price_minor: int, cycle: str, now: datetime) -> Tuple[int, int, int]:
    """``(charge, days_left, days_in_month)`` for a place bought part-way through ``cycle``.

    Today counts as a day left. Rounded up to a whole minor unit, never above
    the full price.
    """
    start, end = cycle_bounds(cycle)
    days = (end - start).days
    today = datetime(now.year, now.month, now.day)
    left = max(0, min(days, (end - max(today, start)).days))
    return min(price_minor, _ceil(Fraction(price_minor * left, days))), left, days


# ---------------------------------------------------------------------------
# months and the sign-up calendar
# ---------------------------------------------------------------------------
def cycle_of(when: datetime) -> str:
    return "%04d-%02d" % (when.year, when.month)


def parse_cycle(cycle: str) -> Tuple[int, int]:
    text = str(cycle or "")
    try:
        year, month = (int(part) for part in text.split("-"))
    except ValueError:
        raise PolicyError("A month is written YYYY-MM, e.g. 2027-01.")
    if len(text) != 7 or not 1 <= month <= 12 or year < 2000:
        raise PolicyError("A month is written YYYY-MM, e.g. 2027-01.")
    return year, month


def shift_cycle(cycle: str, months: int) -> str:
    year, month = parse_cycle(cycle)
    index = year * 12 + (month - 1) + months
    return "%04d-%02d" % (index // 12, index % 12 + 1)


def cycle_bounds(cycle: str) -> Tuple[datetime, datetime]:
    """``[start, end)`` of a month, naive UTC."""
    year, month = parse_cycle(cycle)
    return datetime(year, month, 1), datetime(year, month, 1) + timedelta(
        days=calendar.monthrange(year, month)[1])


def check_calendar_days(announce_days: int, reminder_days: int, close_days: int) -> None:
    if not all(isinstance(v, int) for v in (announce_days, reminder_days, close_days)):
        raise PolicyError("The sign-up days must be whole numbers.")
    if not 1 <= close_days < reminder_days < announce_days <= 28:
        raise PolicyError("The days before the month must satisfy 1 <= closing < reminder < "
                          "announcement <= 28 (e.g. 14, 7 and 2).")


def cycle_calendar(cycle: str, announce_days: int, reminder_days: int, close_days: int) -> Dict[str, datetime]:
    """When a month is announced, reminded about and closed.

    The window closes at the *end* of the closing day, ``close_days`` before
    the month: with 2, the last day to subscribe for January is 30 December
    and the window closes at 31 December 00:00 UTC. Notices go out at
    ``NOTICE_HOUR_UTC`` on their day.
    """
    check_calendar_days(announce_days, reminder_days, close_days)
    start, end = cycle_bounds(cycle)
    notice = timedelta(hours=NOTICE_HOUR_UTC)
    return {
        "start": start,
        "end": end,
        "announce_at": start - timedelta(days=announce_days) + notice,
        "reminder_at": start - timedelta(days=reminder_days) + notice,
        "closing_at": start - timedelta(days=close_days) + notice,
        "close_at": start - timedelta(days=close_days - 1),
    }


def due_notice(cal: Dict[str, datetime], now: datetime) -> Optional[str]:
    """The notice due now, or ``None``.

    Only the latest due notice is ever sent: each is complete on its own, so a
    server that was down when the announcement was due sends the reminder
    instead of both. Nothing is due once the window has closed.
    """
    if now >= cal["close_at"]:
        return None
    due = None
    for kind in NOTICE_KINDS:
        if now >= cal[kind + "_at"]:
            due = kind
    return due


# ---------------------------------------------------------------------------
# who may use the testbed
# ---------------------------------------------------------------------------
def access_status(group_id: Optional[str], *, required: bool, offered: bool, exempt: Iterable[str],
                  contributors: Iterable[str], subscribed: Iterable[str]) -> str:
    """A group's status for one month.

    :param required: the admins require access (otherwise nobody is limited).
    :param offered: the month was announced. A month nobody was asked to pay
        for never requires anything, so turning access on mid-month, or a
        month that could not be announced in time, never locks anyone out.
    :param subscribed: groups with a place for that month.
    """
    if group_id and group_id in set(exempt):
        return STATUS_EXEMPT
    if group_id and group_id in set(contributors):
        return STATUS_CONTRIBUTOR
    if group_id and group_id in set(subscribed):
        return STATUS_SUBSCRIBER
    if not required or not offered:
        return STATUS_OPEN
    return STATUS_NONE


def may_use(status: str) -> bool:
    return status != STATUS_NONE


def month_label(cycle: str) -> str:
    year, month = parse_cycle(cycle)
    return "%s %d" % (calendar.month_name[month], year)


def no_access_message(cycle: str, group_id: Optional[str]) -> str:
    """What a user is told when their group may not use the testbed in ``cycle``."""
    if not group_id:
        return ("You are not in a research group with LEOScope access for %s. Ask a supervisor "
                "to invite you to their group." % month_label(cycle))
    return ("Your research group has no LEOScope access for %s. LEOScope shares the cost of its "
            "nodes between the groups that use them: your group's supervisor can subscribe for "
            "1 to 3 months on the Access plan page, and experiments run again as soon as they do."
            % month_label(cycle))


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
