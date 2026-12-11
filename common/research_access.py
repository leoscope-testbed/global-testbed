"""Research access: who may use LEOScope, and the prepaid research wallet.

The pure rules shared by the website (which sells access and keeps the
wallets) and the orchestrator (which refuses and pauses experiments). Nothing
here touches the network or a database, so every rule is tested directly.

Who may use the testbed
-----------------------
While an admin requires research access (``access_required``), an experiment
may run when its owner:

* is an admin, or runs it on a node they own;
* is in an *exempt* group (LEOScope's own team);
* is a *contributor*: their group hosts a ``hosted`` or ``volunteer`` node, or
  they own one themselves. A contribution an admin suspends or ends still
  counts for ``contributor_grace_days`` after; a node being offline never
  changes anything;
* has *paid access*: their group's wallet, or their own, has an access window
  covering the day;
* is covered by the *transition*: their account existed before access was
  first required, and the transition date has not passed.

With ``access_required`` off, nobody is limited.

Wallets
-------
A wallet belongs to a research group (``group:<group_id>``, run by its
supervisor, covering every current member) or to one user
(``user:<email>``). It holds *credits*: whole days of access, bought in
packages (1, 3, 6, 12 months by default) or granted by an admin. Credits are
days, not money, so a later price change never touches what was bought.

Activating ``n`` days of credit starts access straight away, or extends it:

* access already running: it ends ``n`` days later than it did;
* otherwise it starts now and ends at 00:00 UTC ``n`` days after tonight's
  midnight. The rest of today is free, so access always ends at a midnight,
  which is when the observer's per-day pauses change.

Every change to a wallet is an entry in its ledger, numbered 1, 2, 3, ... The
entry records the wallet's state after it; the wallet document is a copy of
the latest entry's state. Entries are never changed: a correction is a new
entry.
"""

from datetime import datetime, timedelta
from fractions import Fraction
from typing import Dict, Iterable, List, Optional, Tuple

# ---------------------------------------------------------------------------
# collections (all in the shared ``leotest`` database; the website writes them)
# ---------------------------------------------------------------------------
SETTINGS_COLLECTION = "access_settings"
#: The research access settings document. ``current`` is the old monthly
#: plan's, kept untouched for history and rollback.
SETTINGS_ID = "research"
LEGACY_SETTINGS_ID = "current"
WALLETS_COLLECTION = "access_wallets"
LEDGER_COLLECTION = "access_ledger"
ORDERS_COLLECTION = "access_orders"

# ---------------------------------------------------------------------------
# vocabulary
# ---------------------------------------------------------------------------
SOURCE_ADMIN = "admin"
SOURCE_OWNER = "node_owner"
SOURCE_OPEN = "open"                # access is not required
SOURCE_EXEMPT = "exempt"
SOURCE_CONTRIBUTOR = "contributor"
SOURCE_GROUP = "group_access"       # the group's wallet
SOURCE_PERSONAL = "personal_access"  # the user's own wallet
SOURCE_TRANSITION = "transition"
SOURCE_NONE = "none"

CONTRIBUTION_ACTIVE = "active"
CONTRIBUTION_SUSPENDED = "suspended"
CONTRIBUTION_ENDED = "ended"
CONTRIBUTION_STATES = (CONTRIBUTION_ACTIVE, CONTRIBUTION_SUSPENDED, CONTRIBUTION_ENDED)

# Ledger entry kinds. ``credits`` is the change to the credit balance;
# ``access_days`` the days added to (or taken off) the access window.
KIND_PURCHASE = "purchase"            # +credits, from a verified payment for an order
KIND_GRANT_CREDITS = "grant_credits"  # +credits, by an admin (no payment)
KIND_ACTIVATE = "activate"            # -credits, +access
KIND_GRANT_ACCESS = "grant_access"    # +access, by an admin or a migration (no credits used)
KIND_REFUND = "refund"                # -credits, money returned for an order
KIND_REMOVE_CREDITS = "remove_credits"  # -credits, an admin's correction
KIND_REVOKE_ACCESS = "revoke_access"  # -access (future whole days only), an admin's correction
KINDS = (KIND_PURCHASE, KIND_GRANT_CREDITS, KIND_ACTIVATE, KIND_GRANT_ACCESS, KIND_REFUND,
         KIND_REMOVE_CREDITS, KIND_REVOKE_ACCESS)

MAX_DAYS = 3660            # no single operation moves more than ~10 years
DAY = timedelta(days=1)

DEFAULT_PACKAGES = (
    {"package_id": "1m", "label": "1 month", "days": 30},
    {"package_id": "3m", "label": "3 months", "days": 90},
    {"package_id": "6m", "label": "6 months", "days": 180},
    {"package_id": "12m", "label": "12 months", "days": 365},
)
DEFAULT_CONTRIBUTOR_GRACE_DAYS = 30
DEFAULT_REMINDER_DAYS = (7, 1)


class AccessError(ValueError):
    """An operation the rules do not allow. ``status`` is the HTTP status it maps to."""

    def __init__(self, message: str, status: int = 422):
        super().__init__(message)
        self.status = status


# ---------------------------------------------------------------------------
# holders
# ---------------------------------------------------------------------------
def normalise_userid(userid) -> str:
    return str(userid or "").strip().lower()


def group_wallet_id(group_id: str) -> str:
    if not group_id:
        raise AccessError("A group wallet needs a group.")
    return "group:%s" % group_id


def user_wallet_id(userid: str) -> str:
    userid = normalise_userid(userid)
    if not userid:
        raise AccessError("A personal wallet needs a user.")
    return "user:%s" % userid


def wallet_holder(wallet_id: str) -> Tuple[str, str]:
    """``("group" | "user", id)`` of a wallet id."""
    kind, _, ident = str(wallet_id or "").partition(":")
    if kind not in ("group", "user") or not ident:
        raise AccessError("Unknown wallet.", 404)
    return kind, ident


# ---------------------------------------------------------------------------
# time
# ---------------------------------------------------------------------------
def naive_utc(when: datetime) -> datetime:
    if when.tzinfo is not None:
        from datetime import timezone
        when = when.astimezone(timezone.utc).replace(tzinfo=None)
    return when


def midnight_after(when: datetime) -> datetime:
    """The next 00:00 UTC strictly after ``when``'s day began (tonight's midnight)."""
    when = naive_utc(when)
    return datetime(when.year, when.month, when.day) + DAY


def day_bounds(day: str) -> Tuple[datetime, datetime]:
    start = datetime.strptime(day, "%Y-%m-%d")
    return start, start + DAY


def check_days(days, what: str = "The number of days") -> int:
    if isinstance(days, bool) or not isinstance(days, int):
        raise AccessError("%s must be a whole number." % what)
    if not 1 <= days <= MAX_DAYS:
        raise AccessError("%s must be between 1 and %d." % (what, MAX_DAYS))
    return days


# ---------------------------------------------------------------------------
# wallet state and the effect of each entry
# ---------------------------------------------------------------------------
def empty_state() -> dict:
    return {"seq": 0, "credit_days": 0, "access_from": None, "access_until": None}


def access_active(state: dict, now: datetime) -> bool:
    until = state.get("access_until")
    return until is not None and until > now


def remaining_access_days(state: dict, now: datetime) -> int:
    """Whole days of access left after tonight's midnight (what can still be revoked)."""
    until = state.get("access_until")
    if until is None or until <= now:
        return 0
    return max(0, (until - midnight_after(now)).days)


def apply_entry(state: dict, kind: str, days: int, now: datetime) -> dict:
    """The wallet's state after an entry of ``kind`` moving ``days``. Raises ``AccessError``.

    ``days`` is always positive; the kind says which way it moves.
    """
    if kind not in KINDS:
        raise AccessError("Unknown operation %r." % kind)
    check_days(days)
    now = naive_utc(now)
    after = {"seq": state["seq"] + 1, "credit_days": int(state["credit_days"]),
             "access_from": state.get("access_from"), "access_until": state.get("access_until")}

    if kind in (KIND_PURCHASE, KIND_GRANT_CREDITS):
        after["credit_days"] += days
    elif kind in (KIND_ACTIVATE, KIND_REFUND, KIND_REMOVE_CREDITS):
        if days > after["credit_days"]:
            raise AccessError("Only %d day(s) of credit are available." % after["credit_days"], 409)
        after["credit_days"] -= days

    if kind in (KIND_ACTIVATE, KIND_GRANT_ACCESS):
        if access_active(state, now):
            after["access_until"] = state["access_until"] + days * DAY
        else:
            after["access_from"] = now
            after["access_until"] = midnight_after(now) + days * DAY
    elif kind == KIND_REVOKE_ACCESS:
        left = remaining_access_days(state, now)
        if days > left:
            raise AccessError("Only %d whole day(s) of access are left to take off." % left, 409)
        after["access_until"] = state["access_until"] - days * DAY

    assert after["credit_days"] >= 0
    return after


def state_of(doc: Optional[dict]) -> dict:
    """The state fields of a wallet document or ledger entry's ``state``."""
    if not doc:
        return empty_state()
    return {"seq": int(doc.get("seq") or 0), "credit_days": int(doc.get("credit_days") or 0),
            "access_from": doc.get("access_from"), "access_until": doc.get("access_until")}


def effective_state(wallet_doc: Optional[dict], later_entries: Iterable[dict]) -> dict:
    """A wallet's current state: its document, rolled forward over ledger entries it has not caught up with.

    The ledger is the record. A process that stopped between writing an entry
    and copying its state to the wallet leaves the wallet one entry behind;
    readers use the newest entry's state instead.
    """
    state = state_of(wallet_doc)
    for entry in sorted(later_entries, key=lambda e: int(e.get("seq") or 0)):
        if int(entry.get("seq") or 0) > state["seq"]:
            state = state_of(entry.get("state"))
    return state


# ---------------------------------------------------------------------------
# settings
# ---------------------------------------------------------------------------
def clean_package(raw: dict, currency_ok=None) -> dict:
    package_id = str(raw.get("package_id") or "").strip()
    if not package_id or len(package_id) > 32 or not all(c.isalnum() or c in "-_" for c in package_id):
        raise AccessError("Each package needs a short id (letters, digits, - and _).")
    label = str(raw.get("label") or "").strip()
    if not label or len(label) > 60:
        raise AccessError("Each package needs a name of up to 60 characters.")
    days = raw.get("days")
    try:
        days = int(days)
    except (TypeError, ValueError):
        raise AccessError("Package %s: the days must be a whole number." % label)
    check_days(days, "Package %s: the days" % label)
    price = raw.get("price_minor")
    if price in ("", None):
        price = None
    else:
        if isinstance(price, bool) or not isinstance(price, int) or price <= 0:
            raise AccessError("Package %s: the price must be more than zero, or empty until it is set." % label)
    return {"package_id": package_id, "label": label, "days": days, "price_minor": price,
            "active": bool(raw.get("active", True))}


def clean_packages(packages: List[dict]) -> List[dict]:
    if not isinstance(packages, list) or not packages:
        raise AccessError("Keep at least one package.")
    if len(packages) > 12:
        raise AccessError("At most 12 packages.")
    cleaned = [clean_package(p) for p in packages]
    ids = [p["package_id"] for p in cleaned]
    if len(set(ids)) != len(ids):
        raise AccessError("Package ids must be different.")
    return cleaned


def default_packages() -> List[dict]:
    return [dict(p, price_minor=None, active=True) for p in DEFAULT_PACKAGES]


def purchasable(package: dict) -> bool:
    return bool(package.get("active")) and isinstance(package.get("price_minor"), int) \
        and package["price_minor"] > 0


# ---------------------------------------------------------------------------
# contributors
# ---------------------------------------------------------------------------
def contribution_counts(record: dict, now: datetime, grace_days: int) -> bool:
    """Whether a node's contribution still makes its host a contributor.

    Active contributions count. One an admin suspended or ended counts for
    ``grace_days`` after that, so a short suspension never cuts anyone off.
    Whether the node is online is not looked at: outages never revoke anything.
    """
    status = record.get("contribution_status") or CONTRIBUTION_ACTIVE
    if status == CONTRIBUTION_ACTIVE:
        return True
    since = record.get("contribution_status_at")
    if not isinstance(since, datetime):
        return False
    return naive_utc(now) < naive_utc(since) + timedelta(days=max(0, int(grace_days or 0)))


# ---------------------------------------------------------------------------
# the decision
# ---------------------------------------------------------------------------
class AccessFacts:
    """Everything the decision needs, read once per pass.

    :param windows: ``{wallet_id: (access_from, access_until)}`` of wallets
        with access.
    :param legacy_users: lower-cased ids of accounts covered by the transition.
    :param memberships: ``{userid: group_id}``, current memberships.
    """

    def __init__(self, *, required: bool, admins: Iterable[str] = (), exempt_groups: Iterable[str] = (),
                 contributor_groups: Iterable[str] = (), contributor_users: Iterable[str] = (),
                 windows: Optional[Dict[str, tuple]] = None, legacy_users: Iterable[str] = (),
                 transition_until: Optional[datetime] = None, memberships: Optional[Dict[str, str]] = None):
        self.required = bool(required)
        self.admins = {normalise_userid(u) for u in admins}
        self.exempt_groups = set(exempt_groups)
        self.contributor_groups = set(contributor_groups)
        self.contributor_users = {normalise_userid(u) for u in contributor_users}
        self.windows = dict(windows or {})
        self.legacy_users = {normalise_userid(u) for u in legacy_users}
        self.transition_until = transition_until
        self.memberships = {normalise_userid(k): v for k, v in (memberships or {}).items()}
        self.credits: Dict[str, int] = {}

    def group_of(self, userid) -> Optional[str]:
        return self.memberships.get(normalise_userid(userid))

    def decide(self, userid, start: datetime, end: Optional[datetime] = None,
               node_owner: Optional[str] = None) -> str:
        """The source of ``userid``'s access over ``[start, end)``, or ``SOURCE_NONE``.

        ``end`` defaults to just after ``start`` (one moment). A paid window
        counts if it overlaps the interval at all; the observer asks per day.
        """
        user = normalise_userid(userid)
        end = end or start + timedelta(seconds=1)
        if user and user in self.admins:
            return SOURCE_ADMIN
        if node_owner and user and normalise_userid(node_owner) == user:
            return SOURCE_OWNER
        if not self.required:
            return SOURCE_OPEN
        group_id = self.group_of(user)
        if group_id and group_id in self.exempt_groups:
            return SOURCE_EXEMPT
        if (group_id and group_id in self.contributor_groups) or user in self.contributor_users:
            return SOURCE_CONTRIBUTOR
        if group_id and _overlaps(self.windows.get(group_wallet_id(group_id)), start, end):
            return SOURCE_GROUP
        if user and _overlaps(self.windows.get(user_wallet_id(user)), start, end):
            return SOURCE_PERSONAL
        if user in self.legacy_users and self.transition_until is not None and start < self.transition_until:
            return SOURCE_TRANSITION
        return SOURCE_NONE


def build_facts(settings: dict, now: datetime, *, admins: Iterable[str], memberships: Dict[str, str],
                exempt_groups: Iterable[str], node_records: Iterable[dict], node_owners: Dict[str, Optional[str]],
                wallets: Iterable[dict], recent_entries: Iterable[dict],
                users: Iterable[dict] = ()) -> AccessFacts:
    """:class:`AccessFacts` from what is stored. Both the website and the orchestrator use this.

    :param settings: ``access_required``, ``contributor_grace_days``,
        ``required_since`` and ``transition_until``.
    :param node_records: ``node_service`` documents (funding, host group,
        contribution status).
    :param node_owners: ``{nodeid: owner}`` of every node that exists.
    :param wallets: wallet documents; ``recent_entries`` ledger entries
        (``wallet_id``, ``seq``, ``state``) that may be newer than them.
    :param users: ``{"id", "created_at"}`` of accounts, for the transition.
    """
    from common.access_policy import CONTRIBUTOR_FUNDINGS  # local: access_policy imports job_events

    contributor_groups, contributor_users = set(), set()
    for record in node_records:
        nodeid = record.get("nodeid")
        if record.get("funding") not in CONTRIBUTOR_FUNDINGS or nodeid not in node_owners:
            continue  # only hosted and volunteer nodes that still exist
        if not contribution_counts(record, now, settings.get("contributor_grace_days",
                                                             DEFAULT_CONTRIBUTOR_GRACE_DAYS)):
            continue
        if record.get("contributor_group_id"):
            contributor_groups.add(record["contributor_group_id"])
        if node_owners.get(nodeid):
            contributor_users.add(node_owners[nodeid])

    by_wallet: Dict[str, dict] = {doc["wallet_id"]: doc for doc in wallets if doc.get("wallet_id")}
    later: Dict[str, List[dict]] = {}
    for entry in recent_entries:
        later.setdefault(entry["wallet_id"], []).append(entry)
    windows, credits = {}, {}
    for wallet_id in set(by_wallet) | set(later):
        state = effective_state(by_wallet.get(wallet_id), later.get(wallet_id, []))
        if state["access_until"] is not None:
            windows[wallet_id] = (state["access_from"], state["access_until"])
        credits[wallet_id] = state["credit_days"]

    transition_until = settings.get("transition_until")
    since = settings.get("required_since")
    legacy = set()
    if isinstance(transition_until, datetime) and isinstance(since, datetime) and transition_until > now:
        legacy = {user["id"] for user in users if user.get("id") and is_legacy_account(user, since)}
    facts = AccessFacts(required=bool(settings.get("access_required")), admins=admins,
                        exempt_groups=exempt_groups, contributor_groups=contributor_groups,
                        contributor_users=contributor_users, windows=windows, legacy_users=legacy,
                        transition_until=transition_until if legacy else None, memberships=memberships)
    facts.credits = credits
    return facts


def is_legacy_account(user: dict, required_since: datetime) -> bool:
    """Whether an account existed before research access was first required (no date: an old account)."""
    created = user.get("created_at")
    if not isinstance(created, datetime):
        return True
    return naive_utc(created) < naive_utc(required_since)


def has_credits(facts: AccessFacts, userid) -> bool:
    credits = getattr(facts, "credits", {}) or {}
    user = normalise_userid(userid)
    group_id = facts.group_of(user)
    return bool(user and credits.get(user_wallet_id(user))) or \
        bool(group_id and credits.get(group_wallet_id(group_id)))


def _overlaps(window, start: datetime, end: datetime) -> bool:
    if not window:
        return False
    w_from, w_until = window
    if w_until is None:
        return False
    return (w_from is None or w_from < end) and w_until > start


def no_access_message(group_id: Optional[str], has_credits: bool = False) -> str:
    """What a user is told when they may not use the testbed."""
    if has_credits:
        return ("Your research access is not active. You have unused access credits: activate them on "
                "the Research access page and your experiments run again straight away.")
    if group_id:
        return ("Your research group has no active LEOScope research access. Your supervisor can buy or "
                "activate access on the Research access page; groups that host a node use LEOScope free. "
                "Your experiments are kept and run again as soon as access is active.")
    return ("You have no active LEOScope research access. Buy or activate access on the Research access "
            "page, or ask a supervisor to invite you to their group. Your experiments are kept and run "
            "again as soon as access is active.")


# ---------------------------------------------------------------------------
# finance: prepaid obligations and earned revenue
# ---------------------------------------------------------------------------
def finance_position(entries: Iterable[dict], states: Dict[str, dict], now: datetime) -> Dict[str, dict]:
    """Money taken and what is still owed in access, per currency, from the ledgers.

    Each purchase is a *lot*: its days and what was paid for them. Credits are
    used first-in, first-out; refunds take days and money back from their own
    order's lot; an admin's credit removal takes the newest days first.
    Activated days are delivered one per day, at 00:00 UTC, in the order they
    were activated; days an admin revokes come off the end.

    :param entries: every ledger entry, any order (sorted here by wallet and seq).
    :param states: ``{wallet_id: current state}``.
    :return: ``{currency: {received_minor, refunded_minor, unredeemed_minor,
        undelivered_minor, prepaid_minor, earned_minor, written_off_minor}}``,
        where (to within rounding)
        ``received - refunded == unredeemed + undelivered + earned + written_off``.

        * ``prepaid`` (``unredeemed + undelivered``) is owed in access: credits
          not yet activated, and activated days still to come. It is not
          available revenue.
        * ``earned`` is the value of access days already delivered.
        * ``written_off`` is the value of days an admin removed without paying
          it back (negative when a refund paid back more than the days' value).
    """
    totals: Dict[str, Dict[str, Fraction]] = {}

    def bucket(currency):
        return totals.setdefault(currency, {k: Fraction(0) for k in
                                            ("received", "refunded", "removed", "activated_value")})

    by_wallet: Dict[str, List[dict]] = {}
    for entry in entries:
        by_wallet.setdefault(entry["wallet_id"], []).append(entry)

    unredeemed: Dict[str, Fraction] = {}
    undelivered: Dict[str, Fraction] = {}
    for wallet_id, wallet_entries in by_wallet.items():
        wallet_entries.sort(key=lambda e: int(e["seq"]))
        lots: List[list] = []        # [days, value, currency, order_id], unredeemed credits, oldest first
        activated: List[list] = []   # [days, value, currency], activated days, in order
        for entry in wallet_entries:
            kind, days = entry["kind"], int(entry["days"])
            if kind == KIND_PURCHASE:
                currency = entry.get("currency") or ""
                value = Fraction(int(entry.get("amount_minor") or 0))
                bucket(currency)["received"] += value
                lots.append([days, value, currency, entry.get("order_id")])
            elif kind == KIND_GRANT_CREDITS:
                lots.append([days, Fraction(0), None, None])
            elif kind == KIND_ACTIVATE:
                for piece in _take(lots, days, oldest_first=True):
                    activated.append(piece[:3])
            elif kind == KIND_GRANT_ACCESS:
                activated.append([days, Fraction(0), None])
            elif kind == KIND_REFUND:
                # The order's own days first; if some were already used, the newest others.
                order_lots = [lot for lot in lots if lot[3] == entry.get("order_id")]
                taken = _take(order_lots, days, oldest_first=True)
                lots[:] = [lot for lot in lots if lot[0] > 0]
                short = days - sum(piece[0] for piece in taken)
                if short > 0:
                    taken += _take(lots, short, oldest_first=False)
                currency = entry.get("currency") or ""
                refunded = Fraction(int(entry.get("amount_minor") or 0))
                bucket(currency)["refunded"] += refunded
                # The days' value not paid back is written off; money paid back
                # beyond their value is a negative write-off.
                for piece in taken:
                    if piece[2]:
                        bucket(piece[2])["removed"] += piece[1]
                bucket(currency)["removed"] -= refunded
            elif kind == KIND_REMOVE_CREDITS:
                for piece in _take(lots, days, oldest_first=False):
                    if piece[2]:
                        bucket(piece[2])["removed"] += piece[1]
            elif kind == KIND_REVOKE_ACCESS:
                for piece in _take(activated, days, oldest_first=False):
                    if piece[2]:
                        bucket(piece[2])["removed"] += piece[1]
        for days, value, currency, _ in lots:
            if currency:
                unredeemed[currency] = unredeemed.get(currency, Fraction(0)) + value
        total_activated = sum(piece[0] for piece in activated)
        remaining = remaining_access_days(states.get(wallet_id) or empty_state(), naive_utc(now))
        delivered = max(0, total_activated - remaining)
        for piece in _take([list(p) for p in activated], total_activated - delivered, oldest_first=False):
            if piece[2]:
                undelivered[piece[2]] = undelivered.get(piece[2], Fraction(0)) + piece[1]
        for piece in activated:
            if piece[2]:
                bucket(piece[2])["activated_value"] += piece[1]

    result = {}
    for currency in set(totals) | set(unredeemed) | set(undelivered):
        t = bucket(currency)
        un = unredeemed.get(currency, Fraction(0))
        und = undelivered.get(currency, Fraction(0))
        earned = t["activated_value"] - und
        result[currency] = {
            "received_minor": _round(t["received"]),
            "refunded_minor": _round(t["refunded"]),
            "unredeemed_minor": _round(un),
            "undelivered_minor": _round(und),
            "earned_minor": _round(earned),
            "written_off_minor": _round(t["removed"]),
        }
        result[currency]["prepaid_minor"] = result[currency]["unredeemed_minor"] + result[currency]["undelivered_minor"]
    return result


def _take(pieces: List[list], days: int, oldest_first: bool) -> List[list]:
    """Take ``days`` out of ``pieces`` (``[days, value, ...]``), in place. Returns what was taken."""
    taken = []
    order = range(len(pieces)) if oldest_first else range(len(pieces) - 1, -1, -1)
    for index in order:
        if days <= 0:
            break
        piece = pieces[index]
        if piece[0] <= 0:
            continue
        use = min(days, piece[0])
        value = piece[1] * Fraction(use, piece[0])
        taken.append([use, value] + piece[2:])
        piece[0] -= use
        piece[1] -= value
        days -= use
    pieces[:] = [p for p in pieces if p[0] > 0]
    return taken


def _round(value: Fraction) -> int:
    return int((2 * value.numerator + value.denominator) // (2 * value.denominator))
