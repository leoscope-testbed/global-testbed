"""Pauses the experiments that may not run today or tomorrow, and lifts the pauses that no longer apply.

Runs inside the orchestrator, beside the reconciler, once a minute. For today
and tomorrow (UTC) it works out which experiments are paused and why:

* ``no_access``  -- the group has no access to the testbed that month (the
                    admins require it, the month was announced, and the group
                    neither hosts a node nor subscribed);
* ``data_share`` -- the group has used its equal part of the node's daily data
                    budget (today only: tomorrow starts afresh);
* ``time_share`` -- the node's day is fully booked and the group scheduled
                    more than an equal share of it.

The rules are :mod:`common.access_policy`. Each pause is a ``job_holds``
record for one experiment and one day. The orchestrator leaves a paused
experiment out of the job list it hands the node, but only while the
experiment's *next* fire time falls on a paused day, so a pause starts after
the last run of the day before and ends exactly at midnight. The website emails
people about new pauses.

Admins' experiments, and those of exempt groups, are never paused. A node's
owner may always use their own node, whatever their group's access.
"""

import logging
import threading
from datetime import datetime, timedelta

from common import access_policy as ap
from common import config as cfg

log = logging.getLogger(__name__)


class AccessObserver:
    def __init__(self, db, interval_secs=None, clock=None):
        self.db = db
        self.interval_secs = cfg.ACCESS_OBSERVER_INTERVAL_SECS if interval_secs is None else interval_secs
        self._clock = clock or datetime.utcnow
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        log.info("[access] observer starting: interval=%ds", self.interval_secs)
        self._thread = threading.Thread(target=self._loop, name="access-observer", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception:
                log.exception("[access] observer pass failed; will retry")
            self._stop.wait(self.interval_secs)

    # ------------------------------------------------------------------
    def run_once(self):
        """One pass. Returns ``{(jobid, day): reason}`` of the pauses now in force for today and tomorrow."""
        now = self._clock()
        today = ap.day_of(now)
        days = [today, ap.day_of(now + timedelta(days=1))]
        self.db.close_past_holds(today, now)

        settings = self.db.get_access_settings()
        wanted = {}
        if settings['access_required'] or settings['fair_share_enabled']:
            wanted = self._wanted(now, days, settings)

        for day in days:
            existing = self.db.holds_on_day(day)
            for (jobid, held_day), (reason, detail, spec) in wanted.items():
                if held_day == day:
                    self.db.put_hold(existing.get(jobid), jobid, day, reason, detail, spec, now)
            for jobid, hold in existing.items():
                if hold.get('released_at') is None and (jobid, day) not in wanted:
                    self.db.release_hold(hold, now)
        if wanted:
            log.info("[access] %d experiment-day(s) paused", len(wanted))
        return {key: value[0] for key, value in wanted.items()}

    def _wanted(self, now, days, settings):
        admins = self.db.admin_userids()
        nodes = self.db.node_access_profiles()
        docs = self.db.list_jobs_for_access()
        groups_by_cycle = {}
        wanted = {}

        for day in days:
            cycle = ap.cycle_of(ap.day_start(day))
            if cycle not in groups_by_cycle:
                groups_by_cycle[cycle] = (self.db.access_groups(cycle), self.db.access_month_offered(cycle))
            (exempt_groups, contributors, subscribed), offered = groups_by_cycle[cycle]

            specs = []
            for doc in docs:
                exempt = (str(doc.get('userid') or '').strip().lower() in admins
                          or (doc.get('group_id') or None) in exempt_groups)
                spec = ap.job_spec(doc, exempt=exempt)
                zone = (nodes.get(spec['nodeid']) or {}).get('timezone') or 'UTC'
                if ap.day_seconds(spec, day, None, zone)[0] > 0:
                    specs.append(spec)

            if settings['access_required']:
                for spec in specs:
                    if spec['exempt'] or self._owns(nodes, spec):
                        continue
                    status = ap.access_status(spec['group_id'], required=True, offered=offered,
                                              exempt=exempt_groups, contributors=contributors,
                                              subscribed=subscribed)
                    if not ap.may_use(status):
                        wanted[(spec['jobid'], day)] = (ap.HOLD_NO_ACCESS,
                                                        ap.no_access_message(cycle, spec['group_id']), spec)

            if settings['fair_share_enabled']:
                by_node = {}
                for spec in specs:
                    if (spec['jobid'], day) not in wanted:
                        by_node.setdefault(spec['nodeid'], []).append(spec)
                exempt_keys = set(exempt_groups) | {ap.group_key(None, userid) for userid in admins}
                for nodeid, node_specs in by_node.items():
                    profile = nodes.get(nodeid)
                    if not profile or profile['mode'] != 'active':
                        continue  # a node on standby runs nothing anyway
                    start = ap.day_start(day)
                    today = day == days[0]
                    usage = {}
                    if today:
                        usage = {key: value for key, value in
                                 self.db.group_usage_bytes(nodeid, start, start + timedelta(days=1)).items()
                                 if key not in exempt_keys}
                    budget = profile['daily_data_budget_bytes'] or settings['default_daily_data_budget_bytes']
                    holds, _ = ap.node_day_holds(nodeid, node_specs, day, now, zone=profile['timezone'],
                                                 data_budget_bytes=budget, usage_bytes=usage,
                                                 data_share=today)
                    specs_by_id = {spec['jobid']: spec for spec in node_specs}
                    for jobid, (reason, detail) in holds.items():
                        wanted[(jobid, day)] = (reason, detail, specs_by_id[jobid])
        return wanted

    @staticmethod
    def _owns(nodes, spec):
        owner = (nodes.get(spec['nodeid']) or {}).get('owner')
        return bool(owner) and str(owner).strip().lower() == str(spec['userid'] or '').strip().lower()


def held_job_ids(db, jobs, nodeid, now, zone):
    """Which of ``jobs`` (job specs on ``nodeid``) the node must not have right now.

    A job is left out while its next fire time falls on a day it is paused,
    so it still runs the rest of a day it is not paused, and is back in the
    node's list as soon as its next run is on a free day.
    """
    holds = db.active_holds([spec['jobid'] for spec in jobs], from_day=ap.day_of(now))
    paused = {(hold['jobid'], hold['day']) for hold in holds}
    if not paused:
        return set()
    paused_jobs = {jobid for jobid, _ in paused}
    held = set()
    for spec in jobs:
        if spec['jobid'] not in paused_jobs:
            continue
        upcoming = ap.next_occurrence(spec, now, zone)
        if upcoming is not None and (spec['jobid'], ap.day_of(upcoming)) in paused:
            held.add(spec['jobid'])
    return held
