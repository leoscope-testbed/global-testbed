'''
Contains code for interaction between the orchestrator and the Mongo database.
Database contains information about the users, nodes, job schedules, runs (status of the jobs, link to the artifacts), tasks and the testbed configs.
'''


from pymongo import ASCENDING, DESCENDING, DeleteOne, MongoClient, UpdateOne
from pymongo.collection import Collection
from pymongo.errors import ConnectionFailure, DuplicateKeyError
from bson.binary import Binary
from typing import List
import logging 
import json

from dateutil.parser import parse as datetimeParse
import datetime 
from common.job import LeotestJob, LeotestTask, LeotestJobCron, LeotestJobAtq,\
                                                        LeotestRun
from common.user import LeotestUser, LeotestUserRoles
from common.node import LeotestNode
from common.utils import time_now
from common import access_policy as ap
from common import research_access as ra

logging.basicConfig(
    level=logging.INFO, 
    format="%(asctime)s %(filename)s:%(lineno)s %(thread)d %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# Node service modes. The website owns the node_service collection and writes
# these; see get_node_service_mode.
NODE_MODE_ACTIVE = 'active'
NODE_MODE_STANDBY = 'standby'
NODE_MODE_ACTIVATING = 'activating'
NODE_MODES = (NODE_MODE_ACTIVE, NODE_MODE_STANDBY, NODE_MODE_ACTIVATING)
NODE_MODE_HISTORY_MAX = 500

class LeotestDatastoreMongo:
    PENDING_REGISTRATION_STATES = {"pending_signup", "signup_link_sent"}

    def __init__(self, server='localhost', port=27017, database='leotest', 
                admin_access_token='leotest-access-token') -> None:
        self.client = MongoClient(server, port)
        self.database = database

        self.db = self.client.get_database(self.database)
        self._config = self.db["config"]
        self._users = self.db["users"]
        self._nodes = self.db["nodes"]
        self._jobs = self.db["jobs"]
        self._runs = self.db["runs"]
        self._tasks = self.db["tasks"]
        self._job_events = self.db["job_events"]
        self._reconcile_state = self.db["job_reconcile_state"]
        # Research groups are managed by the website, which owns this collection.
        # The orchestrator only reads it: to stamp new jobs and runs with the
        # owner's group, and to decide who may read or cancel them.
        self._group_members = self.db["group_members"]
        self._research_groups = self.db["research_groups"]
        # Each node's service mode (active / standby / activating), also owned by
        # the website. The orchestrator reads it to pause standby nodes, and makes
        # exactly one change itself: a node that was being activated becomes
        # active on its first heartbeat after activation was requested.
        self._node_service = self.db["node_service"]
        # Research access (see common.research_access). The website owns the
        # settings and the wallets; the orchestrator reads them to decide who
        # may schedule, and owns job_holds: the experiments its observer pauses
        # for a day.
        self._access_settings = self.db[ra.SETTINGS_COLLECTION]
        self._access_wallets = self.db[ra.WALLETS_COLLECTION]
        self._access_ledger = self.db[ra.LEDGER_COLLECTION]
        self._job_holds = self.db[ap.HOLDS_COLLECTION]

        self._jobs.create_index('expire_at', expireAfterSeconds=0)
        self._runs.create_index([('jobid', ASCENDING),
                                ('nodeid', ASCENDING),
                                ('start_time', DESCENDING)],
                                name='run_query_index')

        self._nodes.create_index([('nodeid', ASCENDING),
                                ('last_active', DESCENDING)],
                                name='node_query_index')
        self._nodes.create_index([('owner', ASCENDING),
                                ('nodeid', ASCENDING)],
                                name='node_owner_query_index')
        
        self._tasks.create_index('expire_at', expireAfterSeconds=0)

        self._job_events.create_index('event_id', unique=True, name='job_event_id_index')
        self._job_events.create_index([('jobid', ASCENDING),
                                       ('timestamp', DESCENDING)],
                                      name='job_event_query_index')
        self._reconcile_state.create_index('jobid', unique=True,
                                           name='reconcile_state_jobid_index')
        self._jobs.create_index('group_id', sparse=True, name='job_group_index')
        self._runs.create_index('group_id', sparse=True, name='run_group_index')
        self._job_holds.create_index('hold_id', unique=True, name='job_hold_id_unique')
        self._job_holds.create_index([('day', ASCENDING), ('released_at', ASCENDING)],
                                     name='job_hold_day_index')
        self._job_holds.create_index([('jobid', ASCENDING), ('day', ASCENDING)],
                                     name='job_hold_job_index')
        self._users.create_index('id', name='user_id_index')
        self._users.create_index('signup_token_hash', sparse=True,
                                name='signup_token_hash_index')
        self._users.create_index([('registration_status', ASCENDING),
                                ('access_request_status', ASCENDING)],
                                name='user_registration_status_index')
        self.admin_access_token = admin_access_token

        # create an admin user 
        admin = LeotestUser(id='admin', name='LEOScope Admin', 
                            role=LeotestUserRoles.ADMIN.value, team='LeoScope MSR-India',
                            static_access_token = self.admin_access_token, 
                            access_token = self.admin_access_token)

        log.info(admin.document())
        ret = self.delete_user(admin)
        log.info(ret)
        ret = self.add_user(admin)
        log.info(ret)

    def update_config(self, config):
        with self.client.start_session() as session:
            config["id"] = 0
            log.info("[datastore] update_config: %s", config)
            # self._config.insert_one(config, session=session)
            self._config.update_one({
                'id': 0
            }, {
                '$set': dict(config)
            },
            upsert=True, session=session)
        
        return (0, "config updated")

    def get_config(self):
        with self.client.start_session() as session:
            config = self._config.find_one({"id": 0}, 
                                        session=session)
        return (0, config)

    def _coerce_datetime(self, value, fallback=None):
        if isinstance(value, datetime.datetime):
            date_value = value
        elif value:
            date_value = datetimeParse(str(value))
        elif fallback:
            date_value = fallback
        else:
            date_value = time_now()

        if date_value.tzinfo:
            date_value = date_value.astimezone(
                datetime.timezone.utc).replace(tzinfo=None)
        return date_value.replace(microsecond=0)

    def _is_pending_user_document(self, user):
        return bool(user) and user.get(
            "registration_status") in self.PENDING_REGISTRATION_STATES

    def _is_active_user_document(self, user):
        if not user or self._is_pending_user_document(user):
            return False
        return bool(user.get("access_token") or user.get("static_access_token"))

    def _user_from_document(self, user):
        if not self._is_active_user_document(user):
            return None

        return LeotestUser(id=user.get('id', ''),
                            name=user.get('name', ''),
                            role=user.get('role', LeotestUserRoles.USER.value),
                            team=user.get('team', ''),
                            static_access_token=user.get('static_access_token', ''),
                            access_token=user.get('access_token', ''))

    def get_user_document(self, userid):
        with self.client.start_session() as session:
            return self._users.find_one({"id": userid}, session=session)

    def add_user(self, user: LeotestUser):
        """register user on leotest"""

        document = user.document()
        now = time_now().replace(microsecond=0)
        document.setdefault('registration_status', 'active')
        document.setdefault('access_request_status', 'registered')
        document.setdefault('updated_at', now)
        with self.client.start_session() as session: 
            exists = self._users.find_one({"id": document['id']}, 
                                                    session=session)
            if self._is_active_user_document(exists):
                return (1, "user with given id already exists")

            if exists:
                document.setdefault('created_at', exists.get('created_at', now))
                self._users.update_one({
                    '_id': exists['_id']
                }, {
                    '$set': document,
                    '$unset': {
                        'signup_token_hash': '',
                        'signup_token_expires_at': ''
                    }
                }, session=session)
                return (0, "user registered")
            else:
                document.setdefault('created_at', now)
                self._users.insert_one(document, session=session)
                return (0, "user registered")

    def get_user(self, userid) -> LeotestUser:
        with self.client.start_session() as session:
            user = self._users.find_one({"id": userid}, 
                                        session=session)

            return self._user_from_document(user)


    def modify_user(self, user: LeotestUser) -> None:
        """modify user on Leotest"""

        # does the user exist?
        document = user.document()
        id = document['id']
        exists = self.get_user(id)
        if not exists:
            return (1, "user with given id does not exist")

        with self.client.start_session() as session: 

            document.pop('id', None)
            if document.get('static_access_token') == '':
                document.pop('static_access_token', None)
            if document.get('access_token') == '':
                document.pop('access_token', None)
            document['updated_at'] = time_now().replace(microsecond=0)
            self._users.update_one({
                'id': id
            }, {
                '$set': document
            },
            upsert=False, session=session)

        
        return (0, "user updated")
    
    def delete_user(self, user: LeotestUser) -> None:
        """delete a user on Leotest"""

        document = user.document()
        exists = self.get_user(user.id)
        if not exists:
            return (1, "user with given id does not exist")

        with self.client.start_session() as session: 
            id = document['id']
            self._users.delete_one({'id': id}, session=session)   

        return (0, "user deleted")

    def submit_access_request(self, request_data):
        email = request_data.get('email', '').strip().lower()
        if not email:
            return (1, "email is required")
        if not request_data.get('accepted_eula'):
            return (1, "EULA acceptance is required")
        signup_token_hash = request_data.get('signup_token_hash', '').strip()
        if not signup_token_hash:
            return (1, "signup token hash is required")

        signed_at = self._coerce_datetime(request_data.get('signed_at'))
        token_created_at = self._coerce_datetime(
            request_data.get('signup_token_created_at'), signed_at)
        token_expires_at = self._coerce_datetime(
            request_data.get('signup_token_expires_at'), signed_at)
        domain = email.split('@')[-1] if '@' in email else ''
        full_name = request_data.get('full_name', '').strip()
        organisation = request_data.get('organisation', '').strip()
        request_role = request_data.get('request_role', '').strip()
        signature = request_data.get('signature', '').strip()
        pdf_filename = request_data.get('pdf_filename') or (
            "leoscope-signed-eula-%s.pdf" % email.replace('@', '_at_'))

        request_record = {
            'status': 'signup_link_sent',
            'requested_at': signed_at,
            'updated_at': signed_at,
            'full_name': full_name,
            'email': email,
            'email_domain': domain,
            'organisation': organisation,
            'role': request_role,
            'accepted_eula': bool(request_data.get('accepted_eula')),
            'signature': signature,
            'eula_version': request_data.get('eula_version', ''),
            'eula_signed_at': signed_at,
            'email_status': 'pending'
        }

        pending_user_update = {
            'id': email,
            'name': full_name,
            'team': "%s - " % organisation,
            'role': LeotestUserRoles.USER.value,
            'registration_status': 'signup_link_sent',
            'access_request_status': 'signup_link_sent',
            'access_request': request_record,
            'eula': {
                'version': request_data.get('eula_version', ''),
                'signed_at': signed_at,
                'signature': signature,
                'pdf_filename': pdf_filename,
                'pdf_content_type': 'application/pdf',
                'signed_pdf': Binary(request_data.get('signed_pdf') or b''),
            },
            'signup_token_hash': signup_token_hash,
            'signup_token_created_at': token_created_at,
            'signup_token_expires_at': token_expires_at,
            'signup_token_used_at': None,
            'updated_at': signed_at,
        }

        with self.client.start_session() as session:
            existing_user = self._users.find_one({'id': email}, session=session)
            if self._is_active_user_document(existing_user):
                return (1, "an active account already exists for this email")

            if existing_user:
                pending_user_update['role'] = existing_user.get(
                    'role', LeotestUserRoles.USER.value)
                pending_user_update['created_at'] = existing_user.get(
                    'created_at', signed_at)
                self._users.update_one({
                    '_id': existing_user['_id']
                }, {
                    '$set': pending_user_update
                }, session=session)
            else:
                pending_user_update['created_at'] = signed_at
                self._users.insert_one(pending_user_update, session=session)

        return (0, "access request recorded")

    def update_access_request_email_status(self, email, email_status, status_at):
        email = email.strip().lower()
        status_at = self._coerce_datetime(status_at)

        timestamp_field_map = {
            'sent': 'email_sent_at',
            'failed': 'email_failed_at',
        }

        update_fields = {
            'access_request.email_status': email_status,
            'access_request.updated_at': status_at,
            'updated_at': status_at,
        }
        if email_status in timestamp_field_map:
            update_fields['access_request.%s' % timestamp_field_map[email_status]] = status_at

        with self.client.start_session() as session:
            result = self._users.update_one({
                'id': email,
                'registration_status': {'$in': list(self.PENDING_REGISTRATION_STATES)}
            }, {
                '$set': update_fields
            }, session=session)

        if result.matched_count == 0:
            return (1, "pending access request not found")
        return (0, "access request email status updated")

    def get_registration_invite(self, signup_token_hash):
        with self.client.start_session() as session:
            invite = self._users.find_one({
                'signup_token_hash': signup_token_hash,
                'registration_status': {'$in': list(self.PENDING_REGISTRATION_STATES)},
                'signup_token_used_at': None,
            }, session=session)

        if not invite:
            return (1, "signup link is invalid or has already been used", None)

        expires_at = invite.get('signup_token_expires_at')
        if expires_at:
            expires_at = self._coerce_datetime(expires_at)
            invite['signup_token_expires_at'] = expires_at
            if expires_at < time_now():
                return (1, "signup link has expired", None)

        return (0, "registration invite found", invite)

    def activate_signup_user(self, signup_token_hash, email, name, team,
                             password_hash, role, signup_token_used_at):
        email = email.strip().lower()
        used_at = self._coerce_datetime(signup_token_used_at)

        with self.client.start_session() as session:
            invite = self._users.find_one({
                'signup_token_hash': signup_token_hash,
                'registration_status': {'$in': list(self.PENDING_REGISTRATION_STATES)},
                'signup_token_used_at': None,
            }, session=session)

            if not invite:
                return (1, "signup link is invalid or has already been used")

            if invite.get('id') != email:
                return (1, "signup link does not match this email address")

            expires_at = invite.get('signup_token_expires_at')
            if expires_at:
                expires_at = self._coerce_datetime(expires_at)
                if expires_at < time_now():
                    return (1, "signup link has expired")

            self._users.update_one({
                '_id': invite['_id']
            }, {
                '$set': {
                    'id': email,
                    'name': name,
                    'team': team,
                    'role': role,
                    'access_token': password_hash,
                    'static_access_token': password_hash,
                    'registration_status': 'active',
                    'access_request_status': 'registered',
                    'signup_token_used_at': used_at,
                    'updated_at': used_at
                },
                '$unset': {
                    'signup_token_hash': '',
                    'signup_token_expires_at': ''
                }
            }, session=session)

        return (0, "user registered")

    # ------------------------------------------------------------------
    # research groups (read-only here; the website writes group_members)
    # ------------------------------------------------------------------
    def get_group_membership(self, userid):
        """The research group ``userid`` belongs to, as ``{'group_id', 'group_role'}``.

        ``None`` when the user is in no group. Userids are email addresses, so the
        lookup ignores case; the website stores them lower-cased.
        """
        if not userid:
            return None
        with self.client.start_session() as session:
            doc = self._group_members.find_one(
                {'userid': str(userid).strip().lower()},
                {'_id': 0, 'group_id': 1, 'group_role': 1},
                session=session)
        if not doc or not doc.get('group_id'):
            return None
        return doc

    def members_see_each_other(self, group_id):
        """Whether a group's supervisor lets its members see each other's records.

        Off unless the supervisor turned it on; a missing group counts as off.
        """
        if not group_id:
            return False
        with self.client.start_session() as session:
            group = self._research_groups.find_one(
                {'group_id': group_id}, {'_id': 0, 'members_see_each_other': 1},
                session=session)
        return bool((group or {}).get('members_see_each_other'))

    # ------------------------------------------------------------------
    # node service modes (read-only here, except activating -> active)
    # ------------------------------------------------------------------
    def get_node_service_mode(self, nodeid):
        """``'active'``, ``'standby'`` or ``'activating'``.

        A node with no service record has never been put on standby and is
        active: that is every node from before service modes existed.
        """
        if not nodeid:
            return NODE_MODE_ACTIVE
        with self.client.start_session() as session:
            doc = self._node_service.find_one({'nodeid': nodeid}, {'_id': 0, 'mode': 1},
                                              session=session)
        mode = (doc or {}).get('mode') or NODE_MODE_ACTIVE
        return mode if mode in NODE_MODES else NODE_MODE_ACTIVE

    def get_node_service_modes(self, nodeids):
        """``{nodeid: mode}`` for each of ``nodeids``, in one query. Unknown means active."""
        nodeids = [nodeid for nodeid in nodeids if nodeid]
        modes = {nodeid: NODE_MODE_ACTIVE for nodeid in nodeids}
        if not nodeids:
            return modes
        with self.client.start_session() as session:
            for doc in self._node_service.find({'nodeid': {'$in': nodeids}},
                                               {'_id': 0, 'nodeid': 1, 'mode': 1}, session=session):
                mode = doc.get('mode') or NODE_MODE_ACTIVE
                modes[doc['nodeid']] = mode if mode in NODE_MODES else NODE_MODE_ACTIVE
        return modes

    def promote_activating_node(self, nodeid, heartbeat_at):
        """The node joined after its activation was requested: mark it active.

        Atomic, so of several heartbeats (or the website noticing the same
        heartbeat) exactly one makes the change and records it. Returns True if
        this call did. A heartbeat from before the request does not count.
        """
        with self.client.start_session() as session:
            doc = self._node_service.find_one_and_update(
                {'nodeid': nodeid, 'mode': NODE_MODE_ACTIVATING,
                 'activation_requested_at': {'$lte': heartbeat_at}},
                {'$set': {'mode': NODE_MODE_ACTIVE,
                          'mode_source': 'auto',
                          'mode_changed_at': heartbeat_at,
                          'mode_changed_by': 'orchestrator',
                          'activated_at': heartbeat_at,
                          'activation_notice_pending': True,
                          'updated_at': heartbeat_at},
                 '$push': {'mode_history': {'$each': [{'mode': NODE_MODE_ACTIVE, 'at': heartbeat_at,
                                                       'by': 'orchestrator', 'source': 'auto'}],
                                            '$slice': -NODE_MODE_HISTORY_MAX}}},
                session=session)
        return doc is not None

    def node_paused_at(self, nodeid, when, history=None):
        """Whether ``nodeid`` was on standby (or still activating) at ``when``.

        Read from the node's recorded mode changes, so the answer is right for
        past times too. Unknown history means active.
        """
        if history is None:
            history = self.get_node_mode_history(nodeid)
        if when.tzinfo is not None:
            when = when.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        mode = NODE_MODE_ACTIVE
        for change in sorted(history, key=lambda c: c.get('at') or datetime.datetime.min):
            at = change.get('at')
            if at is None or at > when:
                break
            mode = change.get('mode') or NODE_MODE_ACTIVE
        return mode != NODE_MODE_ACTIVE

    def get_node_mode_history(self, nodeid):
        """The node's recorded mode changes, oldest first (empty if it never had one)."""
        with self.client.start_session() as session:
            doc = self._node_service.find_one({'nodeid': nodeid}, {'_id': 0, 'mode_history': 1},
                                              session=session)
        return (doc or {}).get('mode_history') or []

    # ------------------------------------------------------------------
    # research access (read-only here, except job_holds)
    # ------------------------------------------------------------------
    def get_access_settings(self):
        """The settings the orchestrator acts on. Everything is off until an admin turns it on.

        Until the website has stored the research access settings, the fair
        share settings of the old monthly plan still apply, and access is not
        required.
        """
        with self.client.start_session() as session:
            doc = self._access_settings.find_one({'_id': ra.SETTINGS_ID}, session=session)
            if doc is None:
                legacy = self._access_settings.find_one({'_id': ra.LEGACY_SETTINGS_ID}, session=session) or {}
                doc = {'fair_share_enabled': legacy.get('fair_share_enabled'),
                       'default_daily_data_budget_bytes': legacy.get('default_daily_data_budget_bytes')}
        budget = doc.get('default_daily_data_budget_bytes')
        grace = doc.get('contributor_grace_days')
        return {
            'access_required': bool(doc.get('access_required')),
            'fair_share_enabled': bool(doc.get('fair_share_enabled')),
            'default_daily_data_budget_bytes': budget if isinstance(budget, int) and budget > 0 else None,
            'required_since': doc.get('required_since'),
            'transition_until': doc.get('transition_until'),
            'contributor_grace_days': grace if isinstance(grace, int) and grace >= 0
            else ra.DEFAULT_CONTRIBUTOR_GRACE_DAYS,
        }

    def research_access_facts(self, now, settings=None):
        """:class:`common.research_access.AccessFacts` for ``now``, read in a few queries."""
        settings = settings or self.get_access_settings()
        with self.client.start_session() as session:
            admins = {str(doc['id']).strip().lower() for doc in self._users.find(
                {'role': LeotestUserRoles.ADMIN.value}, {'_id': 0, 'id': 1}, session=session) if doc.get('id')}
            memberships = {doc['userid']: doc['group_id'] for doc in self._group_members.find(
                {}, {'_id': 0, 'userid': 1, 'group_id': 1}, session=session)
                if doc.get('userid') and doc.get('group_id')}
            exempt = {doc['group_id'] for doc in self._research_groups.find(
                {'access_exempt': True}, {'_id': 0, 'group_id': 1}, session=session) if doc.get('group_id')}
            owners = {doc['nodeid']: doc.get('owner') for doc in self._nodes.find(
                {}, {'_id': 0, 'nodeid': 1, 'owner': 1}, session=session) if doc.get('nodeid')}
            records = list(self._node_service.find(
                {'funding': {'$in': list(ap.CONTRIBUTOR_FUNDINGS)}},
                {'_id': 0, 'nodeid': 1, 'funding': 1, 'contributor_group_id': 1, 'contribution_status': 1,
                 'contribution_status_at': 1}, session=session))
            wallets = list(self._access_wallets.find({}, {'_id': 0}, session=session))
            # A wallet whose last change was cut short is behind its ledger: read its newest entries.
            recent = list(self._access_ledger.find(
                {'created_at': {'$gte': now - datetime.timedelta(days=2)}},
                {'_id': 0, 'wallet_id': 1, 'seq': 1, 'state': 1}, session=session))
            users = []
            if isinstance(settings.get('transition_until'), datetime.datetime) and settings['transition_until'] > now:
                users = list(self._users.find({}, {'_id': 0, 'id': 1, 'created_at': 1}, session=session))
        return ra.build_facts(settings, now, admins=admins, memberships=memberships, exempt_groups=exempt,
                              node_records=records, node_owners=owners, wallets=wallets,
                              recent_entries=recent, users=users)

    def admin_userids(self):
        """Lower-cased ids of every admin account."""
        with self.client.start_session() as session:
            return {str(doc['id']).strip().lower() for doc in self._users.find(
                {'role': LeotestUserRoles.ADMIN.value}, {'_id': 0, 'id': 1}, session=session) if doc.get('id')}

    def list_jobs_for_access(self):
        """Raw cron and atq job documents, with what the fair share needs."""
        with self.client.start_session() as session:
            return list(self._jobs.find(
                {'type': {'$in': ['cron', 'atq']}},
                {'_id': 0, 'id': 1, 'type': 1, 'schedule': 1, 'start_date': 1, 'end_date': 1,
                 'nodeid': 1, 'userid': 1, 'group_id': 1, 'length_secs': 1, 'created_at': 1},
                session=session))

    def node_access_profiles(self):
        """``{nodeid: {'owner', 'timezone', 'mode', 'daily_data_budget_bytes'}}`` for every node."""
        with self.client.start_session() as session:
            service = {doc['nodeid']: doc for doc in self._node_service.find(
                {}, {'_id': 0, 'nodeid': 1, 'mode': 1, 'daily_data_budget_bytes': 1}, session=session)
                if doc.get('nodeid')}
            profiles = {}
            for node in self._nodes.find({}, {'_id': 0, 'nodeid': 1, 'owner': 1, 'timezone': 1},
                                         session=session):
                if not node.get('nodeid'):
                    continue
                record = service.get(node['nodeid']) or {}
                mode = record.get('mode') or NODE_MODE_ACTIVE
                budget = record.get('daily_data_budget_bytes')
                profiles[node['nodeid']] = {
                    'owner': node.get('owner'),
                    'timezone': node.get('timezone') or 'UTC',
                    'mode': mode if mode in NODE_MODES else NODE_MODE_ACTIVE,
                    'daily_data_budget_bytes': budget if isinstance(budget, int) and budget > 0 else None,
                }
        return profiles

    def group_usage_bytes(self, nodeid, start, end):
        """``{group key: bytes}`` moved on ``nodeid`` by runs that started in ``[start, end)``."""
        usage = {}
        with self.client.start_session() as session:
            for run in self._runs.find({'nodeid': nodeid, 'start_time': {'$gte': start, '$lt': end}},
                                       {'_id': 0, 'group_id': 1, 'userid': 1, 'download_bytes': 1,
                                        'upload_bytes': 1}, session=session):
                moved = 0
                for field in ('download_bytes', 'upload_bytes'):
                    value = run.get(field)
                    if isinstance(value, int) and value > 0:
                        moved += value
                if moved:
                    key = ap.group_key(run.get('group_id'), run.get('userid'))
                    usage[key] = usage.get(key, 0) + moved
        return usage

    def active_holds(self, jobids=None, from_day=None):
        """Pauses in force, optionally only for ``jobids`` and days from ``from_day`` on."""
        query = {'released_at': None}
        if jobids is not None:
            query['jobid'] = {'$in': list(jobids)}
        if from_day:
            query['day'] = {'$gte': from_day}
        with self.client.start_session() as session:
            return list(self._job_holds.find(query, {'_id': 0}, session=session))

    def holds_on_day(self, day):
        """``{jobid: hold}`` for every pause recorded for ``day``, lifted ones included."""
        with self.client.start_session() as session:
            return {doc['jobid']: doc for doc in self._job_holds.find({'day': day}, {'_id': 0}, session=session)}

    def put_hold(self, existing, jobid, day, reason, detail, spec, now):
        """Pause ``jobid`` on ``day``, or update why it is paused. ``existing`` is its record, if any.

        Each pause and lift is kept in ``periods``, so the reconciler can tell
        afterwards which occurrences did not run because of it. Whoever is
        told about pauses (the website) is told again only when the reason
        changes.
        """
        hold_id = '%s|%s' % (jobid, day)
        with self.client.start_session() as session:
            if existing is None:
                try:
                    self._job_holds.insert_one({
                        'hold_id': hold_id, 'jobid': jobid, 'day': day, 'nodeid': spec.get('nodeid'),
                        'key': spec.get('key'), 'group_id': spec.get('group_id'),
                        'userid': spec.get('userid'), 'reason': reason, 'detail': detail,
                        'created_at': now, 'updated_at': now, 'released_at': None,
                        'periods': [{'from': now, 'to': None}], 'notified': False,
                    }, session=session)
                except DuplicateKeyError:
                    log.warning("[access] hold %s was created concurrently", hold_id)
                return
            update = {'reason': reason, 'detail': detail, 'updated_at': now}
            if reason != existing.get('reason'):
                update['notified'] = False
            if existing.get('released_at') is not None:
                update['released_at'] = None
                update['periods'] = list(existing.get('periods') or []) + [{'from': now, 'to': None}]
            elif reason == existing.get('reason') and detail == existing.get('detail'):
                return
            self._job_holds.update_one({'hold_id': hold_id}, {'$set': update}, session=session)

    def release_hold(self, existing, now):
        """Lift a pause: the job runs again from the node's next sync."""
        periods = [dict(period) for period in existing.get('periods') or []]
        for period in periods:
            if period.get('to') is None:
                period['to'] = now
        with self.client.start_session() as session:
            self._job_holds.update_one({'hold_id': existing['hold_id'], 'released_at': None},
                                       {'$set': {'released_at': now, 'updated_at': now, 'periods': periods}},
                                       session=session)

    def close_past_holds(self, today, now):
        """End the pauses of days before ``today``: each ends at its day's midnight."""
        for doc in self.active_holds():
            if doc.get('day', today) >= today:
                continue
            end = ap.day_start(doc['day']) + datetime.timedelta(days=1)
            self.release_hold(doc, min(now, end))

    def hold_periods(self, jobid):
        """``{day: periods}`` of every pause ``jobid`` had."""
        with self.client.start_session() as session:
            return {doc['day']: doc.get('periods') or [] for doc in self._job_holds.find(
                {'jobid': jobid}, {'_id': 0, 'day': 1, 'periods': 1}, session=session)}

    def get_job_access(self, jobid):
        """Who a job belongs to: ``{'userid', 'group_id', 'nodeid'}``, or ``None``."""
        with self.client.start_session() as session:
            return self._jobs.find_one(
                {'id': jobid},
                {'_id': 0, 'userid': 1, 'group_id': 1, 'nodeid': 1},
                session=session)

    def _group_id_for_job(self, jobid, session=None):
        """The group a job was stamped with when it was scheduled, if any.

        A run belongs to the same group as its job, so a run started after its
        owner left a group still lands where the experiment was planned.
        """
        if not jobid:
            return None
        job = self._jobs.find_one({'id': jobid}, {'_id': 0, 'group_id': 1},
                                  session=session)
        return (job or {}).get('group_id') or None

    # TODO: 'nodeid' is a foreign key, check for consistency
    def add_job(self, job: LeotestJob) -> None:
        """add a job"""

        document = job.document()
        if job.created_at is not None:
            document['created_at'] = job.created_at
        # Stamp the job with the group its owner is in now. The stamp is what
        # links the experiment, and every run it produces, to the supervisor.
        membership = self.get_group_membership(job.userid)
        if membership:
            document['group_id'] = membership['group_id']
        with self.client.start_session() as session:
            exists = self._jobs.find_one({"id": document['id']},
                                                    session=session)
            if exists: 
                return (1, 'job with the given id exists')
            else:
                self._jobs.insert_one(document, session=session)
        
        return (0, "job successfully scheduled")

    def modify_job(self, job: LeotestJob) -> None:
        """modify job on Leotest"""

        document = job.document()
        with self.client.start_session() as session: 
            id = document['id']
            document.pop('id', None)
            self._jobs.update_one({
                'id': id
            }, {
                '$set': document
            },
            upsert=False, session=session)
    
    def get_job_by_id(self, jobid):
        """get a specific job using jobid"""
        with self.client.start_session() as session:
            job = self._jobs.find_one({"id": jobid}, 
                                        session=session)
            
            if job:
                if job['type'] == 'cron':
                    ret = LeotestJobCron(
                                jobid=job['id'],
                                nodeid=job['nodeid'],
                                userid=job['userid'],
                                job_params=job['params'],
                                start_date=job['start_date'],
                                end_date=job['end_date'],
                                length_secs=job['length_secs'],
                                overhead=job['overhead'],
                                server=job['server'], 
                                trigger=job['trigger'],
                                config=job['config'] if 'config' in job else "",
                                **job['schedule'])

                elif job['type'] == 'atq':
                    ret = LeotestJobAtq(
                                jobid=job['id'],
                                nodeid=job['nodeid'],
                                userid=job['userid'],
                                job_params=job['params'],
                                start_date=job['start_date'],
                                end_date=job['end_date'],
                                length_secs=job['length_secs'],
                                overhead=job['overhead'],
                                server=job['server'],
                                trigger=job['trigger'], 
                                config=job['config'] if 'config' in job else "")
                
                return (True, ret)
            else:
                return (False, None)

    def get_jobs_by_userid(self, userid, group_id=None):
        """get the jobs of ``userid``; with ``group_id``, only those shared with that group"""

        with self.client.start_session() as session:

            query = {}
            if userid:
                query["userid"] = userid
            if group_id:
                query["group_id"] = group_id
            res = self._jobs.find(query, session=session)
            # TODO: res is always exists, use len(res) instead?
            jobs = []
            if res and res.explain().get("executionStats", {}).get("nReturned") > 0:
                for job in res:
                    if job['type'] == 'cron':
                        jobs.append(LeotestJobCron(
                                            jobid=job['id'],
                                            nodeid=job['nodeid'],
                                            userid=job['userid'],
                                            job_params=job['params'],
                                            start_date=job['start_date'],
                                            end_date=job['end_date'],
                                            length_secs=job['length_secs'], 
                                            overhead=job['overhead'],
                                            server=job['server'], 
                                            trigger=job['trigger'],
                                            **job['schedule']))
                    
                    elif job['type'] == 'atq':
                        jobs.append(LeotestJobAtq(
                                            jobid=job['id'],
                                            nodeid=job['nodeid'],
                                            userid=job['userid'],
                                            job_params=job['params'],
                                            start_date=job['start_date'],
                                            end_date=job['end_date'],
                                            length_secs=job['length_secs'], 
                                            overhead=job['overhead'],
                                            server=job['server'], 
                                            trigger=job['trigger']))
                return (True, jobs)
            else:
                return (False, None)

    def get_jobs_by_nodeid(self, nodeid) -> List[LeotestJob]:
        """get list of jobs scheduled on a given node"""

        with self.client.start_session() as session:
            # res = self._jobs.find({"nodeid": nodeid}, 
            #                             session=session)
            query = {'$or': [
                {"nodeid": nodeid},
                {"server": nodeid}
            ]}
            res = self._jobs.find(query, session=session)
            # TODO: res is always exists, use len(res) instead?
            jobs = []
            if res and res.explain().get("executionStats", {}).get("nReturned") > 0:
                for job in res:
                    if job['type'] == 'cron':
                        jobs.append(LeotestJobCron(
                                            jobid=job['id'],
                                            nodeid=job['nodeid'],
                                            userid=job['userid'],
                                            job_params=job['params'],
                                            start_date=job['start_date'],
                                            end_date=job['end_date'],
                                            length_secs=job['length_secs'], 
                                            overhead=job['overhead'],
                                            server=job['server'], 
                                            trigger=job['trigger'],
                                            **job['schedule']))
                    
                    elif job['type'] == 'atq':
                        jobs.append(LeotestJobAtq(
                                            jobid=job['id'],
                                            nodeid=job['nodeid'],
                                            userid=job['userid'],
                                            job_params=job['params'],
                                            start_date=job['start_date'],
                                            end_date=job['end_date'],
                                            length_secs=job['length_secs'], 
                                            overhead=job['overhead'],
                                            server=job['server'], 
                                            trigger=job['trigger']))
                return (True, jobs)
            else:
                return (False, None)
    
    def delete_job_by_id(self, jobid) -> None:
        """delete a job on Leotest"""
        # check if the job exists 
        with self.client.start_session() as session:
            exists = self._jobs.find_one({"id": jobid}, 
                                            session=session)
            if not exists:
                return (False, "job with given jobid does not exist")

            self._jobs.delete_one({'id': jobid}, session=session)
        
        return (True, "deleted job successfully")
    
    def delete_jobs_by_nodeid(self, nodeid):
        """delete all jobs on a given node"""
        with self.client.start_session() as session:
            res = self._jobs.delete_many({"nodeid": nodeid},
                                        session=session)
        return (res.deleted_count, "deleted records successfully")
    

    def update_job_date(self, jobid, start_date, end_date):
        """update a jobs start_time given jobid"""

        log.info('[datastore] updating job time: jobid=%s start_date=%s end_date=%s'
                 % (jobid, str(start_date), str(end_date)))
        with self.client.start_session() as session:
            res = self._jobs.update_one({
                'id': jobid
            }, 
            {
                '$set': {'start_date': str(start_date), 'end_date': str(end_date)}
            },
            upsert=False, session=session)
        
        return (True, "updated jobid start time successfully")

    def update_run(self, run: LeotestRun):
        """Add or update a run record in MongoDB."""

        document = run.document()
        runid = document['runid']
        log.info("[datastore] update_run runid=%s jobid=%s nodeid=%s status=%s message=%r",
                 runid, document.get('jobid'), document.get('nodeid'),
                 document.get('status'), document.get('status_message'))
        with self.client.start_session() as session:
            # A run belongs to its job's group (see _group_id_for_job).
            group_id = self._group_id_for_job(document.get('jobid'), session)
            if group_id:
                document['group_id'] = group_id
            self._runs.update_one(
                {'runid': runid},
                {'$set': document},
                upsert=True,
                session=session)
        log.debug("[datastore] update_run committed runid=%s", runid)
        return (0, "updated run successfully")
    
    def get_runs(self, runid=None, jobid=None, nodeid=None, userid=None, time_range=None, limit=None,
                 visible_to=None):
        """Runs matching the filters.

        ``visible_to`` is ``(userid, group_id)`` for a caller who may only see
        their own runs and their group's; ``None`` means no such restriction.
        """
        query = {}

        if visible_to is not None:
            caller, group_id = visible_to
            readable = [{"userid": caller}]
            if group_id:
                readable.append({"group_id": group_id})
            query["$or"] = readable

        if runid:
            query["runid"] = runid

        if jobid:
            query["jobid"] = jobid
        
        if nodeid:
            query["nodeid"] = nodeid
        
        if userid:
            query["userid"] = userid
        
        if time_range:
            query["start_time"] = {}
            query["start_time"]["$gte"] = datetimeParse(time_range.start)
            query["start_time"]["$lte"] = datetimeParse(time_range.end)

        with self.client.start_session() as session:
            runs = []
            if limit:
                res = self._runs.find(query, session=session, limit=limit)
            else:
                res = self._runs.find(query, session=session)

            for run in res:
                run.pop('_id')
                # Stored alongside the run, not part of LeotestRun.
                run.pop('group_id', None)
                runs.append(LeotestRun(**run))
            return runs

    def insert_run_if_absent(self, document):
        """Write a reconciler-generated run row unless a row with that runid exists.

        Used for MISSED occurrences. Reruns of the reconciler therefore never
        overwrite a row that was already recorded.
        """
        insert_fields = {k: v for k, v in document.items() if k != 'runid'}
        with self.client.start_session() as session:
            group_id = self._group_id_for_job(document.get('jobid'), session)
            if group_id:
                insert_fields['group_id'] = group_id
            self._runs.update_one(
                {'runid': document['runid']},
                {'$setOnInsert': insert_fields},
                upsert=True,
                session=session)

    def get_run_starts(self, jobid, start_from, start_to):
        """Start times of runs for a job within ``[start_from, start_to]``."""
        with self.client.start_session() as session:
            cursor = self._runs.find(
                {'jobid': jobid, 'start_time': {'$gte': start_from, '$lte': start_to}},
                {'_id': 0, 'start_time': 1},
                session=session)
            return [doc['start_time'] for doc in cursor if doc.get('start_time') is not None]

    def add_job_event(self, document):
        """Append one job event. Idempotent on ``event_id``."""
        insert_fields = {k: v for k, v in document.items() if k != 'event_id'}
        with self.client.start_session() as session:
            self._job_events.update_one(
                {'event_id': document['event_id']},
                {'$setOnInsert': insert_fields},
                upsert=True,
                session=session)

    def list_jobs_for_reconciliation(self):
        """Raw cron and atq job documents currently stored."""
        with self.client.start_session() as session:
            cursor = self._jobs.find(
                {'type': {'$in': ['cron', 'atq']}},
                {'_id': 0, 'id': 1, 'type': 1, 'schedule': 1, 'start_date': 1,
                 'end_date': 1, 'nodeid': 1, 'userid': 1, 'trigger': 1,
                 'length_secs': 1, 'created_at': 1},
                session=session)
            return list(cursor)

    def get_reconcile_state(self, jobid):
        with self.client.start_session() as session:
            return self._reconcile_state.find_one({'jobid': jobid}, {'_id': 0}, session=session)

    def list_reconcile_states(self):
        with self.client.start_session() as session:
            return list(self._reconcile_state.find({}, {'_id': 0}, session=session))

    def save_reconcile_state(self, state):
        set_fields = {k: v for k, v in state.items() if k != 'jobid'}
        with self.client.start_session() as session:
            self._reconcile_state.update_one(
                {'jobid': state['jobid']},
                {'$set': set_fields},
                upsert=True,
                session=session)

    def delete_reconcile_state(self, jobid):
        with self.client.start_session() as session:
            self._reconcile_state.delete_one({'jobid': jobid}, session=session)

    def set_node_timezone(self, nodeid, timezone_name):
        """Store the IANA zone the node's cron runs in, as reported on its heartbeat."""
        with self.client.start_session() as session:
            self._nodes.update_one({'nodeid': nodeid}, {'$set': {'timezone': timezone_name}},
                                   session=session)

    def get_node_profile(self, nodeid):
        """Last heartbeat and cron timezone of a node. Empty dict if the node is unknown."""
        with self.client.start_session() as session:
            node = self._nodes.find_one({'nodeid': nodeid},
                                        {'_id': 0, 'last_active': 1, 'timezone': 1},
                                        session=session)
            return node or {}


    def register_node(self, node: LeotestNode):
        """register a node"""
        document = node.document()
        now = time_now().replace(microsecond=0)
        document.setdefault('registered_at', now)
        document.setdefault('last_status_change', now)
        document.setdefault('scheduling_enabled', True)
        document.setdefault('bandwidth_limits_json', '[]')
        document.setdefault('availability_history_json', '[]')
        with self.client.start_session() as session: 
            exists = self._nodes.find_one({"nodeid": document['nodeid']}, 
                                                    session=session)
            if exists: 
                return (1, 'node with the given id exists')
            else:
                self._nodes.insert_one(document, session=session)
        
        return (0, "node successfully registered")        

    
    def delete_node(self, nodeid, delete_jobs = False):
        """delete a node"""

        exists = self.get_nodes(nodeid=nodeid, active=False)
        if not exists:
            return (1, "node with given id does not exist")

        if delete_jobs:
            self.delete_jobs_by_nodeid(nodeid)
            
        with self.client.start_session() as session: 
            self._nodes.delete_one({'nodeid': nodeid}, session=session)   
        
        return (0, "node deleted")

    def _availability_history_from_node(self, node):
        raw = node.get('availability_history_json', '[]')
        if isinstance(raw, list):
            return raw
        try:
            data = json.loads(raw or '[]')
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def _append_heartbeat_history(self, node, now, active_thres=600):
        history = self._availability_history_from_node(node)
        previous_active = node.get('last_active')
        if not isinstance(previous_active, datetime.datetime):
            try:
                previous_active = datetimeParse(str(previous_active))
            except Exception:
                previous_active = None

        status_changed = False
        if not history:
            history.append({
                'state': 'online',
                'start': str(now),
                'end': str(now)
            })
            return json.dumps(history[-500:]), True

        if previous_active:
            offline_start = previous_active + datetime.timedelta(seconds=active_thres)
            if now > offline_start:
                if history[-1].get('state') == 'online':
                    history[-1]['end'] = str(offline_start)
                history.append({
                    'state': 'offline',
                    'start': str(offline_start),
                    'end': str(now)
                })
                history.append({
                    'state': 'online',
                    'start': str(now),
                    'end': str(now)
                })
                status_changed = True
            elif history[-1].get('state') == 'online':
                history[-1]['end'] = str(now)
            else:
                history.append({
                    'state': 'online',
                    'start': str(now),
                    'end': str(now)
                })
                status_changed = True
        else:
            history.append({
                'state': 'online',
                'start': str(now),
                'end': str(now)
            })
            status_changed = True

        return json.dumps(history[-500:]), status_changed

    def mark_node(self, nodeid):
        with self.client.start_session() as session: 
            exists = self._nodes.find_one({"nodeid": nodeid}, session=session)

            if not exists:
                return (1, 'node with given id does not exist')

            now = time_now().replace(microsecond=0)
            history_json, status_changed = self._append_heartbeat_history(
                exists, now)
            updates = {
                'last_active': now,
                'availability_history_json': history_json
            }
            if status_changed:
                updates['last_status_change'] = now
            
            self._nodes.update_one({
                'nodeid': nodeid
            }, {
                '$set': updates
            },
            upsert=False, session=session)
        
        return (0, "updated node successfully")

    def get_nodes(self, nodeid=None, location=None, name=None, 
                        provider=None, active=True, activeThres=600,
                        owner=None):
        """get nodes"""
        query={}
        
        if nodeid:
            query["nodeid"] = nodeid 
        
        if location:
            query["location"] = location 
        
        if name:
            query["name"] = name 
        
        if provider:
            query["provider"] = provider 

        if owner:
            query["owner"] = owner
        
        if active:
            thres = time_now() - datetime.timedelta(seconds=activeThres)
            query["last_active"] = {}
            query["last_active"]["$gte"] = thres
        
        with self.client.start_session() as session:
            nodes = []
            res = self._nodes.find(query, session=session)

            for node in res:
                jobs_str = ''
                exists, jobs = self.get_jobs_by_nodeid(node['nodeid'])
                if exists:
                    for job in jobs:
                        msg_str = '<jobid=%s userid=%s type=%s start=%s end=%s length=%s schedule=%s overhead=%s server=%s trigger=%s>'
                        if job.type.lower() == 'cron':
                            msg = msg_str % (job.jobid, job.userid, job.type, str(job.start_date), str(job.end_date),
                                    str(job.length_secs), job.get_cron_string(), str(job.overhead), str(job.server), str(job.trigger))
                        
                        elif job.type.lower() == 'atq':
                            msg = msg_str % (job.jobid, job.userid, job.type, str(job.start_date), str(job.end_date),
                                    str(job.length_secs), '', str(job.overhead), str(job.server), str(job.trigger))

                        jobs_str += msg        

                node.pop('_id')
                nodeobj = LeotestNode(**node)
                nodeobj.jobs = jobs_str
                nodes.append(nodeobj.document_proto_compatible())
            
            return nodes
    

    def update_node(self, nodeid, 
            name=None, 
            description=None, 
            last_active=None,
            coords=None,
            location=None,
            provider=None,
            public_ip=None,
            owner=None,
            scheduling_enabled=None,
            registered_at=None,
            last_status_change=None,
            bandwidth_limits_json=None,
            availability_history_json=None):
        
        """update node"""
        updates={}
        
        if name:
            updates["name"] = name 

        if description:
            updates["description"] = description 

        if last_active:
            updates["last_active"] = last_active

        if coords:
            updates["coords"] = coords 

        if location:
            updates["location"] = location 
        
        if provider:
            updates["provider"] = provider 
        
        if public_ip:
            updates["public_ip"] = public_ip

        if owner is not None:
            updates["owner"] = owner

        if scheduling_enabled is not None:
            updates["scheduling_enabled"] = scheduling_enabled
            updates["last_status_change"] = time_now().replace(microsecond=0)

        if registered_at:
            updates["registered_at"] = datetimeParse(str(registered_at))

        if last_status_change:
            updates["last_status_change"] = datetimeParse(str(last_status_change))

        if bandwidth_limits_json is not None:
            updates["bandwidth_limits_json"] = bandwidth_limits_json

        if availability_history_json is not None:
            updates["availability_history_json"] = availability_history_json

        log.info('[update_node] nodeid=%s updates=%s' % (nodeid, str(updates)))
        with self.client.start_session() as session:
            self._nodes.update_one({
                'nodeid': nodeid
            }, 
            {
                '$set': updates
            },
            upsert=False, session=session)
            
        return (0, "updated node successfully")

    def get_scavenger_status(self, nodeid):
        """Return the scavenger_mode_active flag for a node, or None if not found."""
        query = {}
        if nodeid:
            query["nodeid"] = nodeid

        with self.client.start_session() as session:
            res = list(self._nodes.find(query, session=session))

        if res:
            node = res[0]
            # BUG FIX: nodes registered before the scavenger feature was added may not
            # have this field; use .get() with a False default instead of direct key access.
            scavenger_mode_active = node.get("scavenger_mode_active", False)
            log.info("[datastore] get_scavenger_status nodeid=%s scavenger_mode_active=%s",
                     nodeid, scavenger_mode_active)
            return scavenger_mode_active
        else:
            log.warning("[datastore] get_scavenger_status nodeid=%s not found in nodes collection",
                        nodeid)
            return None

    def set_scavenger_status(self, nodeid, scavenger_mode_status):
        """update a jobs start_time given jobid"""
        with self.client.start_session() as session:
            self._nodes.update_one({
                'nodeid': nodeid
            }, 
            {
                '$set': {'scavenger_mode_active': scavenger_mode_status}
            },
            upsert=False, session=session)
        
        return (0, "updated scavenger_mode_status successfully")
    
    def schedule_task(self, task: LeotestTask):
        """Persist a new task in MongoDB."""

        document = task.document()
        taskid = document['taskid']
        log.info("[datastore] schedule_task taskid=%s runid=%s jobid=%s nodeid=%s type=%s ttl_secs=%s",
                 taskid, document.get('runid'), document.get('jobid'),
                 document.get('nodeid'), document.get('task_type'), document.get('ttl_secs'))
        with self.client.start_session() as session:
            # NOTE: query uses "id" historically but the document stores "taskid"
            exists = self._tasks.find_one({"taskid": taskid}, session=session)
            if exists:
                log.warning("[datastore] schedule_task DUPLICATE taskid=%s already exists", taskid)
                return (1, 'task with the given id exists')
            self._tasks.insert_one(document, session=session)

        log.info("[datastore] schedule_task inserted taskid=%s", taskid)
        return (0, "task successfully scheduled")


    def get_tasks(self, taskid=None, runid=None, jobid=None, nodeid=None):
        """get tasks"""

        query={}
        
        if taskid:
            query["taskid"] = taskid 

        if runid:
            query["runid"] = runid

        if jobid:
            query["jobid"] = jobid

        if nodeid:
            query["nodeid"] = nodeid 
        
        with self.client.start_session() as session:
            tasks = []
            res = self._tasks.find(query, session=session)

            for task in res:        
                task.pop('_id')
                status = task['status']
                task.pop('status')
                task.pop('expire_at')
                taskobj = LeotestTask(**task)
                taskobj.set_status(status) 
                tasks.append(taskobj.document_proto_compatible())
            
            return tasks

    def update_task(self, taskid, status):
        """update task"""

        with self.client.start_session() as session: 
            exists = self._tasks.find_one({"taskid": taskid}, session=session)

            if not exists:
                return (1, 'task with given id does not exist')
            
            self._tasks.update_one({
                'taskid': taskid
            }, {
                '$set': {'status': status}
            },
            upsert=False, session=session)
        
        return (0, "updated task successfully")

        

# user = LeotestUser(id='test-user', 
#                     name='test user', 
#                     role=LeotestUserRoles.ADMIN,
#                     team='Project Leopard - MSRI')

# userNew = LeotestUser(id='test-user', 
#                     name='test user', 
#                     role=LeotestUserRoles.NODE,
#                     team='Project Leopard - MSRI')


# job_params = {
#     "mode": "docker",
#     "deploy": "repository=hello-world;tag=latest",
#     "execute": "image=hello-world",
#     "finish": ""
# }

# job = LeotestJobCron(jobid='test-job', 
#                     nodeid="test-node", 
#                     job_params=job_params)

# jobNew = LeotestJobCron(jobid='test-job', 
#                     nodeid="test-node", 
#                     job_params=job_params,
#                     minute='*/5')

# db = LeotestDatastoreMongo()



# print('allocating job')
# db.add_job(job)

# print('fetching jobs on test-node')
# print(db.get_jobs_by_nodeid('test-node'))


# print('get job by jobid')
# print(db.get_job_by_id('test-job'))

# print('modifying user')
# db.modify_job(jobNew)

# print('fetching jobs on test-node')
# print(db.get_jobs_by_nodeid('test-node'))

# print('deleting job')
# db.delete_job(jobNew)

# print('fetching jobs on test-node')
# print(db.get_jobs_by_nodeid('test-node'))

# print('inserting user')
# db.add_user(user)
# print('getting user')
# print(db.get_user('test-user').document())
# print('modifying user')
# db.modify_user(userNew)
# print('getting user')
# print(db.get_user('test-user').document())
# print('deleteing user')
# db.delete_user(userNew)
# print('getting user')
# print(db.get_user('test-user').document())
