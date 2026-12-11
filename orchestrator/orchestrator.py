'''
Contains code for running the orchestrator, defines all the API functionalities used by the users and the nodes to interact with the orchestrator.

'''

import grpc
import logging
import hashlib
import os
from functools import wraps
from concurrent import futures

from jose import JWTError, jwt
from datetime import datetime, timedelta
from dateutil.parser import parse as datetimeParse
from google.protobuf.json_format import MessageToDict

from orchestrator.datastore import LeotestDatastoreMongo, NODE_MODE_ACTIVE
from common.utils import time_now

import common.leotest_pb2_grpc as pb2_grpc
import common.leotest_pb2 as pb2

from common.job import LeotestTask, LeotestJobCron, LeotestJobAtq, LeotestRun,\
    check_schedule_conflict_list, check_schedule_conflict_range, find_empty_slot_till_job_end,\
    get_event_list_from_job_list
from common.user import LeotestUser, LeotestUserRoles
from common.node import LeotestNode
from common.trigger import verify_trigger_default
from common import config as cfg
from common import job_events as je
from common import bandwidth_policy as bwp
from orchestrator.reconciler import JobReconciler
from orchestrator.access_observer import AccessObserver, held_job_ids
from common import access_policy as ap
from common import research_access as ra

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(filename)s:%(lineno)s %(thread)d %(levelname)s %(message)s")

log = logging.getLogger(__name__)

from common import config as cfg

# BUG FIX: os.getenv returns None when not set; calling .strip() on None crashes at import time.
LEOSCOPE_NODE_ADMIN_USERID = cfg.NODE_ADMIN_USERID

class CheckToken(object):
    """Decorator that parses the gRPC headers to fetch the access token (either 
    the static access token or the JWT token). Thereafter, it verifies whether 
    the access token is valid or not. If it is valid, it sets the ``userid`` and 
    the ``role`` (after fetching it from the datastore) in the gRPC context. If the
    access token verification fails, it raises an ``UNAUTHENTICATED`` status code.
    """
    def __init__(self, empty_response_cls, grpc_status_code=grpc.StatusCode.UNAUTHENTICATED, grpc_details=""):
        self._empty_rsp_cls = empty_response_cls
        self._status = grpc_status_code
        self._details = grpc_details

    def __call__(self, f):
        @wraps(f)
        def wrapped_function(slf, request, context):
            meta = context.invocation_metadata()
            creds = {'userid': None, 'access_token': None, 'jwt_access_token': None}
            for item in meta:
                if item[0] == "x-leotest-access-token":
                    creds['access_token'] = item[1]
                
                if item[0] == "x-leotest-userid":
                    creds['userid'] = item[1]

                if item[0] == "x-leotest-jwt-access-token":
                    creds['jwt_access_token'] = item[1]   

            log.info('[CheckToken] %s' % str(creds))

            # if JWT token is present 
            if creds['jwt_access_token']:
                ret = slf.verify_jwt(creds['jwt_access_token'])
                if ret:
                    userid, role = ret 
                    log.info('[CheckToken] setting context: userid=%s role=%s' 
                            % (userid, role))
                    context.creds_userid = userid
                    context.creds_role = role
                    return f(slf, request, context)

            # otherwise, if userid and access_token is present 
            if creds['userid'] and creds['access_token']:
                # use this if you want to update the context and pass some data to the method handler
                # context.user_by_token = "sample_user" 

                # verify role and set context 
                role = slf.verify_user(creds['userid'], 
                                        creds['access_token'])
                if role is not None:
                    log.info('[CheckToken] setting context: userid=%s role=%s' 
                            % (creds['userid'], role))
                    context.creds_userid = creds['userid']
                    context.creds_role = role
                    return f(slf, request, context)
            
            context.set_code(self._status)
            context.set_details(self._details)
            return self._empty_rsp_cls()
        return wrapped_function

class LeotestOrchestratorGrpc(pb2_grpc.LeotestOrchestrator):
    """Implementation of the gRPC service exposed by the orchestrator. The class
    implements all the rpc's defined in the `common/leotest.proto` protocol 
    definition. Incoming rpc requests are verified by :class:`CheckToken` 
    before being invoked. 

    :param db_server: Hostname of the MongoDB database server, defaults to 'localhost'
    :type db_server: str, optional
    :param db_port: Port number of the MongoDB database server, defaults to 27017
    :type db_port: int, optional
    :param db_name: Name of the database, defaults to 'leotest'
    :type db_name: str, optional
    :param admin_access_token: Static access token to use to initialize the 
        `admin` username, defaults to 'leotest-access-token'
    :type admin_access_token: str, optional
    :param jwt_secret: JWT secret to use for authenticating the gRPC requests, defaults to ''
    :type jwt_secret: str, optional
    :param jwt_algo: JWT algorithm to use for authenticating the gRPC requests, defaults to ''
    :type jwt_algo: str, optional
    """
    def __init__(self, db_server=cfg.MONGO_HOST, db_port=cfg.MONGO_PORT, 
                 db_name=cfg.MONGO_DB, admin_access_token='leotest-access-token',
                 jwt_secret='', jwt_algo=''):
        """Constructor for the orchestartor's gRPC service.

        :param db_server: hostname of the MongoDB database server, defaults to 'localhost'
        :type db_server: str, optional
        :param db_port: port number of the MongoDB database server, defaults to 27017
        :type db_port: int, optional
        :param db_name: name of the database, defaults to 'leotest'
        :type db_name: str, optional
        :param admin_access_token: static access token to use to initialize the 
            `admin` username, defaults to 'leotest-access-token'
        :type admin_access_token: str, optional
        :param jwt_secret: JWT secret to use for authenticating the gRPC requests, defaults to ''
        :type jwt_secret: str, optional
        :param jwt_algo: JWT algorithm to use for authenticating the gRPC requests, defaults to ''
        :type jwt_algo: str, optional
        """
        self.db = LeotestDatastoreMongo(
            server=db_server, port=db_port, database=db_name, 
            admin_access_token=admin_access_token)
        
        self.jwt_secret = jwt_secret
        self.jwt_algo = jwt_algo

    @CheckToken(pb2.message_heartbeat_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def report_heartbeat(self, request, context):
        """RPC routine to register a heartbeat with the orchestrator. 

        :param request: gRPC request message for ``report_heartbeat``
        :type request: :class:`pb2.message_heartbeat`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: ``received`` is set to ``True`` if successful else ``False``
        :rtype: :class:`pb2.message_heartbeat_response`
        """        
        nodeid = request.nodeid
        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        log.debug("[heartbeat] userid=%s nodeid=%s role=%s", _userid, nodeid, _role_name)

        if nodeid == _userid:
            self.db.mark_node(nodeid)
            if request.HasField('timezone') and je.is_valid_timezone(request.timezone):
                self.db.set_node_timezone(nodeid, request.timezone)
            self._promote_if_activating(nodeid)
            log.info("[heartbeat] OK nodeid=%s", nodeid)
            result = {'received': True}
        else:
            log.warning("[heartbeat] REJECTED nodeid=%s does not match auth userid=%s",
                        nodeid, _userid)
            result = {'received': False}
        return pb2.message_heartbeat_response(**result)

    def _promote_if_activating(self, nodeid):
        """A node that an admin is activating has joined: it is active from now on.

        Never fails the heartbeat: the service mode is bookkeeping on top of it.
        """
        try:
            if self.db.promote_activating_node(nodeid, time_now()):
                log.info("[heartbeat] nodeid=%s joined after activation was requested: now ACTIVE",
                         nodeid)
        except Exception:
            log.exception("[heartbeat] could not update the service mode of nodeid=%s", nodeid)

    def _node_paused(self, nodeid):
        """True while ``nodeid`` is on standby or still activating. Unknown means active."""
        try:
            return self.db.get_node_service_mode(nodeid) != NODE_MODE_ACTIVE
        except Exception:
            log.exception("[service-mode] could not read the mode of nodeid=%s; treating it as active",
                          nodeid)
            return False

    @staticmethod
    def _is_private_node(node_doc):
        """A node listed only to admins: its provider says "private".

        The website leaves these out of everyone else's node list, so this is
        the same rule, applied where an API caller cannot step around it.
        """
        return "private" in str((node_doc or {}).get('provider') or '').lower()

    def _scheduling_refusal(self, userid, role, nodeid, what="node"):
        """Why ``userid`` may not schedule on ``nodeid`` right now, or ``None``.

        The website greys these nodes out, but anyone with a token can call the
        orchestrator directly, so every rule the scheduling page applies is
        applied here as well: the node exists, its owner has not paused it, it
        is not on standby, and a private node is only for its owner and admins.
        """
        node_doc = self._node_document_for_auth(nodeid)
        if not node_doc:
            return '%s with given id does not exist' % ('server node' if what == "server" else 'node')
        if self._is_private_node(node_doc) and not self._can_manage_node(userid, role, nodeid):
            return ('%s %s is private: only its owner and LEOScope admins can schedule on it'
                    % (what, nodeid))
        if not node_doc.get('scheduling_enabled', True):
            return ('server node is inactive for scheduling by its owner' if what == "server"
                    else 'node is inactive for scheduling by its owner')
        if self._node_paused(nodeid):
            if what == "server":
                return 'server node %s is on standby and cannot run experiments' % nodeid
            return ('node %s is on standby: its Starlink service is paused, so it '
                    'cannot run experiments until LEOScope activates it. See Node '
                    'availability to sponsor its activation.' % nodeid)
        return None

    def _is_admin_caller(self, userid, role):
        return role == LeotestUserRoles.ADMIN.value or self._is_leoscope_node_admin(userid)

    def _access_refusal(self, userid, role, nodeid, job_type, schedule, start_date, end_date, length_secs):
        """Why research access or the fair share refuses this experiment, or ``None``.

        Two rules, each switched on by the admins on the website:

        * research access (:mod:`common.research_access`): the owner must be a
          contributor, have active paid access (their group's or their own),
          be covered by the transition, or be in an exempt group, on the day
          the experiment first runs. A node's owner may always use their own
          node;
        * fair share: on a fully booked day, a group may not schedule more than
          an equal share of the node's day (checked for the next few days; the
          access observer looks after the days after).

        Admins are never refused. When research access is required but cannot
        be checked (a database error), the experiment is refused: nobody gets
        in because a check failed. A fair-share calculation that fails lets the
        experiment through and is logged; the observer pauses it if needed.
        """
        if self._is_admin_caller(userid, role):
            return None
        try:
            settings = self.db.get_access_settings()
            if not (settings['access_required'] or settings['fair_share_enabled']):
                return None
            now = time_now()
            facts = self.db.research_access_facts(now, settings)
        except Exception:
            log.exception("[schedule_job] could not read research access for userid=%s nodeid=%s; refusing",
                          userid, nodeid)
            return ('LEOScope could not check your research access just now, so the experiment was not '
                    'scheduled. Please try again in a minute.')
        if ra.normalise_userid(userid) in facts.admins:
            return None
        group_id = facts.group_of(userid)
        if group_id in facts.exempt_groups:
            return None

        try:
            first = max(now, je.parse_utc(start_date))
        except (TypeError, ValueError, OverflowError):
            first = now
        node_doc = self._node_document_for_auth(nodeid) or {}
        if settings['access_required']:
            source = facts.decide(userid, first, node_owner=node_doc.get('owner'))
            if source == ra.SOURCE_NONE:
                return ra.no_access_message(group_id, ra.has_credits(facts, userid))

        if settings['fair_share_enabled']:
            try:
                profile = self.db.get_node_profile(nodeid) or {}
                zone = profile.get('timezone') or 'UTC'
                new_spec = ap.job_spec({'id': 'new', 'nodeid': nodeid, 'userid': userid, 'group_id': group_id,
                                        'type': job_type, 'schedule': schedule, 'start_date': start_date,
                                        'end_date': end_date, 'length_secs': length_secs})
                others = [ap.job_spec(doc, exempt=(ra.normalise_userid(doc.get('userid')) in facts.admins
                                                   or doc.get('group_id') in facts.exempt_groups))
                          for doc in self.db.list_jobs_for_access() if doc.get('nodeid') == nodeid]
                today = now.replace(hour=0, minute=0, second=0, microsecond=0)
                days = [ap.day_of(today + timedelta(days=i)) for i in range(ap.FAIR_SHARE_HORIZON_DAYS)]
                held = {(hold['jobid'], hold['day']) for hold in
                        self.db.active_holds([spec['jobid'] for spec in others], from_day=days[0])}
                return ap.schedule_refusal(new_spec, others, days, now, zone=zone, held=held)
            except Exception:
                log.exception("[schedule_job] could not check the fair share for userid=%s nodeid=%s; "
                              "letting the experiment through", userid, nodeid)
        return None

    @CheckToken(pb2.message_update_global_config_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def update_global_config(self, request, context):
        """Update global configuration for the testbed. Only users with an 
        ``ADMIN`` role can invoke the RPC. For users having roles other than 
        ``ADMIN``, the config is not updated and the ``state`` is set to ``1``
        in the response message. 

        :param request: gRPC request message for ``update_global_config``
        :type request: :class:`pb2.message_update_global_config`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: Response indicating response state and a detailed message. 
            ``state==0`` implies that the request is successful. ``state==1`` implies 
            that there was some error encountered while processing the request. 
            ``message`` field contains a detailed message in all cases.
        :rtype: :class:`pb2.message_update_global_config_response`
        """
        log.info("[update_global_config]")

        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        if _role == LeotestUserRoles.ADMIN.value:
            config = MessageToDict(request.config) 
            log.info(config)
            state, msg = self.db.update_config(config)
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        result = {
            'state': state,
            'message': msg
        }
        return pb2.message_update_global_config_response(**result)

    @CheckToken(pb2.message_get_global_config_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def get_global_config(self, request, context):
        """Get global configuration for the testbed.

        :param request: gRPC request message for ``get_global_config``
        :type request: :class:`pb2.message_get_global_config`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: Returns the global config of the testbed.
        :rtype: :class:`pb2.message_get_global_config_response`

        .. todo::
            Allow only users with ``ADMIN`` or ``NODE`` role to access the rpc
        """        
        log.info("[get_global_config]")
        
        state, config = self.db.get_config()
        config.pop('_id')
        config.pop('id')
        result = {
            'config': config
        }

        log.info(result)
        return pb2.message_get_global_config_response(**result)

    @CheckToken(pb2.message_register_user_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def register_user(self, request, context):
        """Register a user on LEOScope. Only users with ``ADMIN`` role can 
        register a user. 

        :param request: gRPC request message for ``register_user``
        :type request: :class:`pb2.message_register_user`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: Returns a response message consisting of ``state`` and ``message``.
            ``state`` is set to ``0`` if the request has succeeded, else ``1``. 
            ``message`` contains the detailed message in all cases.
        :rtype: :class:`pb2.message_register_user_response`
        """
        # pb2.leopard_node_state.Name(request.state)
        id = request.id
        name = request.name
        role = request.role
        team = request.team

        role_name = pb2.user_roles.Name(role)

        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        log.info("[register_user] id=%s name=%s role=%s team=%s" 
                                % (id, name, role_name, team))

        if _role == LeotestUserRoles.ADMIN.value:
            hl = hashlib.sha256()
            hl.update(id.encode('utf-8'))
            hl.update(name.encode('utf-8'))
            hl.update(team.encode('utf-8'))
            access_token = hl.hexdigest()
            state, msg = self.db.add_user(
                LeotestUser(id, name, role, team, static_access_token=access_token))

            if state == 0:
                msg += " access_token=%s" % access_token
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        log.info("[register_user_response] id=%s state=%s message=%s" % (id, state, msg))
        result = {
            'state': state,
            'message': msg
        }
        
        return pb2.message_register_user_response(**result)
    
    @CheckToken(pb2.message_get_user_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def get_user(self, request, context):
        """Get a user with a given ``userid``.

        :param request: gRPC request message for ``get_user``
        :type request: :class:`pb2.message_get_user`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the user with the given ``userid`` exists, ``exists`` is set 
            to ``True`` and the message contains user information such as 
            ``userid``, ``name``, ``role``, ``team``.
        :rtype: :class:`pb2.message_get_user_response`
        """
        userid = request.userid
        log.info("[get_user] id=%s" % (userid))
        user = self.db.get_user(userid) 
        if user:
            result = {
                'exists': True,
                'id': user.id,
                'name': user.name,
                'role': user.role,
                'team': user.team
            }
        else:
            result = {
                'exists': False,
                'id': '',
                'name': '',
                'role': 'USER',
                'team': ''
            }

        log.info("[get_user_response] id=%s exists=%s name=%s role=%s team=%s" 
                                    % (userid, 
                                    str(result['exists']), 
                                    result['name'],
                                    result['role'],
                                    result['team']))
        return pb2.message_get_user_response(**result)

    @CheckToken(pb2.message_modify_user_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def modify_user(self, request, context):
        """Modify a user with a given ``userid``.

        :param request: gRPC request message for ``modify_user``
        :type request: :class:`pb2.message_modify_user`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the user with the given ``userid`` exists, ``state`` is set 
            to ``1`` else it is set to ``0``. In both cases ``message`` contains
            detailed information about the result. 
        :rtype: :class:`pb2.message_modify_user_response`
        """
        id = request.id
        name = request.name
        role = request.role
        team = request.team
        role_name = pb2.user_roles.Name(role)

        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name
        
        log.info("[modify_user] id=%s with params name=%s role=%s team=%s" 
                                    % (id, name, role_name, team))
        if _role == LeotestUserRoles.ADMIN.value:
            state, msg = self.db.modify_user(LeotestUser(id, name, role, team)) 
        
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        result = {
            'state': state,
            'message': msg
        }
        return pb2.message_modify_user_response(**result)

    @CheckToken(pb2.message_delete_user_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def delete_user(self, request, context):
        
        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        if _role == LeotestUserRoles.ADMIN.value:
            userid = request.userid
            log.info("[delete_user] id=%s " % (userid))
            state, msg = self.db.delete_user(LeotestUser(userid, '', '', '')) 
        
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        result = {
            'state': state,
            'message': msg
        }
        return pb2.message_delete_user_response(**result)

    @CheckToken(pb2.message_submit_access_request_response,
                grpc.StatusCode.UNAUTHENTICATED,
                "Invalid token")
    def submit_access_request(self, request, context):
        """Persist a website access request in the users collection."""
        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        if _role == LeotestUserRoles.ADMIN.value:
            state, msg = self.db.submit_access_request({
                'email': request.email,
                'full_name': request.full_name,
                'organisation': request.organisation,
                'request_role': request.request_role,
                'signature': request.signature,
                'accepted_eula': request.accepted_eula,
                'eula_version': request.eula_version,
                'signed_at': request.signed_at,
                'signed_pdf': request.signed_pdf,
                'pdf_filename': request.pdf_filename,
                'signup_token_hash': request.signup_token_hash,
                'signup_token_created_at': request.signup_token_created_at,
                'signup_token_expires_at': request.signup_token_expires_at,
            })
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        return pb2.message_submit_access_request_response(
            state=state, message=msg)

    @CheckToken(pb2.message_update_access_request_email_status_response,
                grpc.StatusCode.UNAUTHENTICATED,
                "Invalid token")
    def update_access_request_email_status(self, request, context):
        """Update website access request email delivery status."""
        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        if _role == LeotestUserRoles.ADMIN.value:
            state, msg = self.db.update_access_request_email_status(
                request.email, request.email_status, request.status_at)
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        return pb2.message_update_access_request_email_status_response(
            state=state, message=msg)

    @CheckToken(pb2.message_get_registration_invite_response,
                grpc.StatusCode.UNAUTHENTICATED,
                "Invalid token")
    def get_registration_invite(self, request, context):
        """Return non-sensitive fields for a one-time signup link."""
        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        if _role == LeotestUserRoles.ADMIN.value:
            state, msg, invite = self.db.get_registration_invite(
                request.signup_token_hash)
            if state == 0 and invite:
                access_request = invite.get('access_request', {})
                expires_at = invite.get('signup_token_expires_at')
                if isinstance(expires_at, datetime):
                    expires_at = expires_at.isoformat()

                return pb2.message_get_registration_invite_response(
                    exists=True,
                    email=invite.get('id', ''),
                    full_name=access_request.get('full_name') or invite.get('name', ''),
                    organisation=access_request.get('organisation', ''),
                    request_role=access_request.get('role', ''),
                    expires_at=expires_at or '',
                    state=state,
                    message=msg)
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        return pb2.message_get_registration_invite_response(
            exists=False,
            email='',
            full_name='',
            organisation='',
            request_role='',
            expires_at='',
            state=state,
            message=msg)

    @CheckToken(pb2.message_activate_signup_user_response,
                grpc.StatusCode.UNAUTHENTICATED,
                "Invalid token")
    def activate_signup_user(self, request, context):
        """Activate a pending website access request as a signed-up user."""
        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name

        if _role == LeotestUserRoles.ADMIN.value:
            state, msg = self.db.activate_signup_user(
                request.signup_token_hash,
                request.email,
                request.name,
                request.team,
                request.password_hash,
                request.role,
                request.signup_token_used_at)
        else:
            state = 1
            msg = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        return pb2.message_activate_signup_user_response(
            state=state, message=msg)
    
    def verify_user(self, userid, access_token):
        """Given ``userid`` and ``access_token`` verify and return the user role.

        :param userid: Userid 
        :type userid: str
        :param access_token: The access token, either static access token or 
            JWT access token
        :type access_token: str
        :return: If the access token is valid, return the user role, else None
        :rtype: int or None
        """

        log.info("[verify_user] id=%s access_token=%s" % (userid, access_token))
        user = self.db.get_user(userid) 

        if user:
            _static_access_token = user.static_access_token
            _access_token = user.access_token
            
            log.info("[verify_user] userid=%s found and has following tokens: " 
                     "static=%s dynamic=%s" 
                     % (userid, _static_access_token, _access_token))

            if _static_access_token == access_token or _access_token == access_token:
                log.info("[verify_user] user validated: userid=%s access_token=%s role=%s" 
                                        % (userid, access_token, user.role))
                return user.role 
            else:
                log.info("[verify_user] userid=%s invalid access token" % userid)
                return None 
        else:
            log.info("[verify_user] userid=%s not found" % userid)
            return None 
    
    def verify_jwt(self, jwt_access_token):
        """Given JWT access token, verify the token and get ``userid``, ``role``

        :param jwt_access_token: JWT access token
        :type jwt_access_token: str
        :return: Returns userid and user role
        :rtype: (str, :class:`LeotestUserRoles`)
        """        

        log.info("[verify_jwt] jwt_access_token=%s" % (jwt_access_token))
        try:
            payload = jwt.decode(jwt_access_token, 
                                self.jwt_secret, algorithms=[self.jwt_algo])
            
            userid = payload.get("userid")
            user = self.db.get_user(userid)
            if user:
                log.info("[verify_jwt] user validated: userid=%s role=%s" 
                                        % (userid, user.role))
                return userid, user.role 
            else:
                log.info("[verify_jwt] userid=%s not found" % userid)
                return None

        except JWTError as e:
            log.info("[verify_jwt] exception=%s" % str(e))
            return None 

    def _node_document_for_auth(self, nodeid):
        nodes = self.db.get_nodes(nodeid=nodeid, active=False)
        return nodes[0] if nodes else None

    def _is_leoscope_node_admin(self, userid):
        return bool(
            userid and userid.strip().lower() == LEOSCOPE_NODE_ADMIN_USERID
        )

    @staticmethod
    def _same_user(left, right):
        """Compare two userids. They are email addresses, so case does not count."""
        return bool(left) and bool(right) and str(left).strip().lower() == str(right).strip().lower()

    def _can_manage_node(self, userid, role, nodeid):
        """Who may change a node: an admin, or that one node's owner.

        Node management has exactly two kinds of caller. An admin manages every
        node. Everyone else manages the nodes whose ``owner`` is them, and no
        others -- the check is against the node's own record, so it is the
        ownership of *this* node that decides, not the caller's role number. A
        privileged contributor who does not own the node gets nothing, which is
        the point: before this, any USER_PRIV could pause or re-limit a node
        belonging to somebody else.

        The one other caller is the node's own agent, which signs in as itself
        and writes its heartbeat, timezone and public IP through update_node.
        """
        if role == LeotestUserRoles.ADMIN.value:
            return True

        if self._is_leoscope_node_admin(userid):
            return True

        if role == LeotestUserRoles.NODE.value and self._same_user(nodeid, userid):
            return True

        node = self._node_document_for_auth(nodeid)
        return bool(node) and self._same_user(node.get('owner'), userid)

    # Machine identities read every job and run: a node fetches the jobs
    # scheduled on it, and in server mode the runs of a client on another node.
    _GLOBAL_READ_ROLES = (
        LeotestUserRoles.ADMIN.value,
        LeotestUserRoles.NODE.value,
        LeotestUserRoles.NODE_PRIV.value,
    )

    def _has_global_read(self, userid, role):
        return role in self._GLOBAL_READ_ROLES or self._is_leoscope_node_admin(userid)

    def _readable_group_id(self, userid):
        """The group whose records ``userid`` may read, or ``None``.

        A supervisor always reads their group's records. A member reads their
        colleagues' only once the supervisor has turned that on for the group.
        """
        membership = self.db.get_group_membership(userid)
        if not membership:
            return None
        group_id = membership['group_id']
        if membership.get('group_role') == 'supervisor' or self.db.members_see_each_other(group_id):
            return group_id
        return None

    def _can_read_record(self, userid, role, owner, group_id, nodeid=None):
        """Who may read a job or a run: global readers, its owner, its group's
        supervisor (and its members, if the supervisor allows), and whoever
        manages the node it runs on.

        ``group_id`` is the group stamped on the record when it was created, so a
        member who later leaves keeps access to nothing but their own records,
        and the group keeps what was made while they were in it.
        """
        if self._has_global_read(userid, role):
            return True
        if self._same_user(owner, userid):
            return True
        if group_id and group_id == self._readable_group_id(userid):
            return True
        return bool(nodeid) and self._can_manage_node(userid, role, nodeid)

    def _can_cancel_job(self, userid, role, owner, group_id):
        """Who may delete a job: an admin, its owner, or the supervisor of its group."""
        if role == LeotestUserRoles.ADMIN.value:
            return True
        if self._same_user(owner, userid):
            return True
        if not group_id:
            return False
        membership = self.db.get_group_membership(userid)
        return bool(membership) and membership.get('group_id') == group_id \
            and membership.get('group_role') == 'supervisor'

    def _can_reschedule_job(self, userid, role, job):
        """Who may move a job: whoever may cancel it, and the node it runs on.

        The node is the usual caller -- it moves its own jobs out of the way
        when scavenger mode evicts them -- so a node may move the jobs on
        itself and no others.
        """
        if self._is_leoscope_node_admin(userid):
            return True
        if role in (LeotestUserRoles.NODE.value, LeotestUserRoles.NODE_PRIV.value):
            return self._same_user(job.nodeid, userid)
        access = self.db.get_job_access(job.jobid) or {}
        return self._can_cancel_job(userid, role, access.get('userid') or job.userid,
                                    access.get('group_id'))

    @CheckToken(pb2.message_schedule_job_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def schedule_job(self, request, context):
        """Schedule on a job LEOScope. The RPC call has the following flow:
            - Verify if there a conflict with the existing jobs on the ``nodeid``.
            - If ``server`` is specified, verify if there is a conflict with 
                existing jobs on ``server``.
            - If trigger is specified, verify the trigger syntax.
            - If all is good, write the job schedule to the database.

        :param request: gRPC request message for ``schedule_job``
        :type request: :class:`pb2.message_schedule_job`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the job is scheduled successfully, ``state`` is set 
            to ``0`` else it is set to ``1``. In both cases ``message`` contains
            detailed information about the result.  
        :rtype: :class:`pb2.message_schedule_job_response`
        """

        userid = context.creds_userid
        role = context.creds_role

        state = 1
        msg = "unknown error"
        schedule_conflict = False
        warnings = []

        id = request.id
        nodeid = request.nodeid 
        _type = request.type 
        type_name = pb2.job_type.Name(_type)
        params = MessageToDict(request.params)
        schedule = request.schedule
        start_date = request.start_date 
        end_date = request.end_date 
        length_secs = request.length_secs
        overhead = request.overhead
        server = request.server if request.HasField('server') else None
        trigger = request.trigger if request.HasField('trigger') else None
        config = request.config

        log.info("[schedule_job] userid=%s jobid=%s nodeid=%s type=%s params" 
            "\{mode=%s deploy=%s execute=%s finish=%s\} schedule=%s"
            " start_date=%s end_date=%s length_secs=%d overhead=%s server=%s trigger=%s"
            % (userid, id, nodeid, type_name, params['mode'], params['deploy'], 
                params['execute'], params['finish'], schedule, 
                start_date, end_date, length_secs, overhead, server, trigger))

        # print(id, nodeid, type_name, params, schedule) 
        if type_name.lower() == "cron" or type_name.lower() == "atq":
            refusal = self._scheduling_refusal(userid, role, nodeid)
            if refusal is None and server:
                refusal = self._scheduling_refusal(userid, role, server, what="server")
            if refusal is None:
                refusal = self._access_refusal(userid, role, nodeid, type_name.lower(), schedule,
                                               start_date, end_date, length_secs)
            if refusal is not None:
                log.info("[schedule_job] REFUSED userid=%s jobid=%s nodeid=%s server=%s: %s",
                         userid, id, nodeid, server, refusal)
                return pb2.message_schedule_job_response(**{
                    'state': 1,
                    'message': refusal
                })

            if overhead==True:
                jobs = []
                exists1 = None 
                exists2 = None
                # check schedule conflict with existing jobs on the node and server
                exists1, jobs_nodeid = self.db.get_jobs_by_nodeid(nodeid=nodeid)
                if exists1:
                    jobs.extend(jobs_nodeid)
                
                if server:
                    exists2, jobs_server = self.db.get_jobs_by_nodeid(nodeid=server)
                    if exists2:
                        jobs.extend(jobs_server)
                        
                if exists1 or exists2:
                    log.info("[schedule_job][jobid=%s][nodeid=%s][type=%s]" 
                            " existing jobs found. Checking conflicts..." 
                            % (id, nodeid, type_name))

                    log.debug("[schedule_job] existing jobs for nodeid=%s: %s", nodeid, jobs)
                    job_list = []
                    for job in jobs:
                        if job.overhead==True:
                            if job.type.lower() == 'cron':
                                cron = job.get_cron_string()
                            else:
                                cron = ''
                            res = {
                                'id': job.jobid,
                                'nodeid': job.nodeid,
                                'type': job.type.lower(),
                                'params': job.job_params,
                                'cron': cron,
                                'start': job.start_date,
                                'end': job.end_date, 
                                'length': job.length_secs
                            }
                            job_list.append(res)

                    curr_job = {
                        'type': type_name.lower(),
                        'cron': schedule,
                        'start': start_date,
                        'end': end_date,
                        'length': length_secs
                    }

                    conflicts = check_schedule_conflict_list(curr_job, job_list)

                    if len(conflicts) > 0:
                        log.info("[schedule_job][jobid=%s][nodeid=%s][type=%s]" 
                            " conflicts with existing jobs found. Aborting." 
                            % (id, nodeid, type_name))
                        msg = "schedule conflict:"
                        for i, conflict in enumerate(conflicts):
                            sched = conflict['sched']
                            conflict_range = conflict['range']
                            msg += "<%d, jobid=%s, cron='%s', start=%s, end=%s,"\
                                    "conflict_start=%s, conflict_end=%s>"\
                                    % (i, sched['id'], sched['cron'], 
                                        sched['start'], sched['end'], 
                                        conflict_range['start'], conflict_range['end'])
                        
                        state = 1
                        schedule_conflict = True

            
            if not schedule_conflict:
                log.info("[schedule_job][jobid=%s][nodeid=%s][type=%s]" 
                        " no conflicts with existing jobs found. Attempting to schedule." 
                        % (id, nodeid, type_name))
                
                valid = True 
                if trigger != None:
                    # verify sanity of trigger 
                    valid, err_msg = verify_trigger_default(trigger)
                    if not valid:
                        # send error message 
                        state = 1 
                        msg = err_msg
                
                if valid:
                    if type_name.lower() == 'cron':
                        job = LeotestJobCron(jobid=id, 
                                            nodeid=nodeid, 
                                            userid=userid,
                                            job_params=params,
                                            start_date=start_date, 
                                            end_date=end_date, 
                                            length_secs=length_secs,
                                            overhead=overhead,
                                            server=server,
                                            trigger=trigger,
                                            config=config)
                        job.set_schedule_cron(schedule)
                    
                    else:
                        job = LeotestJobAtq(jobid=id, 
                                            nodeid=nodeid, 
                                            userid=userid,
                                            job_params=params,
                                            start_date=start_date, 
                                            end_date=end_date, 
                                            length_secs=length_secs,
                                            overhead=overhead,
                                            server=server,
                                            trigger=trigger,
                                            config=config)
                    log.info("[schedule_job] adding job to datastore: jobid=%s", id)
                    job.created_at = datetime.utcnow()
                    state, msg = self.db.add_job(job)
                    if state == 0:
                        warnings = self._record_schedule_outcome(id, nodeid, userid, config)

        result = {
            'state': state,
            'message': msg,
            'warnings': warnings
        }
        return pb2.message_schedule_job_response(**result)

    @CheckToken(pb2.message_reschedule_job_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def reschedule_job_nearest(self, request, context):
        """Reschedule a job to the nearest empty slot. The rpc receives 
        a ``jobid`` and a ``start_time`` and an ``end_time`` and searchers for 
        the nearest empty slot that is large enough for the job to "fit", that is,
        the time length of the free slot is greater than or equal to the job
        length. 

        :param request: gRPC request message for ``reschedule_job_nearest``
        :type request: :class:`pb2.message_reschedule_job`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the job has been rescheduled, ``rescheduled`` is set 
            to ``0`` else it is set to ``1``. In both cases ``message`` contains
            detailed information about the result. 
        :rtype: :class:`pb2.message_reschedule_job_response`
        """
        state = False
        msg = "unknown error"
        schedule_conflict = False
        jobid = request.jobid 
        start_time = datetimeParse(request.starttime)
        end_time = datetimeParse(request.endtime)
        log.info("[reschedule_job_nearest] jobid=%s" % (jobid))
        exists, job = self.db.get_job_by_id(jobid)

        if exists and not self._can_reschedule_job(context.creds_userid, context.creds_role, job):
            log.warning("[reschedule_job_nearest] REFUSED userid=%s may not move jobid=%s",
                        context.creds_userid, jobid)
            return pb2.message_reschedule_job_response(
                rescheduled=False, message="not allowed to reschedule this job")

        if exists:
            nodeid = job.nodeid
            job_type = job.type 
            length = int(job.length_secs)
            log.info("[reschedule_job_nearest] jobid=%s type=%s nodeid=%s" 
                                                % (jobid, job_type, nodeid))
            if job_type == 'atq':
                log.info('working with job type atq')
                exists, node_jobs = self.db.get_jobs_by_nodeid(nodeid=nodeid)
                if exists:
                    log.info('[reschedule_job_nearest] jobs exist, finding nearest empty slot')
                    job_list = []
                    for node_job in node_jobs:
                        if node_job.jobid == job.jobid:
                            continue 
                        if node_job.type == 'cron':
                            cron = node_job.get_cron_string()
                        else:
                            cron = ''

                        job_list.append({
                            'start': node_job.start_date,
                            'end': node_job.end_date,
                            'cron': cron,
                            'length': node_job.length_secs,
                            'type': node_job.type
                        })
                    # check for nearest time slot 
                    next_slot = find_empty_slot_till_job_end(
                        start_time, end_time, length, 
                        job_list)

                    if next_slot:
                        log.info('[reschedule_job_nearest] found next slot: %s' 
                                                                % str(next_slot))
                        end_time = job.end_date
                        self.db.update_job_date(jobid, next_slot, end_time)
                        state = True
                        msg = "updated job schedule successfully; next_slot=%s" % str(next_slot)
                    else:
                        log.info('[reschedule_job_nearest] empty slot not found ' 
                                 'with the given constraints: start_time=%s end_time=%s' 
                                                        % (str(start_time), str(end_time)))

                        state = False 
                        msg = 'empty slot not found with the given constraints:'\
                            'start_time=%s end_time=%s' % (str(start_time), str(end_time))
                
                else:
                    log.info('[reschedule_job_nearest] no jobs exist; rescheduling after 10 minutes')
                    next_slot = start_time + timedelta(minutes=10)
                    log.info('[reschedule_job_nearest] no jobs exist; rescheduling after 10 minutes;'
                             'next_slot=%s' % (str(next_slot)))
                    self.db.update_job_date(jobid, next_slot, end_time)
                    state = True
                    msg = "updated job schedule successfully; next_slot=%s" % str(next_slot)
            else:
                state = False
                msg = "only jobs of type 'atq' can be rescheduled."
        else:
            state = False
            msg = "job with the given id not found."

        result = {
            'rescheduled': state,
            'message': msg
        }

        log.info(result)
        return pb2.message_reschedule_job_response(**result)

    @CheckToken(pb2.message_get_job_by_id_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def get_job_by_id(self, request, context):
        """Get job with a given ``jobid``.

        :param request: gRPC request message for ``modify_user``
        :type request: :class:`pb2.message_modify_user`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the user with the given ``userid`` exists, ``state`` is set 
            to ``1`` else it is set to ``0``. In both cases ``message`` contains
            detailed information about the result. 
        :rtype: :class:`pb2.message_modify_user_response`
        """

        jobid = request.jobid
        log.info("[get_job_by_id] jobid=%s", jobid)
        exists, job = self.db.get_job_by_id(jobid)

        # Someone who may not read the job is told it does not exist, so job
        # ids cannot be probed.
        if exists:
            access = self.db.get_job_access(jobid) or {}
            if not self._can_read_record(context.creds_userid, context.creds_role,
                                         job.userid, access.get('group_id'),
                                         access.get('nodeid')):
                log.info("[get_job_by_id] jobid=%s hidden from userid=%s",
                         jobid, context.creds_userid)
                exists, job = False, None

        # BUG FIX: _type / schedule must be computed INSIDE the exists guard;
        # when exists=False, job is None and job.type.upper() raises AttributeError.
        if exists:
            _type = pb2.job_type.Value(job.type.upper())
            schedule = job.get_cron_string() if job.type.upper() == "CRON" else ""
            log.info("[get_job_by_id] found jobid=%s nodeid=%s userid=%s type=%s",
                     jobid, job.nodeid, job.userid, job.type)
            result = {
                'exists': True,
                'id': job.jobid,
                'nodeid': job.nodeid,
                'userid': job.userid,
                'start_date': job.start_date,
                'end_date': job.end_date,
                'type': _type,
                'params': job.job_params,
                'schedule': schedule,
                'trigger': job.trigger,
                'server': job.server,
                'overhead': job.overhead,
                'config': job.config
            }
        else:
            log.warning("[get_job_by_id] jobid=%s not found", jobid)
            result = {
                'exists': False,
            }

        return pb2.message_get_job_by_id_response(**result)
    

    @CheckToken(pb2.message_get_jobs_by_userid_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def get_jobs_by_userid(self, request, context):
        """Get jobs scheduled by a given user.

        :param request: gRPC request message for ``get_jobs_by_userid``
        :type request: :class:`pb2.message_get_jobs_by_userid`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the user with the given ``userid`` exists, ``exists`` is set 
            to ``True`` and ``jobs`` contains the list of all jobs scheduled 
            by the user. If the user does not exist, ``exists`` is set to 
            ``False``. In both cases ``message`` contains detailed information 
            about the result. 
        :rtype: :class:`pb2.message_get_jobs_by_userid_response`
        """

        _userid = context.creds_userid
        _role = context.creds_role
        role_name = LeotestUserRoles(_role).name

        userid = request.userid
        # Another user's jobs are visible only through a shared group, and then
        # only the jobs stamped with that group.
        group_filter = None
        allowed = _role == LeotestUserRoles.ADMIN.value or self._same_user(_userid, userid)
        if not allowed and userid:
            group_filter = self._readable_group_id(_userid)
            allowed = group_filter is not None

        if allowed:
            log.info("[get_jobs_by_userid] userid=%s group_filter=%s" % (userid, group_filter))

            exists, jobs = self.db.get_jobs_by_userid(userid=userid, group_id=group_filter)
            if exists:
                job_list = []
                for job in jobs:
                    _type = pb2.job_type.Value(job.type.upper())

                    if job.type.lower() == 'cron':
                        res = {
                            'id': job.jobid,
                            'nodeid': job.nodeid,
                            'userid': job.userid,
                            'type': _type,
                            'params': job.job_params,
                            'schedule': job.get_cron_string(),
                            'start_date': job.start_date, 
                            'end_date': job.end_date,
                            'length_secs': job.length_secs,
                            'overhead': job.overhead,
                            'trigger': job.trigger,
                            'server': job.server
                        }

                    elif job.type.lower() == 'atq':
                        res = {
                            'id': job.jobid,
                            'nodeid': job.nodeid,
                            'userid': job.userid,
                            'type': _type,
                            'params': job.job_params,
                            'schedule': '',
                            'start_date': job.start_date, 
                            'end_date': job.end_date,
                            'length_secs': job.length_secs,
                            'overhead': job.overhead,
                            'trigger': job.trigger,
                            'server': job.server
                        }

                    job_list.append(res)
                
                result = {
                    'exists': True,
                    'jobs': job_list
                }
            
            else:
                result = {
                    'exists': False
                }
        
        else:
            result = {
                'exists': False, 
                'message': "permission denied: userid=%s and role=%s" % (_userid, role_name)
            }
        
        return pb2.message_get_jobs_by_userid_response(**result)

    @staticmethod
    def _job_spec_of(job):
        return ap.job_spec({'id': job.jobid, 'nodeid': job.nodeid, 'userid': job.userid, 'type': job.type,
                            'schedule': job.get_cron_string() if job.type.lower() == 'cron' else '',
                            'start_date': job.start_date, 'end_date': job.end_date,
                            'length_secs': job.length_secs})

    def _held_for_node(self, nodeid, jobs):
        """Ids of ``jobs`` the node must not run now. Nothing, if it cannot be worked out."""
        try:
            zone = (self.db.get_node_profile(nodeid) or {}).get('timezone') or 'UTC'
            return held_job_ids(self.db, [self._job_spec_of(job) for job in jobs], nodeid,
                                time_now(), zone)
        except Exception:
            log.exception("[get_jobs_by_nodeid] could not read paused jobs for nodeid=%s; "
                          "handing the node its full list", nodeid)
            return set()

    @CheckToken(pb2.message_get_jobs_by_nodeid_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def get_jobs_by_nodeid(self, request, context):
        """Get jobs scheduled on a given node.

        :param request: gRPC request message for ``get_jobs_by_nodeid``
        :type request: :class:`pb2.message_get_jobs_by_nodeid`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the node with the given ``nodeid`` exists, ``exists`` is set 
            to ``True`` and ``jobs`` contains the list of all jobs scheduled 
            on the node. If the node does not exist, ``exists`` is set to 
            ``False``. 
        :rtype: :class:`pb2.message_get_jobs_by_nodeid_response`
        """
                
        nodeid = request.nodeid
        log.info("[get_jobs_by_nodeid] nodeid=%s" % (nodeid))

        # A node on standby gets an empty list, so it unschedules its jobs; they
        # come back on the first sync after it is active again. Only the node
        # itself is told this: anyone else still sees what is scheduled there.
        if context.creds_userid == nodeid and self._node_paused(nodeid):
            log.info("[get_jobs_by_nodeid] nodeid=%s is on standby: its jobs are paused", nodeid)
            return pb2.message_get_jobs_by_nodeid_response(exists=False)

        exists, jobs = self.db.get_jobs_by_nodeid(nodeid=nodeid)
        # Experiments paused (research access, fair share) are left out of the node's own
        # list while their next run falls on a paused day (see access_observer).
        if exists and context.creds_userid == nodeid:
            held = self._held_for_node(nodeid, jobs)
            if held:
                log.info("[get_jobs_by_nodeid] nodeid=%s: %d job(s) paused (access or fair share): %s",
                         nodeid, len(held), sorted(held))
                jobs = [job for job in jobs if job.jobid not in held]
                exists = bool(jobs)
        if exists:
            job_list = []
            for job in jobs:
                _type = pb2.job_type.Value(job.type.upper())

                if job.type.lower() == 'cron':
                    res = {
                        'id': job.jobid,
                        'nodeid': job.nodeid,
                        'userid': job.userid,
                        'type': _type,
                        'params': job.job_params,
                        'schedule': job.get_cron_string(),
                        'start_date': job.start_date, 
                        'end_date': job.end_date,
                        'length_secs': job.length_secs,
                        'overhead': job.overhead,
                        'trigger': job.trigger,
                        'server': job.server
                    }

                elif job.type.lower() == 'atq':
                    res = {
                        'id': job.jobid,
                        'nodeid': job.nodeid,
                        'userid': job.userid,
                        'type': _type,
                        'params': job.job_params,
                        'schedule': '',
                        'start_date': job.start_date, 
                        'end_date': job.end_date,
                        'length_secs': job.length_secs,
                        'overhead': job.overhead,
                        'trigger': job.trigger,
                        'server': job.server
                    }

                job_list.append(res)
            
            result = {
                'exists': True,
                'jobs': job_list
            }
        
        else:
            result = {
                'exists': False
            }
        
        return pb2.message_get_jobs_by_nodeid_response(**result)
    
    def modify_job(self, request, context):
        """Modify an existing job.

        :param request: gRPC request message for ``modify_job``
        :type request: :class:`pb2.message_get_jobs_by_nodeid`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the node with the given ``nodeid`` exists, ``exists`` is set 
            to ``True`` and ``jobs`` contains the list of all jobs scheduled 
            on the node. If the node does not exist, ``exists`` is set to 
            ``False``. 
        :rtype: :class:`pb2.message_get_jobs_by_nodeid_response`

        .. todo::
            Implement the rpc. Only allow users with role ``ADMIN`` and the owners
            of the job to modify a job. 
        """

    @CheckToken(pb2.message_delete_job_by_id_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def delete_job_by_id(self, request, context):
        """Delete a given job using jobid. Only users with role ``ADMIN`` and the
        user who owns the job can delete a job. 

        :param request: gRPC request message for ``delete_job_by_id``
        :type request: :class:`pb2.message_delete_job_by_id`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the job with the given ``jobid`` exists, the job is deleted
            and ``exists`` is set to ``True``. If the job does not exist, 
            ``exists`` is set to ``False``. In all cases, ``message`` contains 
            the detailed message about the result of the request.  
        :rtype: :class:`pb2.message_delete_job_by_id_response`
        """

        jobid = request.jobid
        _userid = context.creds_userid
        _role = context.creds_role
        role_name = LeotestUserRoles(_role).name
        log.info("[delete_job_by_id] jobid=%s" % (jobid))
        # access control: only admin or owner of the job can delete the job 

        allowed = False
        exists = True
        if _role == LeotestUserRoles.ADMIN.value:
            allowed = True
        else:
            # get owner and group of the job from db
            access = self.db.get_job_access(jobid)
            exists = access is not None

            if exists:
                log.info("db_user_id=%s _userid=%s" % (access.get('userid'), _userid))
                # The owner, or the supervisor of the group the job belongs to
                # (e.g. to stop a job a student left running).
                if self._can_cancel_job(_userid, _role, access.get('userid'),
                                        access.get('group_id')):
                    allowed = True
            else:
                log.info("[delete_job_by_id] job with jobid=%s not found" % (jobid))
                allowed = True 
        
        if  allowed and exists:
            exists, msg = self.db.delete_job_by_id(jobid)
        else:
            if not allowed: 
                msg = "permission denied: userid=%s and role=%s" % (_userid, role_name)
            else:
                msg = "job with jobid=%s does not exist" % jobid

        result = {
            'exists':  exists,
            'message': msg
        }

        return pb2.message_delete_job_by_id_response(**result)
    
    @CheckToken(pb2.message_delete_jobs_by_nodeid_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def delete_jobs_by_nodeid(self, request, context):
        """Delete all jobs on a given nodeid. Only users with role ``ADMIN`` can
        delete all jobs on a node.

        :param request: gRPC request message for ``delete_jobs_by_nodeid``
        :type request: :class:`pb2.delete_jobs_by_nodeid`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: ``num_deleted`` contains the number of jobs deleted. ``message``
            contains a message with detailed information about the status of the 
            request.  
        :rtype: :class:`pb2.message_delete_job_by_id_response`
        """
        nodeid = request.nodeid
        log.info("[delete_jobs_by_nodeid] nodeid=%s" % (nodeid))
        count, msg = self.db.delete_jobs_by_nodeid(nodeid)
        result = {
            'num_deleted': count,
            'message': msg
        }
        return pb2.message_delete_jobs_by_nodeid_response(**result)

    @CheckToken(pb2.message_update_run_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def update_run(self, request, context):
        """Update run status. 

        :param request: gRPC request message for ``update_run``
        :type request: :class:`pb2.update_run`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If update is successful ``state`` is set to ``0``, otherwise 
            ``1``. In both cases, ``message`` conatins the detailed information
            about the status of the request.  
        :rtype: :class:`pb2.message_delete_job_by_id_response`

        .. todo::
            Allow only users with role ``NODE`` to be able to update run status. 
        """
        runid = request.run.runid
        jobid = request.run.jobid
        nodeid = request.run.nodeid
        userid = request.run.userid
        start_time = request.run.start_time
        end_time = request.run.end_time
        last_updated = request.run.last_updated
        blob_url = request.run.blob_url
        status = request.run.status
        status_message = request.run.status_message
        stage = request.run.stage if request.run.HasField('stage') else None
        reason_code = request.run.reason_code if request.run.HasField('reason_code') else None
        exit_code = request.run.exit_code if request.run.HasField('exit_code') else None
        trigger_verdict = request.run.trigger_verdict if request.run.HasField('trigger_verdict') else None
        # Measured traffic; absent from nodes that could not measure it or predate the fields.
        download_bytes = request.run.download_bytes if request.run.HasField('download_bytes') else None
        upload_bytes = request.run.upload_bytes if request.run.HasField('upload_bytes') else None

        log.info("[update_run] runid=%s jobid=%s nodeid=%s userid=%s status=%s message=%r blob_url=%s",
                 runid, jobid, nodeid, userid, status, status_message,
                 blob_url[:60] + "..." if blob_url and len(blob_url) > 60 else blob_url)

        run = LeotestRun(
            runid=runid, 
            jobid=jobid, 
            nodeid=nodeid, 
            userid=userid,
            start_time=start_time, 
            end_time=end_time,
            last_updated=last_updated,
            blob_url=blob_url,
            status=status, 
            status_message=status_message,
            stage=stage,
            reason_code=reason_code,
            exit_code=exit_code,
            trigger_verdict=trigger_verdict,
            download_bytes=download_bytes,
            upload_bytes=upload_bytes)
        state, message = self.db.update_run(run)
        self.db.mark_node(nodeid)
        result = {
            'state': state,
            'message': message
        }

        log.info("[update_run] reply runid=%s jobid=%s state=%s message=%s", runid, jobid, state, message)
        return pb2.message_update_run_response(**result)

    @staticmethod
    def _optional_run_fields(run):
        """Diagnostic fields of a run that were actually reported."""
        return {field: getattr(run, field) for field in LeotestRun.OPTIONAL_FIELDS
                if getattr(run, field, None) is not None}

    def _record_schedule_outcome(self, jobid, nodeid, userid, config):
        """Write the schedule-time events for a stored job and return its warnings.

        Warnings never block scheduling. They are visible in the response and
        stored as WARN events so the problem is on record even if the caller
        ignores the response.
        """
        now = datetime.utcnow()
        profile = self.db.get_node_profile(nodeid) or {}
        found = je.schedule_warnings(config, profile.get("last_active"), now,
                                     cfg.NODE_STALE_SECS, profile.get("timezone"))

        base = {
            'jobid': jobid,
            'nodeid': nodeid,
            'userid': userid,
            'stage': je.STAGE_SCHEDULE,
            'source': 'orchestrator',
            'timestamp': now,
        }
        self.db.add_job_event(dict(
            base,
            event_id=je.event_id(jobid, je.STAGE_SCHEDULE, discriminator='submitted'),
            outcome=je.OUTCOME_OK,
            reason_code='',
            message='job accepted and stored'))
        for reason, message in found:
            self.db.add_job_event(dict(
                base,
                event_id=je.event_id(jobid, je.STAGE_SCHEDULE, discriminator=reason),
                outcome=je.OUTCOME_WARN,
                reason_code=reason,
                message=je.truncate(message)))
        return [message for _, message in found]

    @CheckToken(pb2.message_report_job_event_response,
                grpc.StatusCode.UNAUTHENTICATED,
                "Invalid token")
    def report_job_event(self, request, context):
        """Record one job event reported by a node.

        Events are append-only. An event whose ``event_id`` is already stored is
        ignored, so retries from a node are safe.

        :param request: gRPC request message for ``report_job_event``
        :type request: :class:`pb2.message_report_job_event`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: ``state`` is ``0`` when the event is stored, ``1`` otherwise.
        :rtype: :class:`pb2.message_report_job_event_response`
        """
        event = request.event
        if not (event.jobid and event.stage and event.outcome):
            return pb2.message_report_job_event_response(
                state=1, message="jobid, stage and outcome are required")
        try:
            occurrence = je.parse_utc(event.occurrence) if event.occurrence else None
            timestamp = je.parse_utc(event.timestamp) if event.timestamp else datetime.utcnow()
        except (ValueError, OverflowError):
            return pb2.message_report_job_event_response(
                state=1, message="occurrence or timestamp is not a valid time")

        self.db.add_job_event({
            'event_id': event.event_id or je.event_id(
                event.jobid, event.stage, event.occurrence, event.timestamp),
            'jobid': event.jobid,
            'runid': event.runid or None,
            'nodeid': event.nodeid or None,
            'userid': event.userid or None,
            'occurrence': occurrence,
            'stage': event.stage,
            'outcome': event.outcome,
            'reason_code': event.reason_code or None,
            'message': je.truncate(event.message),
            'source': event.source or 'node',
            'timestamp': timestamp,
        })
        return pb2.message_report_job_event_response(state=0, message="event recorded")

    @CheckToken(pb2.message_get_runs_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def get_runs(self, request, context):
        """Get a list of runs after filtering them on certain parameters. The 
        list of paramaters currently accepted are: ``runid``, ``jobid``, ``nodeid``, 
        ``userid``, ``time_range``, ``limit``.

        All the parameters are optional. Client can specify one or more of the 
        parameters. If more than one parameters are provided, then a combination
        of them is used to filter the runs. 
            
        :param request: gRPC request message for ``get_runs``
        :type request: :class:`pb2.message_get_runs`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``runs`` contains the list of 
            all runs.
        :rtype: :class:`pb2.message_get_runs_response`
        
        .. todo::
            Allow only users with role ``NODE`` to be able to update run status. 
        """

        runid = None
        if request.HasField('runid'):
            runid = request.runid

        jobid = None
        if request.HasField('jobid'):
            jobid = request.jobid
        
        nodeid = None
        if request.HasField('nodeid'):
            nodeid = request.nodeid
    
        userid = None
        if request.HasField('userid'):
            userid = request.userid
        
        time_range = None
        if request.HasField('time_range'):
            time_range = request.time_range
        
        limit = None
        if request.HasField('limit'):
            limit = request.limit
        
        # Users see their own runs and their group's. Before this, any token
        # could read any user's runs by passing their userid.
        _userid = context.creds_userid
        _role = context.creds_role
        visible_to = None
        # A node's owner sees every run on it, as node management needs.
        if not self._has_global_read(_userid, _role) and not (
                nodeid and self._can_manage_node(_userid, _role, nodeid)):
            visible_to = (_userid, self._readable_group_id(_userid))

        runs = []
        res = self.db.get_runs(runid=runid,
                                jobid=jobid,
                                nodeid=nodeid,
                                userid=userid,
                                time_range=time_range,
                                limit=limit,
                                visible_to=visible_to)
        for run in res:
            runs.append({
                'runid': run.runid, 
                'jobid': run.jobid,
                'nodeid': run.nodeid, 
                'userid': run.userid,
                'last_updated': str(run.last_updated),
                'start_time': str(run.start_time), 
                'end_time': str(run.end_time),
                'blob_url': run.blob_url,
                'status': run.status,
                'status_message': run.status_message,
                **self._optional_run_fields(run)
            })
        
        result = {
            'runs': runs
        }
        log.info('runs %s' % str(runs))
        return pb2.message_get_runs_response(**result)
    
    @CheckToken(pb2.message_register_node_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")
    def register_node(self, request, context):
        """Register a node on LEOScope. Only a user with role ``ADMIN`` can 
        register a node.
            
        :param request: gRPC request message for ``register_node``
        :type request: :class:`pb2.message_register_node`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``state`` si set to ``0``, otherwise 
            it is set to ``1``. In both cases, ``message`` contains details 
            about the status of the request.
        :rtype: :class:`pb2.message_register_node_response`
        """
        
        userid = context.creds_userid
        role = context.creds_role
        
        log.info('[register_node] nodeid=%s' % request.node.nodeid)
        if self._is_leoscope_node_admin(userid):
            role_allowed = True
        else:
            role_allowed = role in (
                LeotestUserRoles.ADMIN.value,
                LeotestUserRoles.USER_PRIV.value,
                LeotestUserRoles.NODE_OWNER.value,
            )

        if role_allowed:
            nodeid = request.node.nodeid
            name = request.node.name
            team = request.node.description
            node_data = MessageToDict(request, preserving_proto_field_name=True)['node']
            if role != LeotestUserRoles.ADMIN.value or not node_data.get('owner'):
                node_data['owner'] = userid

            hl = hashlib.sha256()
            hl.update(nodeid.encode('utf-8'))
            hl.update(name.encode('utf-8'))
            hl.update(team.encode('utf-8'))
            access_token = hl.hexdigest()
            # add the node to the users table 
            node_user = LeotestUser(id=nodeid, name=name, 
                    role=LeotestUserRoles.NODE.value, team=team,
                    static_access_token = access_token)

            ret = self.db.add_user(node_user)

            state, message = self.db.register_node(
                                LeotestNode(**node_data))
            
            if state == 0:
                message += " access_token=%s" % access_token
        else:
            state = 1
            role_name = LeotestUserRoles(role).name
            message = "permission denied: userid=%s and role=%s" % (userid, role_name)

        result = {
            'state': state,
            'message': message
        }
        return pb2.message_register_node_response(**result)

    @CheckToken(pb2.message_delete_node_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")    
    def delete_node(self, request, context):
        """Delete a node with a given ``nodeid``.
            
        :param request: gRPC request message for ``delete_node``
        :type request: :class:`pb2.message_delete_node`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``state`` is set to ``0``, otherwise 
            it is set to ``1``. In both cases, ``message`` contains details 
            about the status of the request.
        :rtype: :class:`pb2.message_delete_node_response`
        """

        nodeid = request.nodeid
        delete_jobs = request.deleteJobs

        userid = context.creds_userid
        role = context.creds_role

        if self._can_manage_node(userid, role, nodeid):
            state, message = self.db.delete_node(nodeid=nodeid, 
                                                delete_jobs=delete_jobs)
            
            if role == LeotestUserRoles.ADMIN.value:
                self.db.delete_user(LeotestUser(nodeid, '', '', ''))
        else:
            state = 1
            role_name = LeotestUserRoles(role).name
            message = "permission denied: userid=%s and role=%s" % (userid, role_name)

        result = {
            'state': state,
            'message': message
        }
        return pb2.message_delete_node_response(**result)

    @CheckToken(pb2.message_get_nodes_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def get_nodes(self, request, context):
        """Get a list of nodes after filtering them on certain parameters.
        All parameters are optional. When multiple parameters are specified, 
        a combination of them is used to filter the nodes. The supported 
        parameters are: ``nodeid``, ``location``, ``name``, ``provider``,
        ``active``, ``activeThres``.
            
        :param request: gRPC request message for ``get_nodes``
        :type request: :class:`pb2.message_get_nodes`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: ``nodes`` contains a list of all the filtered nodes.
        :rtype: :class:`pb2.message_get_nodes_response`
        """

        nodeid = request.nodeid if request.HasField('nodeid') else None
        location = request.location if request.HasField('location') else None
        name = request.name if request.HasField('name') else None
        provider = request.provider if request.HasField('provider') else None
        active = request.active if request.HasField('active') else False
        activeThres = request.activeThres if request.HasField('activeThres') else 600
        owner = request.owner if request.HasField('owner') else None

        log.info('[get_nodes] nodeid=%s location=%s name=%s provider=%s active=%s'
                ' activeThres=%s owner=%s' % (nodeid, location, name, provider,
                                              active, activeThres, owner))

        nodes = self.db.get_nodes(nodeid, location, name, provider, active,
                                  activeThres, owner)
        # The service mode lives in the website's node_service collection, not on
        # the node document; a node's executor reads it here while a run goes.
        try:
            modes = self.db.get_node_service_modes([node.get('nodeid') for node in nodes])
            for node in nodes:
                node['service_mode'] = modes.get(node.get('nodeid'), NODE_MODE_ACTIVE)
        except Exception:
            log.exception("[get_nodes] could not read service modes; leaving them out")
        log.info('nodes=%s' % str(nodes))
        result = {'nodes': nodes}
        return pb2.message_get_nodes_response(**result)
    
    @CheckToken(pb2.message_update_node_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def update_node(self, request, context):
        """Get a list of nodes after filtering them on certain parameters.
        All parameters are optional. When multiple parameters are specified, 
        a combination of them is used to filter the nodes. The supported 
        parameters are: ``nodeid``, ``location``, ``name``, ``provider``,
        ``active``, ``activeThres``.
            
        :param request: gRPC request message for ``get_nodes``
        :type request: :class:`pb2.message_update_node`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: ``nodes`` contains a list of all the filtered nodes.
        :rtype: :class:`pb2.message_update_node_response`
        """

        nodeid = request.nodeid 
        name = request.name if request.HasField('name') else None
        description = request.description if request.HasField('description') else None
        last_active = request.last_active if request.HasField('last_active') else None
        coords = request.coords if request.HasField('coords') else None
        location = request.location if request.HasField('location') else None
        provider = request.provider if request.HasField('provider') else None
        public_ip = request.public_ip if request.HasField('public_ip') else None
        owner = request.owner if request.HasField('owner') else None
        scheduling_enabled = request.scheduling_enabled if request.HasField('scheduling_enabled') else None
        registered_at = request.registered_at if request.HasField('registered_at') else None
        last_status_change = request.last_status_change if request.HasField('last_status_change') else None
        bandwidth_limits_json = request.bandwidth_limits_json if request.HasField('bandwidth_limits_json') else None
        availability_history_json = request.availability_history_json if request.HasField('availability_history_json') else None
        userid = context.creds_userid
        role = context.creds_role
        role_name = LeotestUserRoles(role).name

        log.info('[update_node] nodeid=%s' 
                   'name=%s description=%s last_active=%s coords=%s location=%s' 
                'provider=%s public_ip=%s owner=%s scheduling_enabled=%s'
                % (nodeid, name, description, last_active, coords, location,
                       provider, public_ip, owner, scheduling_enabled))

        policy_errors = (bwp.validate(bandwidth_limits_json)
                         if bandwidth_limits_json is not None else [])

        if owner is not None and (
            role != LeotestUserRoles.ADMIN.value
            and not self._is_leoscope_node_admin(userid)
        ):
            state = 1
            message = "permission denied: only admins can transfer node ownership"
        elif policy_errors:
            # Checked here, not only at the website: the node's own policy is
            # what stops measurements, and a document that cannot be read would
            # leave the node either unprotected or stopping every run.
            state = 1
            message = "invalid bandwidth policy: %s" % "; ".join(policy_errors)
            log.warning("[update_node] nodeid=%s rejected bandwidth policy: %s",
                        nodeid, message)
        elif self._can_manage_node(userid, role, nodeid):
            if bandwidth_limits_json is not None:
                # Stored in one canonical shape, so that everything reading it
                # back -- the website, the node, the next version of this code
                # -- sees the same document rather than whichever of the
                # accepted input forms the caller happened to send.
                bandwidth_limits_json = bwp.to_json(bandwidth_limits_json)
            state, message = self.db.update_node(
                nodeid=nodeid,
                name=name,
                description=description,
                last_active=last_active,
                coords=coords,
                location=location,
                provider=provider,
                public_ip=public_ip,
                owner=owner,
                scheduling_enabled=scheduling_enabled,
                registered_at=registered_at,
                last_status_change=last_status_change,
                bandwidth_limits_json=bandwidth_limits_json,
                availability_history_json=availability_history_json)
        else:
            state = 1
            message = "permission denied: userid=%s and role=%s" % (userid, role_name)
        
        result = {
            'state': state,
            'message': message
        }
        return pb2.message_update_node_response(**result)


    @CheckToken(pb2.message_set_scavenger_status_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def set_scavenger_status(self, request, context):
        """Set scavenger status (whether ``True`` or ``Fasle``) for a node.
        Only a user with role ``ADMIN`` and the user with ``userid==nodeid`` are 
        allowed to invoke the rpc. 
            
        :param request: gRPC request message for ``set_scavenger_status``
        :type request: :class:`pb2.message_set_scavenger_status`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``state`` is set to ``0``, otherwise 
            it is set to ``1``. In both cases, ``message`` contains details 
            about the status of the request.
        :rtype: :class:`pb2.message_set_scavenger_status_response`
        """

        nodeid = request.nodeid 
        scavenger_mode_active = request.scavenger_mode_active
        userid = context.creds_userid
        role = context.creds_role
        role_name = LeotestUserRoles(role).name
        log.info("[set_scavenger_status] nodeid=%s userid=%s role=%s scavenger_mode_active=%s" 
                            % (nodeid, userid, role_name, scavenger_mode_active))


        if self._can_manage_node(userid, role, nodeid):
            state, message = self.db.set_scavenger_status(nodeid, scavenger_mode_active)
        
        else:
            state = 1
            message = "permission denied: userid=%s and role=%s" % (userid, role_name)

        result = {
            'state': state,
            'message': message
        }
        return pb2.message_set_scavenger_status_response(**result)
    
    @CheckToken(pb2.message_get_scavenger_status_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def get_scavenger_status(self, request, context):
        """Get scavenger status (whether ``Active`` or ``Inactive``) for a node.
        Only a user with role ``ADMIN`` and the user with ``userid==nodeid`` are 
        allowed to invoke the rpc. 
            
        :param request: gRPC request message for ``get_scavenger_status``
        :type request: :class:`pb2.message_get_scavenger_status`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: Tf the node is found, ``found`` is set to ``True`` and 
            ``scavenger_mode_active`` is set to the status of the scavenger mode
            of the node. If scavenger mode is active, ``scavenger_mode_active=True``,
            otherwise ``scavenger_mode_active=False``. If the node is not found,
            ``found=False`` and ``scavenger_mode_active`` is undefined.
        :rtype: :class:`pb2.message_get_scavenger_status_response`
        """

        nodeid = request.nodeid 
        log.info("[get_scavenger_status] nodeid=%s" % (nodeid))
        ret = self.db.get_scavenger_status(nodeid)

        log.info(ret)

        if ret is not None:
            result = {
                'found': True,
                'scavenger_mode_active': ret
            }
        else:
            result = {
                'found': False,
                'scavenger_mode_active': False
            }

        return pb2.message_get_scavenger_status_response(**result)

    @CheckToken(pb2.message_schedule_task_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def schedule_task(self, request, context):
        """Schedule a task on a node. This rpc is not to be exposed to the user 
        and is only used internally by the testbed. An example scenario is setting 
        up a server for jobs that require a receiver that is located on another 
        node that is a part of the testbed. In such a scenario, the client node
        schedules a task on the node with ``nodeid==job.server`` and polls it to
        check if the server has been deployed or not. 
            
        :param request: gRPC request message for ``schedule_task``
        :type request: :class:`pb2.message_schedule_task`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: Tf the node is found, ``found`` is set to ``True`` and 
            ``scavenger_mode_active`` is set to the status of the scavenger mode
            of the node. If scavenger mode is active, ``scavenger_mode_active=True``,
            otherwise ``scavenger_mode_active=False``. If the node is not found,
            ``found=False`` and ``scavenger_mode_active`` is undefined
        :rtype: :class:`pb2.message_schedule_task_response`

        .. todo::
            Allow only users with role ``NODE`` to be able to schedule tasks.
        """

        _type = request.task.type
        taskid = request.task.taskid
        runid = request.task.runid 
        jobid = request.task.jobid
        nodeid = request.task.nodeid 
        # status = request.task.status 
        status = 1 # TASK_SCHEDULED
        ttl_secs = request.task.ttl_secs 
        # taskid, runid, jobid, nodeid, task_type
        task = LeotestTask(taskid=taskid, 
                            runid=runid, 
                            jobid=jobid, 
                            nodeid=nodeid, 
                            task_type=_type,
                            ttl_secs=ttl_secs)
        task.set_status(status)

        log.info("[schedule_task] type=%s taskid=%s runid=%s jobid=%s nodeid=%s ttl_secs=%s",
                 _type, taskid, runid, jobid, nodeid, ttl_secs)

        refusal = self._task_refusal(context.creds_userid, context.creds_role, _type, nodeid)
        if refusal is not None:
            log.warning("[schedule_task] REFUSED userid=%s type=%s nodeid=%s: %s",
                        context.creds_userid, _type, nodeid, refusal)
            return pb2.message_schedule_task_response(state=1, message=refusal)

        state, message = self.db.schedule_task(task)
        log.info("[schedule_task] result: state=%s message=%s taskid=%s", state, message, taskid)

        result = {
            'state': state,
            'message': message
        }
        return pb2.message_schedule_task_response(**result)
    
    def _task_refusal(self, userid, role, task_type, nodeid):
        """Why this task may not be scheduled, or ``None``.

        Tasks start and stop server containers on other nodes for a client
        run. Only the testbed's own machines ask for them; a user who could
        would be able to start containers on any node, paused ones included.
        Stopping a server is always allowed, so a run can clean up after a node
        was put on standby; starting one on a standby node is refused, because
        that node will not pick the task up.
        """
        machine_roles = (LeotestUserRoles.ADMIN.value, LeotestUserRoles.NODE.value,
                         LeotestUserRoles.NODE_PRIV.value)
        if role not in machine_roles and not self._is_leoscope_node_admin(userid):
            return 'only testbed nodes can schedule tasks'
        if not self._node_document_for_auth(nodeid):
            return 'node with given id does not exist'
        if task_type == pb2.task_type.Value('SERVER_START') and self._node_paused(nodeid):
            return 'server node %s is on standby and cannot run experiments' % nodeid
        return None

    @CheckToken(pb2.message_get_tasks_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token")     
    def get_tasks(self, request, context):
        """Get tasks after filtering them on certain parameters. The parameters
        that can be specified are: ``taskid``, ``runid``, ``jobid``, ``nodeid``.
        All parameters are optional.
            
        :param request: gRPC request message for ``get_tasks``
        :type request: :class:`pb2.message_get_tasks`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``tasks`` contains the lists of 
            tasks
        :rtype: :class:`pb2.message_get_tasks_response`

        .. todo::
            Allow only users with role ``NODE`` to be able to get tasks.
        """

        taskid = request.taskid if request.HasField('taskid') else None
        runid = request.runid if request.HasField('runid') else None
        jobid = request.jobid if request.HasField('jobid') else None
        nodeid = request.nodeid if request.HasField('nodeid') else None

        log.info("[get_tasks] taskid=%s runid=%s jobid=%s nodeid=%s" 
                        % (taskid, runid, jobid, nodeid))

        # A standby node starts no server-side tasks either.
        if nodeid and getattr(context, 'creds_userid', None) == nodeid and self._node_paused(nodeid):
            log.info("[get_tasks] nodeid=%s is on standby: its tasks are paused", nodeid)
            return pb2.message_get_tasks_response(tasks=[])


        tasks = self.db.get_tasks(taskid=taskid, 
                                    runid=runid, 
                                    jobid=jobid, 
                                    nodeid=nodeid)

        log.info('tasks=%s' % str(tasks))
        result = {'tasks': tasks}
        return pb2.message_get_tasks_response(**result)

    @CheckToken(pb2.message_update_task_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def update_task(self, request, context):
        """Update task status.
            
        :param request: gRPC request message for ``update_task``
        :type request: :class:`pb2.message_update_task`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``state`` is set to ``0``, otherwise 
            it is set to ``1``. In both cases, ``message`` contains details 
            about the status of the request
        :rtype: :class:`pb2.message_update_task_response`

        .. todo::
            Allow only users with role ``NODE`` to be able to update tasks.
        """

        taskid = request.taskid 
        status = request.status 
        log.info("[update_task] taskid=%s status=%s" % (taskid, status))
        state, message = self.db.update_task(taskid=taskid, status=status)
        result = {
            'state': state,
            'message': message
        }

        return pb2.message_update_task_response(**result)
    

    @CheckToken(pb2.message_kernel_access_response, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def kernel_access(self, request, context):
        """Verify whether a userid has access to kernel services. This rpc 
        is invoked by the kernel service running on the nodes to verify if the 
        user who scheduled the job has privileges to modify/reconfigure kernel
        configuration. Usually users with roles ``USER_PRIV``, ``NODE_PRIV``, and
        ``ADMIN`` have access to kernel service. Only users with roles ``NODE`` and 
        ``ADMIN`` hare allowed to invoke the rpc.
            
        :param request: gRPC request message for ``kernel_access``
        :type request: :class:`pb2.message_kernel_access`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``state`` is set to ``0``, otherwise 
            it is set to ``1``. In both cases, ``message`` contains details 
            about the status of the request.
        :rtype: :class:`pb2.message_kernel_access_response`
        """

        _userid = context.creds_userid
        _role = context.creds_role
        _role_name = LeotestUserRoles(_role).name
        verify_userid = request.userid
        log.info("[kernel_access] userid=%s role=%s verify_userid=%s" 
                                               % (_userid, _role_name, verify_userid))

        state = 1 
        message = 'verification failed: unknown reason'

        if (_role == LeotestUserRoles.NODE.value)\
            or (_role == LeotestUserRoles.ADMIN.value): 


            # get role for verify_userid
            user = self.db.get_user(verify_userid)
            if user:
                log.info("[kernel_access] verify_userid=%s role=%s" 
                                        % (verify_userid, user.role))
                if (user.role == LeotestUserRoles.USER_PRIV.value)\
                    or (user.role == LeotestUserRoles.NODE_PRIV.value)\
                    or (user.role == LeotestUserRoles.ADMIN.value):

                    state = 0
                    message = 'userid=%s role=%s has access to kernel services'\
                                % (verify_userid, LeotestUserRoles(user.role).name)
                
                else:
                    state = 1 
                    message = 'userid=%s role=%s does not have access to kernel services (higher access level required)'\
                                % (verify_userid, LeotestUserRoles(user.role).name)
            else:
                state = 1 
                message = 'userid=%s does not exist' % verify_userid
        else:
            state = 1
            message = "permission denied: userid=%s and role=%s" % (_userid, _role_name)

        result = {
            'state': state,
            'message': message
        }
        return pb2.message_kernel_access_response(**result)
    
    @CheckToken(pb2.message_get_scheduled_runs, 
                grpc.StatusCode.UNAUTHENTICATED, 
                "Invalid token") 
    def get_scheduled_runs(self, request, context):
        """Get a list of runs scheduled in a specific time range in future. 
        This rpc returns a list of runs (or ``events``) in the format that can
        be used with the react's fullCalender API. As such, it helps to populate
        the calender in the web UI for a better visualization of available 
        time slots for job scheduling. 
            
        :param request: gRPC request message for ``get_scheduled_runs``
        :type request: :class:`pb2.message_get_scheduled_runs`
        :param context: gRPC context
        :type context: Refer to gRPC documentation
        :return: If the request is successful, ``state`` is set to ``0``, otherwise 
            it is set to ``1``. In both cases, ``message`` contains details 
            about the status of the request. When the request is successful, 
            ``events`` caontains the list of all the events in the specified 
            time range.
        :rtype: :class:`pb2.message_get_scheduled_runs_response`
        """
        nodeid = request.nodeid 
        start = request.start 
        end = request.end

        job_list = []
        exists, jobs = self.db.get_jobs_by_nodeid(nodeid=nodeid)
        if exists:
            for job in jobs:
                _type = pb2.job_type.Value(job.type.upper())

                if job.type.lower() == 'cron':
                    res = {
                        'jobid': job.jobid,
                        'userid': job.userid,
                        'type': job.type.lower(),
                        'params': job.job_params,
                        'schedule': job.get_cron_string(),
                        'start': job.start_date, 
                        'end': job.end_date,
                        'length': job.length_secs,
                        'overhead': job.overhead,
                        'trigger': job.trigger,
                        'server': job.server
                    }

                elif job.type.lower() == 'atq':
                    res = {
                        'jobid': job.jobid,
                        'userid': job.userid,
                        'type': job.type.lower(),
                        'params': job.job_params,
                        'schedule': '',
                        'start': job.start_date, 
                        'end': job.end_date,
                        'length': job.length_secs,
                        'overhead': job.overhead,
                        'trigger': job.trigger,
                        'server': job.server
                    }

                job_list.append(res)

        state, message, run_events = get_event_list_from_job_list(job_list, start, end)
        
        result = {
            'state': state,
            'message': message,
            'events': run_events 
        }
        return pb2.message_get_scheduled_runs_response(**result)

class LeotestOrchestrator:
    """Wrapper class that bootstraps the gRPC service of the 
    LEOScope's orchestartor.
    """
    def __init__(self,
            grpc_hostname=cfg.GRPC_HOST_SERVICE_NAME, 
            grpc_port=cfg.GRPC_PORT, 
            admin_access_token='',
            jwt_secret='',
            jwt_algo='',
            grpc_max_workers=10,
            db_server=cfg.MONGO_HOST,
            db_port=cfg.MONGO_PORT,
            db_name=cfg.MONGO_DB):
        """
        :param grpc_hostname: Hostname or ip address on which to listen to 
            for in-coming rpc requests, defaults to 'localhost'
        :type grpc_hostname: str, optional
        :param grpc_port: Port number on which to listen to for in-coming 
            rpc requests, defaults to 50051
        :type grpc_port: int, optional
        :param admin_access_token: Access token to use for registering the ``admin``
            user on LEOScope, defaults to ''
        :type admin_access_token: str, optional
        :param jwt_secret: Secret to use for verifying Java Web Tokens (JWT) used 
            by the web UI, defaults to ''
        :type jwt_secret: str, optional
        :param jwt_algo: Algorithm to use for verufying the JWTs used by the 
            web UI, defaults to ''
        :type jwt_algo: str, optional
        :param grpc_max_workers: Number of workers for the gRPC server, defaults to 10
        :type grpc_max_workers: int, optional
        :param db_server: Hostname of the orchestrator's MongoDB datastore, defaults to 'localhost'
        :type db_server: str, optional
        :param db_port: Port number of orchestrator's MongoDB datastore , defaults to 27017
        :type db_port: int, optional
        :param db_name: Name of the database (or document collection) on the datastore in which
            to store LEOScope's data (nodes, users, job schedules, etc..), defaults to 'leotest'
        :type db_name: str, optional
        """

        self.grpc_service_instance = LeotestOrchestratorGrpc(
            db_server=db_server, db_port=db_port, db_name=db_name, 
            admin_access_token=admin_access_token, jwt_secret=jwt_secret,
            jwt_algo=jwt_algo)
        self.grpc_max_workers = grpc_max_workers
        self.grpc_hostname = grpc_hostname 
        self.grpc_port = grpc_port

    def _start_reconciler(self):
        """Start the job reconciler against this orchestrator's own datastore.

        Split out from :meth:`start_grpc_service` so the wiring — which datastore
        the reconciler gets — can be tested without standing up TLS and a socket.
        """
        if cfg.RECONCILER_ENABLED:
            JobReconciler(self.grpc_service_instance.db).start()
        if cfg.ACCESS_OBSERVER_ENABLED:
            AccessObserver(self.grpc_service_instance.db).start()

    def start_grpc_service(self):
        """Bootstrap the gRPC TLS service of the orchestrator."""
        cfg.log_config_summary()
        log.info("[orchestrator] starting gRPC service on port %d with %d workers",
                 self.grpc_port, self.grpc_max_workers)

        grpc_service = grpc.server(
            futures.ThreadPoolExecutor(max_workers=self.grpc_max_workers))
        pb2_grpc.add_LeotestOrchestratorServicer_to_server(
            self.grpc_service_instance, grpc_service)

        key_path = cfg.GRPC_KEY_PATH
        crt_path = cfg.GRPC_CERT_PATH
        log.info("[orchestrator] loading TLS credentials: key=%s crt=%s", key_path, crt_path)
        try:
            with open(key_path, 'rb') as f:
                private_key = f.read()
            with open(crt_path, 'rb') as f:
                certificate_chain = f.read()
        except FileNotFoundError as exc:
            log.critical("[orchestrator] TLS certificate file not found: %s — cannot start. "
                         "Generate certs or set LEOSCOPE_GRPC_KEY_PATH / LEOSCOPE_GRPC_CERT_PATH. "
                         "Error: %s", exc.filename, exc)
            raise

        server_credentials = grpc.ssl_server_credentials(((private_key, certificate_chain,),))
        listen_addr = f'[::]:{self.grpc_port}'
        grpc_service.add_secure_port(listen_addr, server_credentials)
        grpc_service.start()
        self._start_reconciler()
        log.info("[orchestrator] gRPC server started and listening on %s (TLS)", listen_addr)
        grpc_service.wait_for_termination()
    
    
    def start(self):
        """Wrapper around :meth:`LeotestOrchestrator.start_grpc_service`
        """
        log.info("starting controller services") 
        self.start_grpc_service()
