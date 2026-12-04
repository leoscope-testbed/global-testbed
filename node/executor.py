#!/usr/bin/python3
"""
Experiment lifecycle manager: deploy → execute → collect artifacts → upload to Azure Blob Storage.

Invoked by the node scheduler (cron or atd). Each invocation owns exactly one run.
"""

import os
import sys
import uuid
import yaml
import json
import shutil
import docker
import redis
import logging
import argparse
import traceback
import threading
from time import sleep
from datetime import datetime, timedelta
from dateutil.parser import parse as datetimeParse

from google.protobuf.json_format import MessageToDict
from pymemcache.client.base import Client as memcache_client

from common.client import LeotestClient
from common.azure import download_file
from common.bandwidth_policy import normalise as normalise_bandwidth_policy
from common.utils import route, time_now, TerminalGrpcDataCsv, make_archive, StorageDirectoryClient
from common import config as cfg
from common import job_events as je
from common import run_report
from node.bandwidth_guard import BandwidthGuard, DockerStatsReader

import common.leotest_pb2_grpc as pb2_grpc
import common.leotest_pb2 as pb2

# ---------------------------------------------------------------------------
# Logging is configured in main() once the per-run log file is open.
# Use the root logger here so that the handler swap in main() takes effect.
# ---------------------------------------------------------------------------
log = logging.getLogger(__name__)


def _container_is_running(docker_client, container_name: str) -> bool:
    """Return True if container exists and is running; False if exited; raises on other errors."""
    try:
        return docker_client.containers.get(container_name).status == "running"
    except docker.errors.NotFound:
        return False


def node_state_from_record(node: dict, nodeid: str):
    """What a fresh read of the node record means for a running measurement.

    ``node`` is one entry of ``get_nodes`` as ``MessageToDict`` returns it.
    Returns ``{"policy": ...}`` and, when the node is no longer active, a
    ``"stop"`` verdict for the bandwidth guard. An orchestrator that does not
    send ``serviceMode`` (older code) reads as active.
    """
    state = {"policy": node.get("bandwidthLimitsJson") or "[]"}
    mode = (node.get("serviceMode") or "").strip().lower()
    if mode and mode != "active":
        state["stop"] = (je.REASON_NODE_ON_STANDBY,
                         "node %s was put on %s, which pauses its Starlink service and "
                         "every experiment on it" % (nodeid, mode))
    return state


def check_task_status(taskid: str, client: LeotestClient) -> str:
    """Poll the orchestrator for a task's status string (e.g. 'TASK_COMPLETE')."""
    res = MessageToDict(client.get_tasks(taskid=taskid))
    log.debug("[task_poll] taskid=%s response=%s", taskid, res)
    if "tasks" in res and res["tasks"]:
        return res["tasks"][0].get("status", "")
    return ""


class LeotestExecutor:
    """Base lifecycle manager for one experiment run."""

    def __init__(self, params: dict):
        self.params = params
        self.log = params["log"]

        if not self.params["server_mode"]:
            self.client_params = {
                "runid": self.params["runid"],
                "jobid": self.params["jobid"],
                "nodeid": self.params["nodeid"],
                "userid": self.params["userid"],
                "start_time": self.params["start_time"],
            }
        else:
            self.client_params = {
                "runid": self.params["runid_server"],
                "jobid": self.params["jobid"],
                "nodeid": self.params["nodeid"],
                "userid": self.params["userid"],
                "start_time": self.params["start_time"],
            }

        self._route_enabled = False
        if "route" in params["executor"]:
            self._route_enabled = True
            self._route_ip = params["executor"]["route"]["ip"]
            self._route_gw = params["executor"]["route"]["gateway"]
            self._route_dev = params["executor"]["route"]["dev"]
            self.log.info("[executor] route configured: dst=%s gw=%s dev=%s",
                          self._route_ip, self._route_gw, self._route_dev)

        self.executor_log_stdout = params["executor_log_stdout"]
        self.executor_log_stderr = params["executor_log_stderr"]

        # Outcome bookkeeping. The first failure recorded decides the terminal status.
        self.stage = je.STAGE_DEPLOY
        self.failure = None
        self.trigger_verdict = None
        self.trigger_detail = ""
        self.container_ttl_stopped = False
        # Set when the node's own bandwidth policy ended the measurement, as
        # ``(reason_code, message)``. A stop here is not a failure: the node
        # owner's limit was honoured and the partial results still upload.
        self.limit_breach = None

        grpc_path = cfg.STARLINK_GRPC_TOOLS_PATH
        grpc_csv_file = "%s/grpc.csv" % self.params["workdir"]
        self.log.info("[executor] initialising Starlink gRPC telemetry poll: "
                      "api_path=%s csv=%s", grpc_path, grpc_csv_file)
        self.terminal_grpc_poll = TerminalGrpcDataCsv(
            api_path=grpc_path,
            logfile=grpc_csv_file)
        self.terminal_grpc_poll.run(_async=True)
        self.log.info("[executor] Starlink gRPC telemetry poll started asynchronously")

    # ------------------------------------------------------------------
    # outcome reporting: every failure is recorded with a stage and reason
    # ------------------------------------------------------------------
    def _update_run(self, **fields):
        self.params["client"].update_run(**self.client_params, **fields)

    def _report_job_event(self, stage, outcome, reason_code="", message=""):
        try:
            self.params["client"].report_job_event(
                jobid=self.client_params["jobid"],
                stage=stage,
                outcome=outcome,
                reason_code=reason_code,
                message=je.truncate(message),
                runid=self.client_params["runid"],
                nodeid=self.client_params["nodeid"],
                userid=self.client_params["userid"],
                occurrence=self.client_params["start_time"],
                source="executor")
        except Exception:
            self.log.exception("[executor][event] could not report stage=%s outcome=%s", stage, outcome)

    def _record_failure(self, stage, reason_code, message, exit_code=None):
        """Remember the first failure; later ones are logged but do not replace it."""
        message = je.truncate(message)
        if self.failure is not None:
            self.log.warning("[executor][failure] secondary failure not recorded: stage=%s reason=%s message=%s",
                             stage, reason_code, message)
            return
        self.failure = {"stage": stage, "reason_code": reason_code,
                        "message": message, "exit_code": exit_code}
        self.log.error("[executor][failure] stage=%s reason=%s exit_code=%s message=%s",
                       stage, reason_code, exit_code, message)
        self._report_job_event(stage, je.OUTCOME_FAILED, reason_code, message)

    def _failure_fields(self):
        if self.failure is None:
            return {}
        return {"stage": self.failure["stage"],
                "reason_code": self.failure["reason_code"],
                "exit_code": self.failure["exit_code"]}

    def _failure_status_message(self):
        failure = self.failure
        text = "%s failed (%s)" % (failure["stage"], failure["reason_code"])
        if failure["exit_code"] is not None:
            text += " exit code %s" % failure["exit_code"]
        if failure["message"]:
            text += ": %s" % failure["message"]
        return je.truncate(text)

    def _usage_fields(self):
        """Measured traffic for the final run record. Executors that cannot measure it report none."""
        return {}

    def _verdict_field(self):
        if self.trigger_verdict in (None, je.TRIGGER_NOT_CONFIGURED):
            return None
        return self.trigger_verdict

    def _trigger_note(self):
        if self.trigger_verdict == je.TRIGGER_NOT_MET:
            return "trigger NOT met at fire time (%s); gating is off so the experiment ran" % self.trigger_detail
        if self.trigger_verdict == je.TRIGGER_UNKNOWN:
            return "trigger verdict unknown: %s" % self.trigger_detail
        if self.trigger_verdict == je.TRIGGER_MET:
            return "trigger met at fire time (%s)" % self.trigger_detail
        return ""

    def _success_message(self):
        note = self._trigger_note()
        return "Done executing the job." + (" (%s)" % note if note else "")

    def _limit_status_message(self):
        """What whoever scheduled the run reads when the node stopped it.

        It says who stopped it and why, because the experiment itself is fine
        and the next thing that person would otherwise do is debug their image.
        """
        if self.limit_breach[0] == je.REASON_NODE_ON_STANDBY:
            return je.truncate(
                "Stopped because %s. The results collected up to the stop were uploaded."
                % self.limit_breach[1])
        return je.truncate(
            "Stopped by node %s at its owner's bandwidth policy: %s. The results "
            "collected up to the stop were uploaded."
            % (self.client_params["nodeid"], self.limit_breach[1]))

    def _record_limit_stop(self, reason_code, message):
        """Remember a policy stop and record it on the job's timeline."""
        if self.limit_breach is not None:
            return
        self.limit_breach = (reason_code, je.truncate(message))
        self.log.warning("[executor][limit] measurement stopped by node policy: "
                         "reason=%s message=%s", reason_code, message)
        self._report_job_event(je.STAGE_LIMIT, je.OUTCOME_STOPPED, reason_code, message)

    def _preparing_message(self):
        return "Preparing run"

    def _report_started(self):
        message = self._preparing_message()
        note = self._trigger_note()
        if note:
            message += "; " + note
        self._update_run(status="DEPLOYING",
                         status_message=je.truncate(message),
                         trigger_verdict=self._verdict_field())

    def _trigger_configured(self):
        """True or False from the orchestrator's job record, or None if it cannot be read."""
        try:
            res = MessageToDict(self.params["client"].get_job_by_id(self.client_params["jobid"]))
        except Exception:
            self.log.exception("[executor][trigger] could not read job record; trigger configuration unknown")
            return None
        if not res.get("exists"):
            return None
        return bool(res.get("trigger"))

    def _read_verdict_record(self, jobid):
        """Return ``(record, error)``; ``record`` is ``None`` when nothing is stored."""
        try:
            client = redis.Redis(host=cfg.REDIS_HOST, port=cfg.REDIS_PORT, db=cfg.REDIS_DB,
                                 socket_timeout=5)
            raw = client.get(je.trigger_verdict_key(jobid))
        except Exception as exc:
            return None, str(exc)
        if raw is None:
            return None, None
        try:
            return json.loads(raw), None
        except ValueError as exc:
            return None, "stored verdict is not valid JSON: %s" % exc

    def _evaluate_trigger(self):
        """Work out this run's trigger verdict. Returns True when the gate skips the run.

        Never raises. A trigger that cannot be evaluated is reported as UNKNOWN; it
        is not treated as a failure of the experiment.
        """
        jobid = self.client_params["jobid"]
        if self.params["server_mode"]:
            self.trigger_verdict = je.TRIGGER_NOT_CONFIGURED
            return False

        configured = self._trigger_configured()
        record, read_error = self._read_verdict_record(jobid)
        try:
            verdict, detail = je.trigger_verdict(
                record if read_error is None else None,
                datetime.utcnow(), cfg.TRIGGER_VERDICT_MAX_AGE_SECS, configured)
        except Exception as exc:
            verdict, detail = je.TRIGGER_UNKNOWN, "stored verdict is malformed: %s" % exc
        if read_error is not None and verdict == je.TRIGGER_UNKNOWN:
            detail = "could not read the node trigger record: %s" % je.truncate(read_error, 200)

        self.trigger_verdict = verdict
        self.trigger_detail = detail
        skip = je.should_skip_for_trigger(verdict, cfg.TRIGGER_GATE_ENABLED)
        self.log.info("[executor][trigger] jobid=%s verdict=%s gate=%s skip=%s detail=%s",
                      jobid, verdict, cfg.TRIGGER_GATE_ENABLED, skip, detail)
        return skip

    def _finish_skipped(self):
        """Terminal state for a run the trigger gate skipped. Nothing was deployed."""
        message = je.truncate("trigger NOT met at fire time (%s); the experiment was skipped by the trigger gate"
                              % self.trigger_detail)
        self._report_job_event(je.STAGE_TRIGGER, je.OUTCOME_SKIPPED, je.REASON_TRIGGER_NOT_MET, message)
        self._update_run(status=je.STATUS_SKIPPED,
                         status_message=message,
                         stage=je.STAGE_TRIGGER,
                         reason_code=je.REASON_TRIGGER_NOT_MET,
                         trigger_verdict=self.trigger_verdict,
                         end_time=str(time_now()))
        self.log.warning("[executor] run SKIPPED by trigger gate runid=%s jobid=%s",
                         self.client_params["runid"], self.client_params["jobid"])

    def _finalize(self):
        """Always runs: stop server and container, upload logs, write the terminal status."""
        try:
            self.finish_job()
        except Exception as exc:
            self.log.exception("[executor][finalize] finish failed; writing terminal FAILED status")
            self._record_failure(je.STAGE_FINISH, je.REASON_FINISH_FAILED, str(exc))
            # finish_job owns the normal upload. It did not get that far, so the
            # report is uploaded here instead: a run that failed while finishing
            # still has to leave something readable behind.
            blob_url = self._upload_report_best_effort()
            try:
                self._finish_job()
            except Exception:
                self.log.exception("[executor][finalize] container cleanup failed")
            try:
                self._update_run(status=je.STATUS_FAILED,
                                 status_message=self._failure_status_message(),
                                 end_time=str(time_now()),
                                 blob_url=blob_url,
                                 trigger_verdict=self._verdict_field(),
                                 **self._failure_fields())
            except Exception:
                self.log.exception("[executor][finalize] could not write terminal FAILED status")

    def _upload_report_best_effort(self):
        """Build and upload the run report outside the normal finish path.

        Returns a download URL, or ``""``. Never raises: it runs while a failure
        is already being reported, and must not replace it with its own.
        """
        try:
            for stream in (self.executor_log_stdout, self.executor_log_stderr):
                if stream and not stream.closed:
                    stream.flush()
        except Exception:
            self.log.exception("[executor][report] could not flush the executor log files")
        try:
            report = self._build_run_report()
        except Exception:
            self.log.exception("[executor][report] could not build the run report")
            return ""
        return run_report.upload_text(
            self.params["connection_string"], self.params["container"],
            run_report.report_blob_path(self.params["remote_path"],
                                        self.client_params["runid"]),
            report)

    def _check_execution(self):
        """Subclass hook: decide whether the execution ended acceptably."""

    # ------------------------------------------------------------------
    # run report
    # ------------------------------------------------------------------
    def _report_meta(self):
        """Subclass hook — extra ``(label, value)`` pairs for the run report."""
        return []

    def _report_sections(self):
        """Subclass hook — extra ``(heading, body)`` sections for the run report."""
        return []

    def _build_run_report(self):
        """Render this run's report.

        Called once the executor's own log files are closed, so the tails below
        are complete. It is written into the workdir -- and so into the uploaded
        archive -- and uploaded on its own, which is what a failed run links to
        when there is no archive to link to.
        """
        params = self.params
        failure = self.failure or {}
        if self.failure is None:
            outcome = self._success_message()
            status = je.STATUS_COMPLETE
        else:
            outcome = self._failure_status_message()
            status = je.STATUS_FAILED

        meta = [
            ("Run", self.client_params["runid"]),
            ("Job", self.client_params["jobid"]),
            ("Node", self.client_params["nodeid"]),
            ("User", self.client_params["userid"]),
            ("Status", status),
            ("Stage reached", self.stage),
            ("Failed at stage", failure.get("stage")),
            ("Reason code", failure.get("reason_code")),
            ("Exit code", failure.get("exit_code")),
            ("Trigger verdict", self.trigger_verdict),
            ("Job type", params["job_type"]),
            ("Overhead", params["overhead"]),
            ("Server mode", params["server_mode"]),
            ("Scheduled start (UTC)", params["start_date"]),
            ("Scheduled end (UTC)", params["end_date"]),
            ("Experiment length (s)", params["length_secs"]),
            ("Run started (UTC)", params["start_time"]),
            ("Report written (UTC)", str(time_now())),
            ("Azure container", params["container"]),
            ("Artifact path", params["remote_path"]),
        ] + self._report_meta()

        if params.get("storage_error"):
            meta.append(("Blob storage warning", je.truncate(params["storage_error"], 200)))

        sections = [("Outcome", outcome)]
        sections += self._report_sections()
        sections += [
            ("Experiment config (experiment-config.yaml)",
             run_report.tail(os.path.join(params["workdir"], "experiment-config.yaml"))),
            ("Executor stdout", run_report.tail(params["log_stdout_path"])),
            ("Executor stderr", run_report.tail(params["log_stderr_path"])),
        ]
        return run_report.build_report(
            "LEOScope run report: %s / %s" % (self.client_params["jobid"],
                                              self.client_params["runid"]),
            meta, sections)

    # ------------------------------------------------------------------
    # deploy
    # ------------------------------------------------------------------
    def _deploy_job(self):
        """Subclass hook — prepare environment before execution."""

    def deploy_job(self):
        runid = self.client_params["runid"]
        jobid = self.client_params["jobid"]
        self.log.info("[executor][deploy] START runid=%s jobid=%s server_mode=%s",
                      runid, jobid, self.params["server_mode"])

        if (not self.params["server_mode"]) and self.params["setup_server"]:
            server_node = self.params["server_node"]
            self.log.info("[executor][deploy] requesting SERVER_START on nodeid=%s "
                          "runid=%s ttl_secs=%d", server_node, runid, self.params["length_secs"])
            self.params["client"].update_run(
                status="DEPLOYING",
                status_message="Setting up server node %s" % server_node,
                **self.client_params)

            taskid = uuid.uuid4().hex
            timeout = self.params["length_secs"]
            self.params["client"].schedule_task(
                taskid=taskid,
                runid=self.params["runid"],
                jobid=self.params["jobid"],
                nodeid=server_node,
                _type="SERVER_START",
                ttl_secs=timeout)
            self.log.info("[executor][deploy] SERVER_START task created taskid=%s; "
                          "polling for TASK_COMPLETE (timeout=%ds)", taskid, timeout)

            poll_interval = 3
            elapsed = 0
            while elapsed < timeout:
                status = check_task_status(taskid, self.params["client"])
                self.log.info("[executor][deploy] server task poll: taskid=%s status=%s "
                              "elapsed=%ds timeout=%ds", taskid, status, elapsed, timeout)
                if status == "TASK_COMPLETE":
                    self.log.info("[executor][deploy] server node ready taskid=%s elapsed=%ds",
                                  taskid, elapsed)
                    break
                sleep(poll_interval)
                elapsed += poll_interval
            else:
                self.log.error("[executor][deploy] SERVER_START timed out after %ds "
                               "taskid=%s — proceeding without confirmed server", timeout, taskid)

        if self._route_enabled:
            self.log.info("[executor][deploy] adding host route dst=%s gw=%s dev=%s",
                          self._route_ip, self._route_gw, self._route_dev)
            route("del", self._route_ip, self._route_gw, self._route_dev)
            route("add", self._route_ip, self._route_gw, self._route_dev)
            self.log.info("[executor][deploy] host route applied")

        self._deploy_job()
        self.log.info("[executor][deploy] DONE runid=%s jobid=%s", runid, jobid)

    # ------------------------------------------------------------------
    # execute
    # ------------------------------------------------------------------
    def _execute_job(self):
        """Subclass hook — run the experiment."""

    def execute_job(self):
        runid = self.client_params["runid"]
        jobid = self.client_params["jobid"]
        self.log.info("[executor][execute] START runid=%s jobid=%s", runid, jobid)
        self.stage = je.STAGE_EXECUTE
        self.params["client"].update_run(
            status="EXECUTING",
            status_message="Executing job.",
            trigger_verdict=self._verdict_field(),
            **self.client_params)
        try:
            self._execute_job()
            self._check_execution()
            self.log.info("[executor][execute] DONE runid=%s jobid=%s failed=%s",
                          runid, jobid, self.failure is not None)
        except Exception as exc:
            self.log.exception("[executor][execute] EXCEPTION during job execution "
                               "runid=%s jobid=%s", runid, jobid)
            self._record_failure(self.stage, je.default_reason(self.stage, str(exc)), str(exc))

    # ------------------------------------------------------------------
    # finish / artifact upload
    # ------------------------------------------------------------------
    def _finish_job(self):
        """Subclass hook — cleanup after execution."""

    def finish_job(self):
        runid = self.client_params["runid"]
        jobid = self.client_params["jobid"]
        self.log.info("[executor][finish] START runid=%s jobid=%s", runid, jobid)

        # --- stop server if we started one ---
        if (not self.params["server_mode"]) and self.params["setup_server"]:
            server_node = self.params["server_node"]
            self.log.info("[executor][finish] sending SERVER_STOP to nodeid=%s runid=%s",
                          server_node, runid)
            self.params["client"].update_run(
                status="FINISHING",
                status_message="Stopping server node %s" % server_node,
                **self.client_params)
            taskid = uuid.uuid4().hex
            self.params["client"].schedule_task(
                taskid=taskid,
                runid=self.params["runid"],
                jobid=self.params["jobid"],
                nodeid=server_node,
                _type="SERVER_STOP",
                ttl_secs=self.params["length_secs"])
            self.log.info("[executor][finish] SERVER_STOP task created taskid=%s", taskid)

        # --- remove host route ---
        if self._route_enabled:
            self.log.info("[executor][finish] removing host route dst=%s gw=%s dev=%s",
                          self._route_ip, self._route_gw, self._route_dev)
            route("del", self._route_ip, self._route_gw, self._route_dev)
            self.log.info("[executor][finish] host route removed")

        # --- stop telemetry ---
        self.log.info("[executor][finish] stopping Starlink gRPC telemetry poll")
        self.terminal_grpc_poll.stop()

        workdir = self.params["workdir"]
        archive_path = "%s.zip" % workdir
        if self.params["server_mode"]:
            archive_path_remote = "%s/%s_server.zip" % (
                self.params["remote_path"], self.params["runid"])
        else:
            archive_path_remote = "%s/%s.zip" % (
                self.params["remote_path"], self.params["runid"])

        self.params["client"].update_run(
            status="FINISHING",
            status_message="Collecting artifacts.",
            **self.client_params)

        # --- close the log files, then archive ---
        # Order matters: these files are inside the workdir, so archiving before
        # closing them put a half-flushed copy of the executor's own log into
        # the zip -- exactly the part that explains a late failure.
        self.log.info("[executor][finish] flushing and closing executor log files")
        fileh = logging.StreamHandler(stream=sys.__stdout__)
        formatter = logging.Formatter(
            "%(asctime)s %(filename)s:%(lineno)s %(thread)d %(levelname)s %(message)s")
        fileh.setFormatter(formatter)
        root = logging.getLogger()
        for hdlr in root.handlers[:]:
            root.removeHandler(hdlr)
        root.addHandler(fileh)
        self.log = root  # keep using it

        sys.stdout = sys.__stdout__
        sys.stderr = sys.__stderr__
        self.executor_log_stdout.close()
        self.executor_log_stderr.close()

        # --- the run report: the one artifact that is always readable ---
        report = self._build_run_report()
        report_path = os.path.join(workdir, "run-report.txt")
        try:
            with open(report_path, "w") as handle:
                handle.write(report)
            self.log.info("[executor][finish] run report written to %s", report_path)
        except Exception:
            self.log.exception("[executor][finish] could not write the run report to %s",
                               report_path)

        self.log.info("[executor][finish] archiving workdir=%s → %s", workdir, archive_path)
        make_archive(workdir, archive_path)
        self.log.info("[executor][finish] archive created: %s (%.2f MB)",
                      archive_path, os.path.getsize(archive_path) / (1024 * 1024))

        # --- upload ---
        connection_string = self.params["connection_string"]
        container = self.params["container"]
        report_remote = run_report.report_blob_path(self.params["remote_path"],
                                                    self.client_params["runid"])
        self.log.info("[executor][finish][upload] START container=%s remote_path=%s",
                      container, archive_path_remote)
        archive_url = ""
        try:
            azclient = StorageDirectoryClient(connection_string, container)
            azclient.upload_file(archive_path, archive_path_remote)
            self.log.info("[executor][finish][upload] upload complete: %s", archive_path_remote)
            try:
                archive_url = azclient.get_sas_url(archive_path_remote)
                self.log.info("[executor][finish][upload] SAS URL generated runid=%s "
                              "url_prefix=%s...", runid, archive_url[:80] if archive_url else "")
            except Exception:
                self.log.exception("[executor][finish][upload] FAILED to generate SAS URL "
                                   "runid=%s remote=%s", runid, archive_path_remote)
        except Exception as exc:
            # Not re-raised: the report below is uploaded on its own so the run
            # still has something to show, and the failure is recorded as the
            # run's outcome rather than as an unexplained empty blob_url.
            self.log.exception("[executor][finish][upload] FAILED to upload artifact "
                               "runid=%s archive=%s remote=%s container=%s",
                               runid, archive_path, archive_path_remote, container)
            reason = je.classify_storage_error(str(exc)) or je.REASON_ARTIFACT_UPLOAD_FAILED
            hint = je.storage_hint(reason)
            self._record_failure(je.STAGE_FINISH, reason,
                                 "%s %s" % (exc, hint) if hint else str(exc))

        # The report goes up separately as well as inside the zip, so a failed
        # run is readable without downloading and unpacking the artifacts.
        report_url = run_report.upload_text(connection_string, container, report_remote, report)

        # A run that reached the node always links to something: its artifacts
        # when they were uploaded, otherwise its report.
        blob_url = archive_url or report_url

        # --- update run with blob URL and clearing status ---
        self.params["client"].update_run(
            blob_url=blob_url,
            status="FINISHING",
            status_message="Clearing local artifacts.",
            **self.client_params)

        # --- clean up local files ---
        if not blob_url:
            # Nothing reached storage, so these are the only copy of the run's
            # results. Deleting them would destroy the measurement over what is
            # usually a fixable credential problem; they are left for recovery.
            self.log.error("[executor][finish] nothing could be uploaded for runid=%s — "
                           "keeping the local archive %s and workdir %s so the results "
                           "can be recovered once storage works again",
                           runid, archive_path, workdir)
        else:
            self.log.info("[executor][finish] removing local archive %s", archive_path)
            try:
                os.remove(archive_path)
            except Exception:
                self.log.warning("[executor][finish] could not remove archive %s", archive_path)
            self.log.info("[executor][finish] removing local workdir %s", workdir)
            try:
                shutil.rmtree(workdir)
            except Exception:
                self.log.warning("[executor][finish] could not remove workdir %s", workdir)

        self._finish_job()

        end_time = str(time_now())
        if self.failure is not None:
            outcome = {"status": je.STATUS_FAILED, "status_message": self._failure_status_message()}
        elif self.limit_breach is not None:
            outcome = {"status": je.STATUS_STOPPED,
                       "status_message": self._limit_status_message(),
                       "stage": je.STAGE_LIMIT,
                       "reason_code": self.limit_breach[0]}
        else:
            outcome = {"status": "COMPLETE", "status_message": self._success_message()}
        self.log.info("[executor][finish] marking run %s runid=%s jobid=%s end_time=%s",
                      outcome["status"], runid, jobid, end_time)
        self.params["client"].update_run(
            end_time=end_time,
            blob_url=blob_url,
            trigger_verdict=self._verdict_field(),
            **outcome,
            **self._failure_fields(),
            **self._usage_fields(),
            **self.client_params)
        self.log.info("[executor][finish] DONE runid=%s jobid=%s", runid, jobid)

    # ------------------------------------------------------------------
    def run(self):
        if self.params["terminate"]["flag"]:
            runid = self.client_params["runid"]
            status = self.params["terminate"]["status"]
            reason = self.params["terminate"]["reason"]
            self.log.warning("[executor] run TERMINATED before start: "
                             "runid=%s status=%s reason=%s", runid, status, reason)
            self.params["client"].update_run(
                status=status,
                status_message=reason,
                **self.client_params)
        else:
            try:
                if self._evaluate_trigger():
                    self._finish_skipped()
                    return
                self._report_started()
                self.stage = je.STAGE_DEPLOY
                self.deploy_job()
                if self.failure is None:
                    self.execute_job()
            except Exception as exc:
                self.log.exception("[executor] lifecycle raised at stage=%s", self.stage)
                self._record_failure(self.stage, je.default_reason(self.stage, str(exc)), str(exc))
            self._finalize()


class LeotestExecutorDocker(LeotestExecutor):
    """Docker-based executor: pulls image, runs container, streams logs, enforces TTL."""

    def __init__(self, params: dict):
        super().__init__(params)
        self.docker_client = docker.from_env()
        base_name = self.params["experiment"]["docker"]["execute"]["name"]
        self.container_name = f"{base_name}_{self.params['jobid']}_{self.params['runid']}"
        if self.params["server_mode"]:
            self.container_name += "_server"
        self.log.info("[executor][docker] container_name=%s", self.container_name)
        self.container_start_error = None

        # The node owner's bandwidth and data-volume policy, sampled once a
        # second while the container runs. Built here and started once the
        # container is actually up, so the first sample is a real baseline.
        # The node record is read again every few seconds while the run goes,
        # so a policy tightened or a standby set mid-run is acted on; and every
        # experiment container on the node is summed against the rate caps.
        stats_reader = DockerStatsReader(self.docker_client, self.container_name, self.log)
        self.bandwidth_guard = BandwidthGuard(
            policy=self.params.get("bandwidth_policy"),
            stats_reader=stats_reader,
            stop_container=self._stop_container_for_limit,
            log=self.log,
            artifact_dir=self.params["workdir"],
            csv_path=os.path.join(self.params["workdir"], "bandwidth.csv"),
            refresh=self._refresh_node_state,
            node_reader=stats_reader.read_node,
            own_name=self.container_name)

    def _refresh_node_state(self):
        """The node's current policy and service mode, for the bandwidth guard."""
        nodeid = self.params["nodeid"]
        res = MessageToDict(self.params["client"].get_nodes(nodeid=nodeid),
                            including_default_value_fields=True)
        nodes = res.get("nodes") or []
        if not nodes:
            raise LookupError("node %s is not in the node registry" % nodeid)
        return node_state_from_record(nodes[0], nodeid)

    def _usage_fields(self):
        try:
            measured = self.bandwidth_guard.transferred()
        except Exception:
            self.log.exception("[executor][docker] could not read the measured traffic")
            return {}
        if measured is None:
            return {}
        download_bytes, upload_bytes = measured
        return {"download_bytes": download_bytes, "upload_bytes": upload_bytes}

    def _deploy_job(self):
        """Pull image; remove any stale instance from a previous failed run."""
        image = self._configured_image()
        self.log.info("[executor][docker][deploy] pulling image=%s", image)
        self.stage = je.STAGE_IMAGE_PULL
        try:
            self.docker_client.images.pull(image)
            self.stage = je.STAGE_DEPLOY
            self.log.info("[executor][docker][deploy] image pull complete: %s", image)
        except Exception:
            self.log.exception("[executor][docker][deploy] image pull FAILED for %s", image)
            raise

        # Remove stale container from a previous run with same name
        try:
            stale = self.docker_client.containers.get(self.container_name)
            self.log.warning("[executor][docker][deploy] stale container found name=%s status=%s "
                             "— stopping and removing", self.container_name, stale.status)
            stale.stop()
            stale.remove()
            self.log.info("[executor][docker][deploy] stale container removed name=%s",
                          self.container_name)
        except docker.errors.NotFound:
            self.log.info("[executor][docker][deploy] no stale container found name=%s",
                          self.container_name)
        except Exception:
            self.log.exception("[executor][docker][deploy] error cleaning up stale container "
                               "name=%s", self.container_name)

    def _execute_job(self):
        """Launch container in background thread; enforce TTL; stream logs."""
        runid = self.client_params["runid"]
        jobid = self.client_params["jobid"]

        # BUG FIX: server_mode determines which TTL to enforce
        if self.params["server_mode"]:
            ttl_secs = self.params["ttl_secs"]
            self.log.info("[executor][docker][execute] SERVER MODE runid=%s ttl_secs=%d",
                          runid, ttl_secs)
        else:
            ttl_secs = self.params["length_secs"]
            self.log.info("[executor][docker][execute] CLIENT MODE runid=%s length_secs=%d",
                          runid, ttl_secs)

        # Start the container in a background thread (it blocks on log streaming)
        thread = threading.Thread(
            target=self._execute_job_loop,
            name=self.container_name,
            daemon=True)
        thread.start()
        self.log.info("[executor][docker][execute] container thread started name=%s",
                      self.container_name)

        self.stage = je.STAGE_CONTAINER
        # --- Wait for the container to reach 'running' state ---
        time_start = time_now()
        delta = 0
        container_started = False
        while delta <= ttl_secs:
            try:
                container = self.docker_client.containers.get(self.container_name)
                if container.status == "running":
                    container_started = True
                    if self.params["server_mode"]:
                        self.log.info("[executor][docker][execute] container running in SERVER mode "
                                      "— updating task TASK_COMPLETE taskid=%s",
                                      self.params["taskid"])
                        self.params["client"].update_task(
                            taskid=self.params["taskid"], status="TASK_COMPLETE")
                    else:
                        self.log.info("[executor][docker][execute] container is running "
                                      "runid=%s elapsed=%ds", runid, delta)
                    break
                else:
                    self.log.debug("[executor][docker][execute] waiting for container to start "
                                   "name=%s status=%s elapsed=%ds",
                                   self.container_name, container.status, delta)
            except docker.errors.NotFound:
                self.log.debug("[executor][docker][execute] container not yet visible name=%s "
                               "elapsed=%ds", self.container_name, delta)
            except Exception:
                self.log.exception("[executor][docker][execute] unexpected error polling "
                                   "container start name=%s", self.container_name)
                break

            # BUG FIX: thread.is_alive is a method, not a boolean attribute
            if not thread.is_alive():
                self.log.warning("[executor][docker][execute] container thread exited before "
                                 "container reached 'running' state name=%s elapsed=%ds",
                                 self.container_name, delta)
                break

            sleep(2)
            delta = int((time_now() - time_start).total_seconds())

        if not container_started:
            self.log.error("[executor][docker][execute] container failed to start within %ds "
                           "runid=%s name=%s", ttl_secs, runid, self.container_name)

        if container_started:
            self.bandwidth_guard.start()

        # Subtract start-up latency from the remaining TTL so we honour strict boundaries
        remaining_ttl = max(0, ttl_secs - delta)
        self.log.info("[executor][docker][execute] startup_delta=%ds remaining_ttl=%ds runid=%s",
                      delta, remaining_ttl, runid)

        # --- Enforce TTL: wait for container to exit or kill it ---
        time_start = time_now()
        delta = 0
        last_log_tick = -1
        while _container_is_running(self.docker_client, self.container_name) and delta <= remaining_ttl:
            if self.bandwidth_guard.breached():
                # The guard has already stopped the container; waiting out the
                # rest of the TTL here would only delay the run's own cleanup.
                self.log.info("[executor][docker][execute] node bandwidth policy ended the "
                              "measurement at elapsed=%ds runid=%s", delta, runid)
                break
            sleep(1)
            delta = int((time_now() - time_start).total_seconds())
            tick = delta // 10
            if tick != last_log_tick:
                self.log.info("[executor][docker][execute] container running: "
                              "elapsed=%ds remaining_ttl=%ds runid=%s name=%s",
                              delta, remaining_ttl, runid, self.container_name)
                last_log_tick = tick

        breach = self.bandwidth_guard.stop()
        if breach is not None:
            self._record_limit_stop(*breach)

        if _container_is_running(self.docker_client, self.container_name):
            self.container_ttl_stopped = self.limit_breach is None
            self.log.warning("[executor][docker][execute] TTL exceeded (%ds) — stopping container "
                             "runid=%s name=%s", remaining_ttl, runid, self.container_name)
            try:
                container = self.docker_client.containers.get(self.container_name)
                container.stop()
                self.log.info("[executor][docker][execute] container stopped by TTL runid=%s "
                              "name=%s", runid, self.container_name)
            except docker.errors.NotFound:
                self.log.info("[executor][docker][execute] container already gone when we tried "
                              "to stop it name=%s", self.container_name)
            except Exception:
                self.log.exception("[executor][docker][execute] error stopping container "
                                   "name=%s", self.container_name)
        else:
            self.log.info("[executor][docker][execute] container no longer running runid=%s "
                          "name=%s elapsed=%ds (exit status is checked separately)",
                          runid, self.container_name, delta)

        thread.join(timeout=30)
        if thread.is_alive():
            self.log.warning("[executor][docker][execute] log-streaming thread still alive "
                             "after 30s join name=%s", self.container_name)

    def _stop_container_for_limit(self):
        """Stop the experiment container because the node's policy says to.

        Called from the guard thread. ``stop`` rather than ``kill`` so the
        experiment gets its SIGTERM and can flush whatever it has collected --
        the point is to end the measurement, not to lose it.
        """
        try:
            self.docker_client.containers.get(self.container_name).stop()
            self.log.info("[executor][limit] container stopped by the node's bandwidth "
                          "policy name=%s", self.container_name)
        except docker.errors.NotFound:
            self.log.info("[executor][limit] container already gone when the policy "
                          "stop fired name=%s", self.container_name)

    def _execute_job_loop(self):
        """Launch container (blocking) and stream its stdout/stderr to the executor log."""
        runid = self.client_params["runid"]
        jobid = self.client_params["jobid"]

        src_path = os.path.join(
            self.params["executor"]["docker"]["execute"]["volume"]["source"],
            self.params["expdir"])
        dst_path = self.params["executor"]["docker"]["execute"]["volume"]["dest"]

        network_mode = None
        network = None
        if "network" in self.params["executor"]["docker"]["execute"]:
            network = self.params["executor"]["docker"]["execute"]["network"]
        else:
            network_mode = "host"

        image = self.params["experiment"]["docker"]["image"]

        environment = ["LEOTEST_SERVER=0"]
        if self.params["server_mode"]:
            environment = ["LEOTEST_SERVER=1"]
        environment.append("LEOTEST_JOBID=%s" % self.params["jobid"])
        environment.append("LEOTEST_NODEID=%s" % self.params["nodeid"])
        if self.params["server_ip"]:
            environment.append("LEOTEST_SERVERIP=%s" % self.params["server_ip"])
            environment.append("LEOTEST_SERVER_NODEID=%s" % self.params["server_node"])
        else:
            environment.append("LEOTEST_SERVERIP=None")
            environment.append("LEOTEST_SERVER_NODEID=None")

        shared = {src_path: {"bind": dst_path, "mode": "rw"}}

        labels = {
            "runid": self.params["runid"],
            "jobid": self.params["jobid"],
            "userid": self.params["userid"],
            "start_time": self.params["start_time"],
            "start_date": self.params["start_date"],
            "end_date": self.params["end_date"],
            "type": self.params["job_type"],
            "overhead": "true" if self.params["overhead"] else "false",
            "server": "true" if self.params["server_mode"] else "false",
            "leotest": "true",
        }

        self.log.info("[executor][docker][run] launching container name=%s image=%s "
                      "network=%s network_mode=%s volume_src=%s volume_dst=%s "
                      "env=%s runid=%s jobid=%s",
                      self.container_name, image, network, network_mode,
                      src_path, dst_path, environment, runid, jobid)

        try:
            output = self.docker_client.containers.run(
                image=image,
                user=os.getuid(),
                detach=False,
                name=self.container_name,
                network_mode=network_mode,
                privileged=False,
                network=network,
                stdin_open=True,
                tty=False,
                mem_limit="512m",
                volumes=shared,
                stdout=True,
                stderr=True,
                stream=True,
                environment=environment,
                labels=labels,
            )
            self.log.info("[executor][docker][run] container started — streaming logs "
                          "name=%s runid=%s", self.container_name, runid)
        except Exception as exc:
            if isinstance(exc, docker.errors.ContainerError):
                self.log.info("[executor][docker][run] container exited with code=%s name=%s runid=%s",
                              exc.exit_status, self.container_name, runid)
            else:
                self.container_start_error = je.truncate(str(exc))
                self.log.exception("[executor][docker][run] containers.run() raised name=%s "
                               "runid=%s — falling back to container.logs()", self.container_name, runid)
            try:
                container = self.docker_client.containers.get(self.container_name)
                output = container.logs(stdout=True, stderr=True, stream=True)
            except Exception:
                self.log.exception("[executor][docker][run] ALSO failed to get container logs "
                                   "name=%s runid=%s — giving up", self.container_name, runid)
                return

        self.log.info("[executor][docker][run] === LOG STREAM START name=%s ===",
                      self.container_name)
        try:
            for line in output:
                self.log.info("[container|%s] %s", self.container_name,
                              line.decode("utf-8", errors="replace").rstrip())
        except StopIteration:
            pass
        except Exception:
            self.log.exception("[executor][docker][run] error reading container log stream "
                               "name=%s runid=%s", self.container_name, runid)
        self.log.info("[executor][docker][run] === LOG STREAM END name=%s ===",
                      self.container_name)

    def _preparing_message(self):
        image = ((self.params.get("experiment") or {}).get("docker") or {}).get("image")
        return "Pulling image %s" % (image or "(not configured)")

    def _configured_image(self):
        image = ((self.params.get("experiment") or {}).get("docker") or {}).get("image")
        if not image:
            self.stage = je.STAGE_CONFIG
            raise ValueError("experiment config has no docker.image")
        return image

    def _check_execution(self):
        """Classify how the container ended from Docker's own state.

        The log-streaming thread does not reliably report the exit code, so it is
        read here. A container stopped by our own TTL ends non-zero by design and
        is not a failure.
        """
        self.stage = je.STAGE_CONTAINER
        try:
            container = self.docker_client.containers.get(self.container_name)
        except docker.errors.NotFound:
            self._record_failure(je.STAGE_CONTAINER, je.REASON_CONTAINER_START_FAILED,
                                 self.container_start_error or "container %s was never created"
                                 % self.container_name)
            return
        except Exception as exc:
            self._record_failure(je.STAGE_CONTAINER, je.REASON_CONTAINER_STATE_UNKNOWN,
                                 "could not inspect container: %s" % exc)
            return

        state = container.attrs.get("State") or {}
        started_at = state.get("StartedAt") or ""
        if not started_at or started_at.startswith("0001-01-01"):
            self._record_failure(je.STAGE_CONTAINER, je.REASON_CONTAINER_START_FAILED,
                                 self.container_start_error or "container was never started")
            return

        exit_code = state.get("ExitCode")
        running = bool(state.get("Running"))
        reason = je.classify_container_exit(exit_code, self.container_ttl_stopped, running,
                                            limit_stopped=self.limit_breach is not None)
        if reason is None:
            if self.limit_breach is not None and exit_code not in (None, 0):
                self.log.info("[executor][docker][check] container stopped by the node's "
                              "bandwidth policy with exit=%s (expected)", exit_code)
            elif self.container_ttl_stopped and exit_code not in (None, 0):
                self.log.info("[executor][docker][check] container stopped by TTL with exit=%s (expected)",
                              exit_code)
            return
        if reason == je.REASON_CONTAINER_STOP_FAILED:
            message = "container still running after the TTL stop"
        elif reason == je.REASON_CONTAINER_STATE_UNKNOWN:
            message = "container exit code is not available"
        else:
            message = "container exited with code %s%s" % (
                exit_code, " (killed: out of memory)" if state.get("OOMKilled") else "")
        self._record_failure(je.STAGE_CONTAINER, reason, message, exit_code=exit_code)

    def _report_meta(self):
        image = ((self.params.get("experiment") or {}).get("docker") or {}).get("image")
        meta = [("Docker image", image), ("Container", self.container_name)]
        meta += self.bandwidth_guard.summary()
        if self.container_start_error:
            meta.append(("Container start error", self.container_start_error))
        try:
            state = self.docker_client.containers.get(self.container_name).attrs.get("State") or {}
        except Exception:
            meta.append(("Container state", "not available (the container is gone)"))
            return meta
        meta += [("Container exit code", state.get("ExitCode")),
                 ("Container started at", state.get("StartedAt")),
                 ("Container finished at", state.get("FinishedAt")),
                 ("Container OOM killed", state.get("OOMKilled")),
                 ("Stopped by its TTL", self.container_ttl_stopped)]
        if (state.get("Error") or "").strip():
            meta.append(("Container error", state["Error"]))
        return meta

    def _report_sections(self):
        """The experiment container's own output, read back from Docker.

        The streamed copy in the executor log is interleaved with the executor's
        own lines; this is the experiment's stdout and stderr on their own, which
        is what someone debugging their image wants to read first. Read before
        ``_finish_job`` removes the container.
        """
        try:
            container = self.docker_client.containers.get(self.container_name)
            logs = container.logs(stdout=True, stderr=True, tail=2000)
        except docker.errors.NotFound:
            return [("Container output",
                     "(the container %s does not exist, so it produced no output)"
                     % self.container_name)]
        except Exception as exc:
            return [("Container output", "(could not be read from Docker: %s)" % exc)]
        sections = [("Container output (last 2000 lines)",
                     logs.decode("utf-8", errors="replace") if logs else "(empty)")]
        if self.limit_breach is not None and self.limit_breach[0] == je.REASON_NODE_ON_STANDBY:
            sections.insert(0, ("Why this measurement was stopped", (
                "The measurement was stopped because %s. The data collected up to the stop "
                "was uploaded; nothing is wrong with the experiment itself. It runs again "
                "once the node is active." % self.limit_breach[1])))
        elif self.limit_breach is not None:
            sections.insert(0, ("Why this measurement was stopped", (
                "Node %s stopped the measurement to stay inside the limits its owner set "
                "for this node.\n\n%s\n\nThe per-second trace the decision was made from is "
                "in bandwidth.csv, next to this report. The data collected up to the stop "
                "was uploaded; nothing is wrong with the experiment itself. To measure past "
                "this point, pick a node with a higher allowance, or shorten the run."
                % (self.client_params["nodeid"], self.limit_breach[1]))))
        return sections

    def _finish_job(self):
        """Stop and remove the experiment container."""
        self.bandwidth_guard.stop()
        try:
            container = self.docker_client.containers.get(self.container_name)
            self.log.info("[executor][docker][finish] stopping container name=%s status=%s",
                          self.container_name, container.status)
            container.stop()
            container.remove()
            self.log.info("[executor][docker][finish] container stopped and removed name=%s",
                          self.container_name)
        except docker.errors.NotFound:
            self.log.info("[executor][docker][finish] container already gone name=%s",
                          self.container_name)
        except Exception:
            self.log.exception("[executor][docker][finish] error removing container name=%s",
                               self.container_name)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def report_pre_run_failure(client, runid, jobid, nodeid, userid, start_time,
                           stage, reason_code, message, report=None):
    """Record a failure that happened before the executor could start its run.

    Writes a FAILED run row (so it appears in the runs tab) and a job event.
    Both writes are best effort: the process is about to exit with the original error.

    :param report: ``(connection_string, container, blob_path, text)`` for a run
        report to upload and link from the run row. Optional: at the earliest
        failures there is no Azure configuration to upload it with.
    """
    message = je.truncate(message)
    blob_url = ""
    if report:
        blob_url = run_report.upload_text(*report)
    try:
        client.update_run(
            runid=runid, jobid=jobid, nodeid=nodeid, userid=userid, start_time=start_time,
            status=je.STATUS_FAILED,
            status_message=je.truncate("%s failed (%s): %s" % (stage, reason_code, message)),
            blob_url=blob_url,
            stage=stage, reason_code=reason_code)
    except Exception:
        log.exception("[executor] could not write FAILED run row runid=%s", runid)
    try:
        client.report_job_event(
            jobid=jobid, stage=stage, outcome=je.OUTCOME_FAILED, reason_code=reason_code,
            message=message, runid=runid, nodeid=nodeid, userid=userid,
            occurrence=start_time, source="executor")
    except Exception:
        log.exception("[executor] could not report job event runid=%s", runid)


def fetch_config_files(client, jobid, connection_string, container,
                       experiment_config_remote, experiment_args_remote,
                       experiment_config_dst, experiment_args_dst, log_run):
    """Put the job's experiment config and args on disk for this run.

    Returns a storage warning string, or ``None`` when blob storage was fine.

    The blob copies of these two files are a convenience, not the source of
    truth: the orchestrator holds the job's config and serves it over gRPC. So
    every blob call here is best effort. Blob storage being unusable -- a
    rotated account key, an expired SAS, the wrong container -- used to fail the
    run at the CONFIG stage before the experiment was ever deployed, and report
    it as though the experiment's own config were at fault. Now the run goes
    ahead, and storage is reported at the FINISH stage, where the artifacts
    genuinely need it and the reason code says what is wrong.

    Only a config that cannot be obtained from either source raises.
    """
    state = {"storage_error": None}

    def try_download(remote, dst, what):
        """Download a blob if it is there. Returns whether ``dst`` was written."""
        try:
            blob = StorageDirectoryClient(connection_string, container)
        except Exception as exc:
            state["storage_error"] = str(exc)
            log_run.warning("[executor][config] blob storage is not usable with the "
                            "orchestrator's global config (container=%s): %s",
                            container, exc)
            return False
        try:
            if not blob.check_blob_exists(remote):
                log_run.info("[executor][config] %s not in blob storage "
                             "(container=%s blob=%s)", what, container, remote)
                return False
            log_run.info("[executor][config] downloading %s from blob: container=%s "
                         "blob=%s → %s", what, container, remote, dst)
            download_file(connection_string, container, remote, dst)
            return True
        except Exception as exc:
            state["storage_error"] = str(exc)
            log_run.warning("[executor][config] could not read %s from blob storage "
                            "(container=%s blob=%s): %s — falling back to the "
                            "orchestrator", what, container, remote, exc)
            return False

    record = {}

    def job_record():
        """The job as the orchestrator holds it, fetched at most once."""
        if not record:
            record.update(MessageToDict(client.get_job_by_id(jobid)))
        return record

    # --- experiment-config.yaml ---
    if not try_download(experiment_config_remote, experiment_config_dst, "experiment-config"):
        log_run.info("[executor][config] fetching experiment-config from the "
                     "orchestrator for jobid=%s → %s", jobid, experiment_config_dst)
        try:
            exp_config_yaml = job_record().get("config", "")
            if not str(exp_config_yaml).strip():
                raise ValueError(
                    "the orchestrator holds no experiment config for job %s" % jobid)
            with open(experiment_config_dst, "w") as handle:
                handle.write(exp_config_yaml)
            log_run.info("[executor][config] experiment-config written to %s (%d bytes)",
                         experiment_config_dst, len(exp_config_yaml))
        except Exception:
            log_run.exception("[executor][config] FAILED to fetch experiment-config for "
                              "jobid=%s", jobid)
            raise

    # --- experiment-args.json ---
    if not try_download(experiment_args_remote, experiment_args_dst, "experiment-args"):
        log_run.info("[executor][config] writing experiment-args from the orchestrator's "
                     "job record for jobid=%s → %s", jobid, experiment_args_dst)
        # BUG FIX: the 'config' key check belongs on the job record (dict), not on
        # exp_config_yaml (string). Previously: `if 'config' in exp_config:` where
        # exp_config was the YAML string -- always True, since it searched substrings.
        args_to_dump = {k: v for k, v in job_record().items() if k != "config"}
        with open(experiment_args_dst, "w") as handle:
            json.dump(args_to_dump, handle, indent=2)
        log_run.info("[executor][config] experiment-args written to %s", experiment_args_dst)

    return state["storage_error"]


def build_arg_parser():
    """The executor's command line.

    Lifted out of main() so the node's schedulers can be checked against it:
    passing a flag that is not declared here is what silently killed every
    scheduled run before 2026-10-27.
    """
    parser = argparse.ArgumentParser(description="LEOScope experiment executor.")

    # server-mode args
    parser.add_argument("--taskid", metavar="TASKID", type=str, required=False)
    parser.add_argument("--runid",  metavar="RUNID",  type=str, required=False)
    parser.add_argument("--server", action="store_true")
    parser.add_argument("--no-server", dest="server", action="store_false")
    parser.set_defaults(server=False)
    parser.add_argument("--ttl-secs", metavar="TTL", type=int, default=300)

    # common args
    parser.add_argument("--setup-server",    action="store_true")
    parser.add_argument("--no-setup-server", dest="setup_server", action="store_false")
    parser.set_defaults(setup_server=False)
    parser.add_argument("--server-node",   metavar="NODEID", type=str, required=False)
    parser.add_argument("--length-secs",   metavar="LENGTH", type=int)
    parser.add_argument("--jobid",         metavar="JOBID",  type=str)
    parser.add_argument("--userid",        metavar="USERID", type=str)
    parser.add_argument("--nodeid",        metavar="NODEID", type=str)
    parser.add_argument("--access-token",  metavar="TOKEN",  type=str)
    parser.add_argument("--start-date",    metavar="START_DATE", type=str)
    parser.add_argument("--end-date",      metavar="END_DATE",   type=str)
    parser.add_argument("--resched-buffer", metavar="SECONDS", type=int,
                        default=cfg.SCHEDULER_RESCHED_BUFFER_SECS)
    parser.add_argument("--grpc-hostname", metavar="HOST", type=str,
                        default=cfg.GRPC_HOSTNAME)
    parser.add_argument("--grpc-port",     metavar="PORT", type=int,
                        default=cfg.GRPC_PORT)
    parser.add_argument("--mode",  metavar="MODE",     type=str, choices=["docker"])
    parser.add_argument("--type",  metavar="JOB_TYPE", type=str, choices=["cron", "atq"])
    overhead_grp = parser.add_mutually_exclusive_group(required=False)
    overhead_grp.add_argument("--overhead",    dest="overhead", action="store_true")
    overhead_grp.add_argument("--no-overhead", dest="overhead", action="store_false")
    parser.set_defaults(overhead=True)
    parser.add_argument("--workdir",         type=str, default=cfg.ARTIFACTDIR)
    parser.add_argument("--executor-config", type=str, default=cfg.EXECUTOR_CONFIG)
    return parser


def main():
    # Minimal bootstrap logging until we open the per-run log file
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(filename)s:%(lineno)s %(thread)d %(levelname)s %(message)s",
        stream=sys.stdout)

    log_bootstrap = logging.getLogger(__name__)
    log_bootstrap.info("[executor] ===== LEOScope Executor Starting =====")
    cfg.log_config_summary()

    parser = build_arg_parser()

    # parse_known_args, not parse_args: an unrecognised flag used to make
    # argparse exit 2 before the run began, and atd mailed that message into a
    # container with no MTA, so the run vanished without a trace. An unexpected
    # flag is now a logged warning -- the run still happens, and if it really
    # cannot, it fails somewhere that reports.
    args, unknown_args = parser.parse_known_args()
    if unknown_args:
        log_bootstrap.warning("[executor] ignoring arguments this executor does not "
                              "declare: %s", " ".join(unknown_args))

    taskid       = None
    runid        = None
    jobid        = args.jobid
    nodeid       = args.nodeid
    userid       = args.userid
    job_type     = args.type
    overhead     = args.overhead
    start_date   = args.start_date
    end_date     = args.end_date
    access_token = args.access_token

    log_bootstrap.info("[executor] args: jobid=%s nodeid=%s userid=%s type=%s "
                       "overhead=%s server_mode=%s setup_server=%s server_node=%s "
                       "length_secs=%s ttl_secs=%s grpc=%s:%d",
                       jobid, nodeid, userid, job_type, overhead, args.server,
                       args.setup_server, args.server_node,
                       args.length_secs, args.ttl_secs, args.grpc_hostname, args.grpc_port)

    # ------------------------------------------------------------------
    # gRPC client
    # ------------------------------------------------------------------
    log_bootstrap.info("[executor] connecting to orchestrator grpc=%s:%d nodeid=%s",
                       args.grpc_hostname, args.grpc_port, nodeid)
    client = LeotestClient(
        grpc_hostname=args.grpc_hostname,
        grpc_port=args.grpc_port,
        userid=nodeid,
        access_token=access_token)

    # ------------------------------------------------------------------
    # Global config (Azure fallback if experiment YAML has no cloud_config)
    # ------------------------------------------------------------------
    log_bootstrap.info("[executor] fetching global config from orchestrator")
    try:
        res = client.get_config()
        global_config = MessageToDict(res).get("config", {})
        blob_cfg = global_config.get("datastore", {}).get("blob", {})
        connection_string_global = blob_cfg.get("connectionString", "")
        container_global = blob_cfg.get("container", "")
        artifact_path_global = blob_cfg.get("artifactPath", cfg.AZURE_ARTIFACT_PATH)
        log_bootstrap.info("[executor] global config fetched: container=%s artifact_path=%s",
                           container_global, artifact_path_global)
    except Exception:
        log_bootstrap.exception("[executor] FAILED to fetch global config — using env defaults")
        connection_string_global = cfg.AZURE_CONNECTION_STRING
        container_global = cfg.AZURE_CONTAINER
        artifact_path_global = cfg.AZURE_ARTIFACT_PATH

    # ------------------------------------------------------------------
    # Server IP (needed before run ID is known)
    # ------------------------------------------------------------------
    server_ip = None
    if args.setup_server and args.server_node:
        log_bootstrap.info("[executor] fetching public_ip for server_node=%s", args.server_node)
        try:
            res = client.get_nodes(nodeid=args.server_node)
            msg = MessageToDict(res).get("nodes", [])
            if msg:
                server_ip = msg[0].get("publicIp")
                log_bootstrap.info("[executor] server_node=%s public_ip=%s",
                                   args.server_node, server_ip)
            else:
                log_bootstrap.warning("[executor] server_node=%s not found in node registry",
                                      args.server_node)
        except Exception:
            log_bootstrap.exception("[executor] FAILED to fetch server node IP server_node=%s",
                                    args.server_node)

    # ------------------------------------------------------------------
    # Scavenger mode check
    # ------------------------------------------------------------------
    log_bootstrap.info("[executor] checking scavenger mode for nodeid=%s", nodeid)
    terminate = {"flag": False, "status": "None", "reason": "None"}
    try:
        res = client.get_scavenger_status(nodeid)
        msg = MessageToDict(res)
        log_bootstrap.info("[executor] scavenger_status response: %s", msg)

        if msg.get("found"):
            scavenger_active = msg.get("scavengerModeActive", False)
            log_bootstrap.info("[executor] scavenger_mode_active=%s overhead=%s job_type=%s",
                               scavenger_active, overhead, job_type)

            if scavenger_active and overhead:
                log_bootstrap.warning("[executor] SCAVENGER MODE is active and job is overhead "
                                      "— attempting to terminate/reschedule jobid=%s", jobid)
                terminate["flag"] = True
                terminate["status"] = "TERMINATED"
                terminate["reason"] = "job run terminated: scavenger mode is active."

                if job_type == "atq":
                    starttime = time_now() + timedelta(seconds=int(args.resched_buffer))
                    log_bootstrap.info("[executor] rescheduling ATQ job jobid=%s "
                                       "new_start=%s end_date=%s", jobid, starttime, end_date)
                    try:
                        ret = client.reschedule_job_nearest(jobid, str(starttime), str(end_date))
                        ret_msg = MessageToDict(ret)
                        if ret_msg.get("rescheduled"):
                            log_bootstrap.info("[executor] ATQ job rescheduled jobid=%s "
                                               "message=%s", jobid, ret_msg.get("message"))
                            terminate["status"] = "RESCHEDULED"
                            terminate["reason"] = (
                                "job rescheduled (scavenger active): %s" % ret_msg.get("message"))
                        else:
                            # BUG FIX: reschedule failure must still keep terminate['flag']=True
                            # so the executor does NOT proceed with execution.
                            log_bootstrap.error("[executor] ATQ job reschedule FAILED jobid=%s "
                                                "message=%s — marking RESCHEDULE_FAILED",
                                                jobid, ret_msg.get("message"))
                            terminate["flag"] = True
                            terminate["status"] = "RESCHEDULE_FAILED"
                            terminate["reason"] = (
                                "reschedule failed (scavenger active): %s" % ret_msg.get("message"))
                    except Exception:
                        log_bootstrap.exception("[executor] exception during ATQ reschedule "
                                                "jobid=%s — aborting run", jobid)
                        terminate["flag"] = True
                        terminate["status"] = "RESCHEDULE_FAILED"
                        terminate["reason"] = "reschedule raised exception (scavenger active)"
            else:
                log_bootstrap.info("[executor] scavenger mode not active or job is non-overhead "
                                   "— proceeding with execution")
        else:
            log_bootstrap.warning("[executor] nodeid=%s not found while fetching scavenger status "
                                  "— proceeding with execution", nodeid)
    except Exception:
        log_bootstrap.exception("[executor] FAILED to check scavenger status for nodeid=%s "
                                "— proceeding with execution", nodeid)

    # ------------------------------------------------------------------
    # Run ID and path construction
    # ------------------------------------------------------------------
    if not args.server:
        timenow = time_now()
        runid   = uuid.uuid4().hex
        log_bootstrap.info("[executor] generated new runid=%s timenow=%s", runid, timenow)
    else:
        taskid       = args.taskid
        runid        = args.runid
        runid_server = "%s_server" % args.runid
        log_bootstrap.info("[executor] SERVER mode: taskid=%s runid=%s runid_server=%s",
                           taskid, runid, runid_server)
        try:
            res = MessageToDict(client.get_runs(runid=runid))
            if "runs" in res and res["runs"]:
                timenow = datetimeParse(res["runs"][0]["startTime"])
                nodeid  = res["runs"][0]["nodeid"]
                userid  = res["runs"][0]["userid"]
                log_bootstrap.info("[executor] resolved from existing run: nodeid=%s userid=%s "
                                   "timenow=%s", nodeid, userid, timenow)
            else:
                log_bootstrap.warning("[executor] run record not found for runid=%s — "
                                      "using current time", runid)
                timenow = time_now()
        except Exception:
            log_bootstrap.exception("[executor] FAILED to fetch run record for runid=%s — "
                                    "using current time", runid)
            timenow = time_now()

    runid_server = "%s_server" % runid if args.server else None

    # ------------------------------------------------------------------
    # Memcached session marker — prevents duplicate executor invocations
    # ------------------------------------------------------------------
    memcached_addr = "%s:%d" % (cfg.MEMCACHED_HOST, cfg.MEMCACHED_PORT)
    log_bootstrap.info("[executor] connecting to memcached at %s", memcached_addr)
    try:
        sessionstore = memcache_client((cfg.MEMCACHED_HOST, cfg.MEMCACHED_PORT))
        session_key = "%s_executor" % runid
        sessionstore.set(key=session_key, value="1", expire=int(args.length_secs))
        log_bootstrap.info("[executor] memcached session set key=%s expire=%ds",
                           session_key, args.length_secs)
    except Exception:
        log_bootstrap.exception("[executor] FAILED to set memcached session — "
                                "proceeding without session guard")
        sessionstore = None

    # ------------------------------------------------------------------
    # Directory layout
    # ------------------------------------------------------------------
    expdir = os.path.join(nodeid, jobid,
                          str(timenow.year), str(timenow.month), str(timenow.day), runid)
    expdir_upload = os.path.join(nodeid, jobid,
                                 str(timenow.year), str(timenow.month), str(timenow.day))
    remote_path     = os.path.join(artifact_path_global, expdir_upload)
    remote_path_job = os.path.join(artifact_path_global, nodeid, jobid)
    workdir = os.path.join(args.workdir, expdir)

    log_bootstrap.info("[executor] expdir=%s workdir=%s remote_path=%s",
                       expdir, workdir, remote_path)

    if not os.path.exists(workdir):
        os.makedirs(workdir)
        log_bootstrap.info("[executor] created workdir=%s", workdir)

    # ------------------------------------------------------------------
    # Per-run log files (executor stdout/stderr captured inside workdir)
    # ------------------------------------------------------------------
    logname = "executor_server" if args.server else "executor"
    log_stdout_path = os.path.join(workdir, logname + ".stdout")
    log_stderr_path = os.path.join(workdir, logname + ".stderr")

    executor_log_stdout = open(log_stdout_path, "w")
    executor_log_stderr = open(log_stderr_path, "w")
    sys.stdout = executor_log_stdout
    sys.stderr = executor_log_stderr

    fileh = logging.StreamHandler(stream=executor_log_stdout)
    formatter = logging.Formatter(
        "%(asctime)s %(filename)s:%(lineno)s %(thread)d %(levelname)s %(message)s")
    fileh.setFormatter(formatter)
    root_log = logging.getLogger()
    for hdlr in root_log.handlers[:]:
        root_log.removeHandler(hdlr)
    root_log.addHandler(fileh)

    log_run = logging.getLogger(__name__)
    log_run.info("[executor] ===== RUN LOG STARTED =====")
    log_run.info("[executor] runid=%s jobid=%s nodeid=%s userid=%s job_type=%s overhead=%s",
                 runid, jobid, nodeid, userid, job_type, overhead)
    log_run.info("[executor] workdir=%s log_stdout=%s log_stderr=%s",
                 workdir, log_stdout_path, log_stderr_path)
    log_run.info("[executor] remote_path=%s", remote_path)

    run_report_runid = runid_server if args.server else runid

    def pre_run_report(stage, reason_code, message):
        """A report for a failure that happens before the lifecycle starts.

        Returned in the shape report_pre_run_failure() wants, so even the
        earliest failures leave a readable file next to where this run's
        artifacts would have gone. The Azure settings are the global ones: a
        failure here may well be the experiment config itself not loading, so
        its own cloud_config cannot be relied on.
        """
        for stream in (executor_log_stdout, executor_log_stderr):
            try:
                stream.flush()
            except Exception:
                pass
        text = run_report.build_report(
            "LEOScope run report: %s / %s" % (jobid, run_report_runid),
            [("Run", run_report_runid),
             ("Job", jobid),
             ("Node", nodeid),
             ("User", userid),
             ("Status", je.STATUS_FAILED),
             ("Failed at stage", stage),
             ("Reason code", reason_code),
             ("Job type", job_type),
             ("Scheduled start (UTC)", start_date),
             ("Scheduled end (UTC)", end_date),
             ("Run started (UTC)", str(timenow)),
             ("Report written (UTC)", str(time_now())),
             ("Workdir", workdir)],
            [("What happened",
              "The run failed at the %s stage, before the experiment could be deployed.\n%s"
              % (stage, message)),
             ("Executor stdout", run_report.tail(log_stdout_path)),
             ("Executor stderr", run_report.tail(log_stderr_path))])
        return (connection_string_global, container_global,
                run_report.report_blob_path(remote_path, run_report_runid), text)

    # ------------------------------------------------------------------
    # Experiment and executor config
    # ------------------------------------------------------------------
    experiment_config_remote = os.path.join(remote_path_job, "experiment-config.yaml")
    experiment_args_remote   = os.path.join(remote_path_job, "experiment-args.json")
    experiment_config_dst    = os.path.join(workdir, "experiment-config.yaml")
    executor_config_dst      = os.path.join(workdir, "executor-config.yaml")
    experiment_args_dst      = os.path.join(workdir, "experiment-args.json")

    try:
        storage_error = fetch_config_files(
            client=client, jobid=jobid,
            connection_string=connection_string_global, container=container_global,
            experiment_config_remote=experiment_config_remote,
            experiment_args_remote=experiment_args_remote,
            experiment_config_dst=experiment_config_dst,
            experiment_args_dst=experiment_args_dst,
            log_run=log_run)

        # --- executor-config.yaml ---
        log_run.info("[executor][config] copying executor-config: %s → %s",
                     args.executor_config, executor_config_dst)
        shutil.copy(args.executor_config, executor_config_dst)

        # --- parse configs ---
        log_run.info("[executor][config] parsing experiment-config.yaml from %s",
                     experiment_config_dst)
        with open(experiment_config_dst, "r") as f:
            try:
                experiment_config_dict = yaml.safe_load(f)
            except yaml.YAMLError:
                log_run.exception("[executor][config] FAILED to parse experiment-config.yaml "
                                  "path=%s", experiment_config_dst)
                raise
        log_run.info("[executor][config] experiment-config sections: %s",
                     list(experiment_config_dict.keys()) if experiment_config_dict else "EMPTY")

        log_run.info("[executor][config] parsing executor-config.yaml from %s", executor_config_dst)
        with open(executor_config_dst, "r") as f:
            try:
                executor_config_dict = yaml.safe_load(f)
            except yaml.YAMLError:
                log_run.exception("[executor][config] FAILED to parse executor-config.yaml "
                                  "path=%s", executor_config_dst)
                raise
        log_run.info("[executor][config] executor-config sections: %s",
                     list(executor_config_dict.keys()) if executor_config_dict else "EMPTY")

        # Experiment-specific Azure credentials override the global fallback.
        # A present-but-empty value falls back rather than overriding with "":
        # the website writes the cloud_config keys whether or not they are
        # filled in, and an empty connection string is not a credential.
        cloud_cfg = experiment_config_dict.get("cloud_config") or {}
        connection_string = (cloud_cfg.get("connection_string") or "").strip() \
            or connection_string_global
        container = (cloud_cfg.get("container") or "").strip() or container_global
        log_run.info("[executor][config] azure: container=%s connection_string_source=%s "
                     "container_source=%s",
                     container,
                     "experiment-config" if (cloud_cfg.get("connection_string") or "").strip()
                     else "global-config",
                     "experiment-config" if (cloud_cfg.get("container") or "").strip()
                     else "global-config")
        if not connection_string:
            log_run.error("[executor][config] no Azure connection string from the "
                          "experiment's cloud_config or the orchestrator's global config "
                          "— this run's artifacts cannot be uploaded")

    except Exception as exc:
        log_run.exception("[executor][config] FAILED before run start runid=%s jobid=%s", runid, jobid)
        reason_code = (je.REASON_CONFIG_INVALID if isinstance(exc, yaml.YAMLError)
                       else je.REASON_CONFIG_FETCH_FAILED)
        report_pre_run_failure(
            client, runid=run_report_runid, jobid=jobid, nodeid=nodeid,
            userid=userid, start_time=str(timenow),
            stage=je.STAGE_CONFIG, reason_code=reason_code, message=str(exc),
            report=pre_run_report(je.STAGE_CONFIG, reason_code, str(exc)))
        raise

    # ------------------------------------------------------------------
    # The node owner's bandwidth and data-volume policy
    # ------------------------------------------------------------------
    # Read once, here, rather than in the guard: a run must not be stopped
    # because the orchestrator was briefly unreachable mid-measurement. If it
    # cannot be read at all the run goes ahead unlimited, which is what the
    # node did before this policy existed -- and it is said out loud in the
    # log and the run report rather than silently assumed.
    bandwidth_policy = None
    try:
        res = MessageToDict(client.get_nodes(nodeid=nodeid), including_default_value_fields=True)
        nodes = res.get("nodes", [])
        if nodes:
            bandwidth_policy = nodes[0].get("bandwidthLimitsJson") or "[]"
            policy = normalise_bandwidth_policy(bandwidth_policy)
            standby = node_state_from_record(nodes[0], nodeid).get("stop")
            if standby is not None and not terminate["flag"]:
                # The scheduler is handed no jobs on standby, so this is only the
                # race between a standby being set and a run already dispatched.
                log_run.warning("[executor] %s; not starting the run", standby[1])
                terminate.update(flag=True, status=je.STATUS_SKIPPED,
                                 reason="Not started: %s." % standby[1])
            log_run.info("[executor] node bandwidth policy: enforcement=%s windows=%d caps=%s",
                         policy["enforcement"]["enabled"], len(policy["windows"]),
                         {k: v for k, v in policy["run_caps"].items() if v})
        else:
            log_run.warning("[executor] nodeid=%s is not in the node registry; the run is "
                            "not bandwidth limited", nodeid)
    except Exception:
        log_run.exception("[executor] could not read the bandwidth policy for nodeid=%s "
                          "— the run is not bandwidth limited", nodeid)

    # ------------------------------------------------------------------
    # Execute
    # ------------------------------------------------------------------
    params = {
        "server_mode":  args.server,
        "setup_server": args.setup_server,
        "server_node":  args.server_node,
        "server_ip":    server_ip,
        "ttl_secs":     args.ttl_secs,
        "start_date":   start_date,
        "end_date":     end_date,
        "length_secs":  args.length_secs,
        "taskid":       taskid,
        "runid":        runid,
        "runid_server": runid_server,
        "nodeid":       nodeid,
        "jobid":        jobid,
        "userid":       userid,
        "connection_string": connection_string,
        "container":    container,
        "remote_path":  remote_path,
        "workdir":      workdir,
        "expdir":       expdir,
        "experiment":   experiment_config_dict,
        "executor":     executor_config_dict,
        "client":       client,
        "start_time":   str(timenow),
        "log":          log_run,
        "executor_log_stdout": executor_log_stdout,
        "executor_log_stderr": executor_log_stderr,
        "log_stdout_path": log_stdout_path,
        "log_stderr_path": log_stderr_path,
        "storage_error": storage_error,
        "terminate":    terminate,
        "overhead":     overhead,
        "job_type":     job_type,
        "sessionstore": sessionstore,
        "bandwidth_policy": bandwidth_policy,
    }

    log_run.info("[executor] building executor mode=%s", args.mode)
    if args.mode == "docker":
        try:
            executor = LeotestExecutorDocker(params=params)
        except Exception as exc:
            log_run.exception("[executor] could not initialise docker executor runid=%s", runid)
            message = "could not initialise docker executor: %s" % exc
            report_pre_run_failure(
                client, runid=run_report_runid, jobid=jobid, nodeid=nodeid,
                userid=userid, start_time=str(timenow),
                stage=je.STAGE_DEPLOY, reason_code=je.REASON_DEPLOY_FAILED,
                message=message,
                report=pre_run_report(je.STAGE_DEPLOY, je.REASON_DEPLOY_FAILED, message))
            raise
    else:
        raise ValueError("Unsupported executor mode: %s" % args.mode)

    try:
        executor.run()
    except Exception:
        log_run.exception("[executor] UNHANDLED exception in executor.run() "
                          "runid=%s jobid=%s nodeid=%s", runid, jobid, nodeid)
        raise
    finally:
        # Clean up memcached session marker regardless of success/failure
        if sessionstore:
            try:
                sessionstore.delete(key="%s_executor" % runid)
                log_run.info("[executor] memcached session deleted key=%s_executor", runid)
            except Exception:
                log_run.warning("[executor] could not delete memcached session key=%s_executor",
                                runid)

    log_run.info("[executor] ===== RUN LOG ENDED runid=%s jobid=%s =====", runid, jobid)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except BaseException:
        # main() redirects sys.stderr into the run's own log file inside the
        # workdir, which is then deleted on cleanup. Write the traceback to the
        # real stderr as well -- the file the node's dispatcher captured and
        # reads back when a run never reported. Without this the node could see
        # only that nothing happened.
        try:
            traceback.print_exc(file=sys.__stderr__)
            sys.__stderr__.flush()
        except Exception:
            pass
        raise
