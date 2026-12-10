"""Reconcile opted-in OfflineTrain jobs into Volcano Jobs in one namespace."""

import json
import logging
import os
import time
from datetime import datetime

GROUP = "traininfer.io"
VOLCANO = "batch.volcano.sh"
DEVICE = {"nvidia": "nvidia.com/gpu", "ascend-910b": "huawei.com/Ascend910"}
LABEL = GROUP + "/attempt"
POOL = GROUP + "/accelerator"
TIDAL_GATES = "traininfer-tidal-admission"
TIDAL_WAIT = "Waiting for tidal training admission"
GATE = 'while [ ! -f /traininfer-gate/start ] && [ ! -f /traininfer-direct/start ]; do sleep 1; done; exec "$@" >> "/traininfer-logs/$POD_NAME.log" 2>&1'


def owner(job):
    meta = job["metadata"]
    return dict(
        apiVersion=job["apiVersion"],
        kind=job["kind"],
        name=meta["name"],
        uid=meta["uid"],
        controller=True,
    )


def build(job, name, resource):
    spec = job["spec"]
    launch = spec["distributedTraining"]
    resources = spec["resources"]
    nodes, cards = resources["nodes"], resources["gpusPerNode"]
    selector = {**launch.get("nodeSelector", {}), POOL: resources["gpuClass"]}
    requests = {resource: str(cards)}
    requests.update(
        {key: resources[key] for key in ("cpu", "memory") if resources.get(key)}
    )
    label = {LABEL: name}
    container = dict(
        name="trainer",
        image=launch["image"],
        command=["/bin/sh", "-ec", GATE, "--"],
        args=launch["command"],
        resources=dict(requests=requests, limits={resource: str(cards)}),
        env=[
            dict(name=key, value=value)
            for key, value in (
                ("NNODES", str(nodes)),
                ("NPROC_PER_NODE", str(cards)),
                ("TRAININFER_JOB_UID", job["metadata"]["uid"]),
                ("TRAININFER_ATTEMPT", name),
                (
                    "TRAININFER_RESUME_STEP",
                    str(job.get("status", {}).get("checkpointStep", "")),
                ),
                ("MASTER_ADDR", f"{name}-worker-0.{name}"),
                ("MASTER_PORT", "29500"),
            )
        ]
        + [
            dict(
                name="POD_NAME",
                valueFrom=dict(fieldRef=dict(fieldPath="metadata.name")),
            )
        ],
        volumeMounts=[
            dict(name="gate", mountPath="/traininfer-gate", readOnly=True),
            dict(name="direct-start", mountPath="/traininfer-direct"),
            dict(name="logs", mountPath="/traininfer-logs"),
        ],
    )
    template = dict(
        metadata=dict(labels=label, annotations={"volcano.sh/preemptable": "false"}),
        spec=dict(
            restartPolicy="Never",
            automountServiceAccountToken=False,
            nodeSelector=selector,
            affinity=dict(
                podAntiAffinity=dict(
                    requiredDuringSchedulingIgnoredDuringExecution=[
                        dict(
                            labelSelector=dict(matchLabels=label),
                            topologyKey="kubernetes.io/hostname",
                        )
                    ]
                )
            ),
            containers=[container],
            volumes=[
                dict(name="gate", configMap=dict(name=name)),
                dict(name="direct-start", emptyDir={}),
                dict(
                    name="logs",
                    persistentVolumeClaim=dict(claimName=launch["logClaimName"]),
                ),
            ],
        ),
    )
    return dict(
        apiVersion=VOLCANO + "/v1alpha1",
        kind="Job",
        metadata=dict(
            name=name,
            ownerReferences=[owner(job)],
            annotations={
                "volcano.sh/preemptable": "false",
                GROUP + "/generation": str(job["metadata"]["generation"]),
            },
        ),
        spec=dict(
            queue=spec["queue"],
            schedulerName="volcano",
            minAvailable=nodes,
            maxRetry=0,
            plugins=dict(env=[], svc=[]),
            policies=[dict(event="PodEvicted", action="TerminateJob")],
            tasks=[
                dict(
                    name="worker", replicas=nodes, minAvailable=nodes, template=template
                )
            ],
        ),
    )


class Controller:
    def __init__(
        self,
        custom,
        core,
        namespace,
        api_error,
        queue="default",
        ascend_resource=DEVICE["ascend-910b"],
        reservation_after=300,
        direct_start=None,
    ):
        self.direct_start = direct_start
        self.custom, self.core, self.ns, self.api_error = (
            custom,
            core,
            namespace,
            api_error,
        )
        self.queue, self.ascend_resource, self.reservation_after = (
            queue,
            ascend_resource,
            reservation_after,
        )

    def status(self, job, **changes):
        status = {
            **job.get("status", {}),
            **changes,
            "observedGeneration": job["metadata"]["generation"],
        }
        if {
            key: value for key, value in status.items() if value is not None
        } != job.get("status", {}):
            self.custom.patch_namespaced_custom_object_status(
                GROUP,
                "v1",
                self.ns,
                "traininferjobs",
                job["metadata"]["name"],
                {
                    "metadata": {"resourceVersion": job["metadata"]["resourceVersion"]},
                    "status": status,
                },
            )

    def ignore(self, code, call, *args, **kwargs):
        try:
            return call(*args, **kwargs)
        except self.api_error as error:
            if error.status != code:
                raise
            return None

    def reconcile(self, job, reserved, now):
        meta, spec = job["metadata"], job["spec"]
        status = job.get("status", {})
        phase = status.get("phase")
        if meta.get("deletionTimestamp") or phase in {"Succeeded", "Failed"}:
            return
        resume_count = status.get("resumeCount", 0)
        if phase == "Paused":
            request_id = status.get("checkpointRequestID")
            resume = meta.get("annotations", {}).get(GROUP + "/resume-request")
            if (
                spec.get("qosClass") != "Silver"
                or not request_id
                or status.get("observedGeneration", meta["generation"])
                != meta["generation"]
                or not status.get("checkpointStep")
            ):
                return
            gates = self.ignore(
                404, self.core.read_namespaced_config_map, TIDAL_GATES, self.ns
            )
            if (
                gates
                and (gates.data or {}).get(spec["resources"]["gpuClass"]) == "frozen"
            ):
                return
            if resume != request_id:
                confirmed_at = status.get("checkpointConfirmedAt")
                if (
                    meta.get("labels", {}).get(GROUP + "/tidal-auto-resume") != "true"
                    or gates is None
                    or type(confirmed_at) is not int
                ):
                    return
                pool = spec["resources"]["gpuClass"]
                released_at = (gates.metadata.annotations or {}).get(
                    "tidal-release.traininfer.io/" + pool, ""
                )
                if (
                    not released_at.isascii()
                    or not released_at.isdigit()
                    or not confirmed_at <= int(released_at) <= now
                ):
                    return
            self.status(
                job,
                phase="Admitting",
                resumeCount=resume_count + 1,
                reason="Resume requested from confirmed checkpoint",
            )
            return
        attempt = status.get("retries", 0)
        name = f"ti-{meta['uid']}-{attempt}"
        if resume_count:
            name += f"-r{resume_count}"
        args = (VOLCANO, "v1alpha1", self.ns, "jobs", name)
        if phase == "Draining":
            child = self.ignore(404, self.custom.get_namespaced_custom_object, *args)
            if child:
                if not child["metadata"].get("deletionTimestamp"):
                    self.ignore(
                        404,
                        self.custom.delete_namespaced_custom_object,
                        *args,
                        body={"propagationPolicy": "Foreground"},
                    )
                return
            # The Job may disappear independently of its Pods (e.g. orphan deletion).
            # Keep the allocation draining until this attempt no longer has Pods.
            if self.core.list_namespaced_pod(
                self.ns, label_selector=f"{LABEL}={name}"
            ).items:
                return
            self.ignore(404, self.core.delete_namespaced_config_map, name, self.ns)
            next_phase = status["afterDrain"]
            self.status(
                job,
                phase=next_phase,
                startupSince=None,
                retries=attempt + (next_phase == "Admitting"),
                afterDrain=None,
            )
            return

        launch = spec["distributedTraining"]
        device = launch["deviceType"]
        resource = self.ascend_resource if device == "ascend-910b" else DEVICE[device]
        if status.get("observedGeneration", meta["generation"]) != meta["generation"]:
            self.status(
                job,
                phase="Draining",
                afterDrain="Failed",
                reason="Spec changed; submit a new job",
            )
            return
        if spec["queue"] != self.queue or not spec["resources"]["gpuClass"]:
            self.status(
                job,
                phase="Failed",
                reason=f"Use shared queue {self.queue} and a nonempty gpuClass",
            )
            return

        child = self.ignore(404, self.custom.get_namespaced_custom_object, *args)
        if not child:
            if phase in {"Initializing", "Running"}:
                self.status(
                    job,
                    phase="Draining",
                    afterDrain="Failed",
                    reason="Volcano Job disappeared",
                )
                return
            if spec.get("qosClass") == "Silver":
                gates = self.ignore(
                    404, self.core.read_namespaced_config_map, TIDAL_GATES, self.ns
                )
                if (
                    gates
                    and (gates.data or {}).get(spec["resources"]["gpuClass"])
                    == "frozen"
                ):
                    self.status(job, phase="Admitting", reason=TIDAL_WAIT)
                    return
            if reserved and reserved != meta["uid"]:
                self.status(
                    job, phase="Admitting", reason="Waiting for the oldest queued gang"
                )
                return
            self.ignore(
                409,
                self.core.create_namespaced_config_map,
                self.ns,
                dict(
                    apiVersion="v1",
                    kind="ConfigMap",
                    metadata=dict(name=name, ownerReferences=[owner(job)]),
                ),
            )
            try:
                self.ignore(
                    409,
                    self.custom.create_namespaced_custom_object,
                    *args[:-1],
                    build(job, name, resource),
                )
            except self.api_error as error:
                if error.status not in {400, 422}:
                    raise
                self.status(
                    job, phase="Draining", afterDrain="Failed", reason=str(error)
                )
                return
            self.status(
                job, phase="Admitting", reason="Waiting for Volcano gang allocation"
            )
            return

        if child["metadata"].get("annotations", {}).get(GROUP + "/generation") != str(
            meta["generation"]
        ):
            self.status(
                job,
                phase="Draining",
                afterDrain="Failed",
                reason="Spec changed; submit a new job",
            )
            return
        pods = self.core.list_namespaced_pod(
            self.ns, label_selector=f"{LABEL}={name}"
        ).items
        gate = self.core.read_namespaced_config_map(name, self.ns)
        started = "start" in (gate.data or {})
        scheduled = [p for p in pods if p.spec.node_name]
        nodes = spec["resources"]["nodes"]
        since = status.get("startupSince") or now
        child_phase = child.get("status", {}).get("state", {}).get("phase")
        failed = next(
            (
                p
                for p in pods
                if p.status.phase in {"Failed", "Unknown"}
                or p.metadata.deletion_timestamp
            ),
            None,
        )
        waiting = [
            c.state.waiting
            for p in pods
            for c in (p.status.container_statuses or [])
            if c.state and c.state.waiting
        ]
        detail = next(
            (w.message or w.reason for w in waiting if w.reason != "ContainerCreating"),
            None,
        )
        bad_nodes = False
        if scheduled:
            for node_name in {
                p.spec.node_name for p in scheduled if p.status.phase != "Succeeded"
            }:
                node = self.ignore(404, self.core.read_node, node_name)
                if not node or not any(
                    c.type == "Ready" and c.status == "True"
                    for c in node.status.conditions or []
                ):
                    bad_nodes = True
                    break

        termination = (
            next(
                (
                    c.state.terminated
                    for c in (failed.status.container_statuses or [])
                    if c.state and c.state.terminated
                ),
                None,
            )
            if failed
            else None
        )
        if (
            started
            and nodes == 1
            and len(pods) == 1
            and spec.get("qosClass") == "Silver"
            and termination
            and termination.exit_code == 75
        ):
            raw = (gate.data or {}).get("checkpoint-request")
            if raw and raw == meta.get("annotations", {}).get(
                GROUP + "/checkpoint-request"
            ):
                try:
                    request = json.loads(raw)
                    confirmed = json.loads(termination.message)["checkpoint_ready"]
                    if (
                        request["attempt"] == name == confirmed["attempt"]
                        and request["id"] == confirmed["requestId"]
                        and type(confirmed["step"]) is int
                        and confirmed["step"] > 0
                        and type(confirmed["confirmedAt"]) is int
                        and 0 < confirmed["confirmedAt"] <= now
                        and confirmed["confirmedAt"] < request["deadline"]
                    ):
                        self.status(
                            job,
                            phase="Draining",
                            afterDrain="Paused",
                            reason="Checkpoint confirmed; releasing training allocation",
                            checkpointStep=confirmed["step"],
                            checkpointRequestID=request["id"],
                            checkpointConfirmedAt=confirmed["confirmedAt"],
                        )
                        return
                except (TypeError, ValueError, KeyError):
                    logging.warning(
                        "Invalid checkpoint confirmation for %s", meta["name"]
                    )
        reason, retry = None, False
        if (
            failed
            or bad_nodes
            or child_phase in {"Failed", "Aborted", "Terminating", "Terminated"}
            or (started and child_phase != "Completed" and len(scheduled) < nodes)
        ):
            if failed:
                detail = failed.status.message or failed.status.reason
                if not detail and termination:
                    detail = (
                        termination.message
                        or f"{termination.reason} (exit {termination.exit_code})"
                    )
                reason = f"{failed.metadata.name}: {detail or 'worker disappeared'}"
            else:
                reason = (
                    "A training node or worker was lost"
                    if bad_nodes or started
                    else f"Volcano Job {child_phase}"
                )
            retry = bool(
                bad_nodes
                or (
                    failed
                    and failed.status.reason in {"Evicted", "NodeLost", "Shutdown"}
                )
            )
        elif started and (
            child_phase == "Completed"
            or (len(pods) == nodes and all(p.status.phase == "Succeeded" for p in pods))
        ):
            self.status(
                job,
                phase="Draining",
                afterDrain="Succeeded",
                reason="All training workers succeeded",
            )
            return
        elif (
            not started
            and (scheduled or status.get("startupSince"))
            and now - since >= launch.get("startupTimeoutSeconds", 600)
        ):
            reason = f"Gang startup timed out: {detail or 'workers did not all start'}"
        if reason:
            self.status(
                job,
                phase="Draining",
                reason=reason,
                afterDrain="Admitting"
                if retry
                and not started
                and attempt < spec.get("policy", {}).get("maxRetries", 0)
                else "Failed",
            )
            return
        if started:
            if spec.get("qosClass") == "Silver":
                raw = meta.get("annotations", {}).get(GROUP + "/checkpoint-request")
                pending = None
                if raw:
                    try:
                        request = json.loads(raw)
                        if (
                            request["attempt"] == name
                            and isinstance(request["id"], str)
                            and request["id"]
                            and type(request["deadline"]) is int
                            and request["deadline"] > now
                        ):
                            pending = raw
                    except (ValueError, TypeError, KeyError):
                        logging.warning(
                            "Invalid checkpoint request for %s", meta["name"]
                        )
                if (gate.data or {}).get("checkpoint-request") != pending:
                    self.core.patch_namespaced_config_map(
                        name,
                        self.ns,
                        {"data": {"checkpoint-request": pending}},
                    )
            self.status(job, phase="Running", reason="All training workers admitted")
            return
        if len({p.spec.node_name for p in scheduled}) == len(
            scheduled
        ) == nodes and all(
            p.status.phase == "Running"
            and any(
                c.name == "trainer" and c.ready
                for c in (p.status.container_statuses or [])
            )
            for p in scheduled
        ):
            self.core.patch_namespaced_config_map(
                name, self.ns, {"data": {"start": "true"}}
            )
            if (
                self.direct_start
                and nodes == 1
                and meta.get("labels", {}).get(GROUP + "/checkpoint-capable") == "true"
            ):
                try:
                    self.direct_start(scheduled[0].metadata.name)
                except (self.api_error, OSError):
                    logging.warning(
                        "Direct start failed; waiting for projected gate", exc_info=True
                    )
            self.status(job, phase="Running", reason="All training workers admitted")
        elif scheduled or status.get("startupSince"):
            self.status(
                job,
                phase="Initializing",
                startupSince=since,
                reason=detail or "Waiting for all training workers",
            )
        else:
            pending = next(
                (
                    c.message
                    for p in pods
                    for c in p.status.conditions or []
                    if c.type == "PodScheduled" and c.status == "False" and c.message
                ),
                None,
            )
            self.status(
                job,
                phase="Admitting",
                startupSince=None,
                reason=pending
                or f"Waiting for {nodes} distinct nodes with {spec['resources']['gpusPerNode']} {resource} each",
            )

    def tick(self):
        jobs = self.custom.list_namespaced_custom_object(
            GROUP, "v1", self.ns, "traininferjobs"
        )["items"]
        jobs = [
            j
            for j in jobs
            if j["spec"]["workloadKind"] == "OfflineTrain"
            and j["spec"].get("distributedTraining")
            and not j["metadata"].get("deletionTimestamp")
        ]
        jobs.sort(
            key=lambda j: (j["metadata"]["creationTimestamp"], j["metadata"]["uid"])
        )
        now = int(time.time())
        reserved = {}
        for job in jobs:
            meta, spec = job["metadata"], job["spec"]
            if (
                job.get("status", {}).get("phase") == "Admitting"
                and spec["queue"] == self.queue
                and job.get("status", {}).get("reason") != TIDAL_WAIT
                and now - datetime.fromisoformat(meta["creationTimestamp"]).timestamp()
                >= self.reservation_after
            ):
                reserved.setdefault(spec["resources"]["gpuClass"], meta["uid"])
        for job in jobs:
            try:
                self.reconcile(
                    job, reserved.get(job["spec"]["resources"]["gpuClass"]), now
                )
            except self.api_error:
                logging.exception("Reconciling %s", job["metadata"]["name"])


if __name__ == "__main__":
    from kubernetes import client, config
    from kubernetes.client.exceptions import ApiException

    config.load_incluster_config()
    namespace = os.environ["POD_NAMESPACE"]
    core = client.CoreV1Api()
    direct_start = None
    if os.getenv("DIRECT_TRAINING_START") == "true":
        from kubernetes.stream import stream

        def direct_start(pod_name):
            connection = stream(
                core.connect_get_namespaced_pod_exec,
                pod_name,
                namespace,
                command=["/bin/sh", "-ec", ": > /traininfer-direct/start"],
                container="trainer",
                stderr=True,
                stdout=True,
                stdin=False,
                tty=False,
                _preload_content=False,
                _request_timeout=5,
            )
            try:
                connection.run_forever(timeout=5)
                if connection.returncode != 0:
                    raise OSError("trainer did not acknowledge direct start")
            finally:
                connection.close()

    controller = Controller(
        client.CustomObjectsApi(),
        core,
        namespace,
        ApiException,
        os.getenv("TRAINING_QUEUE", "default"),
        os.getenv("ASCEND_RESOURCE", DEVICE["ascend-910b"]),
        direct_start=direct_start,
    )
    while True:
        try:
            controller.tick()
        except ApiException:
            logging.exception("Listing training jobs")
        time.sleep(3)
