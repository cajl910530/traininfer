import copy
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace as Obj
from unittest.mock import Mock

import pytest

training = run_path(
    str(Path(__file__).resolve().parents[2] / "worker" / "distributed_training.py")
)


class APIError(Exception):
    pass


@pytest.fixture
def job():
    return {
        "apiVersion": "traininfer.io/v1",
        "kind": "TrainInferJob",
        "metadata": {
            "name": "test",
            "uid": "uid",
            "generation": 1,
            "resourceVersion": "1",
            "creationTimestamp": "2020-01-01T00:00:00Z",
        },
        "spec": {
            "workloadKind": "OfflineTrain",
            "queue": "default",
            "policy": {"maxRetries": 1},
            "resources": {"nodes": 2, "gpusPerNode": 2, "gpuClass": "pool"},
            "distributedTraining": {
                "deviceType": "nvidia",
                "image": "trainer",
                "command": ["train"],
                "logClaimName": "logs",
                "startupTimeoutSeconds": 30,
            },
        },
    }


def pod(node, ready=True, phase="Running", reason=None):
    return Obj(
        spec=Obj(node_name=node),
        metadata=Obj(name=node, deletion_timestamp=None),
        status=Obj(
            phase=phase,
            reason=reason,
            message=None,
            conditions=[],
            container_statuses=[
                Obj(
                    name="trainer",
                    ready=ready,
                    state=Obj(waiting=None, terminated=None),
                )
            ],
        ),
    )


@pytest.mark.parametrize("resource", training["DEVICE"].values())
def test_volcano_job_reserves_cards_on_distinct_nodes(job, resource):
    child = training["build"](job, "attempt", resource)
    (task,) = child["spec"]["tasks"]
    spec = task["template"]["spec"]
    assert (
        task["replicas"] == task["minAvailable"] == child["spec"]["minAvailable"] == 2
    )
    assert spec["containers"][0]["resources"]["limits"] == {resource: "2"}
    assert spec["affinity"]["podAntiAffinity"][
        "requiredDuringSchedulingIgnoredDuringExecution"
    ]
    assert spec["nodeSelector"] == {"traininfer.io/accelerator": "pool"}


def test_start_gate_waits_for_every_distinct_node(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    custom.get_namespaced_custom_object.return_value = training["build"](
        job, "attempt", "nvidia.com/gpu"
    )
    core.read_namespaced_config_map.return_value = Obj(data={})
    core.read_node.return_value = Obj(
        status=Obj(conditions=[Obj(type="Ready", status="True")])
    )
    for pods in ([pod("a"), pod("b", ready=False)], [pod("a"), pod("a")]):
        core.list_namespaced_pod.return_value.items = pods
        controller.reconcile(job, None, 10)
        core.patch_namespaced_config_map.assert_not_called()
    core.list_namespaced_pod.return_value.items = [pod("a"), pod("b")]
    controller.reconcile(job, None, 10)
    core.patch_namespaced_config_map.assert_called_once_with(
        "ti-uid-0", "test", {"data": {"start": "true"}}
    )


@pytest.mark.parametrize(
    ("started", "reason", "expected"),
    [
        (False, None, "Failed"),
        (False, "Evicted", "Admitting"),
        (True, "Evicted", "Failed"),
    ],
)
def test_startup_timeout_and_retry_boundary(job, started, reason, expected):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    job["status"] = {"phase": "Initializing", "startupSince": 10}
    custom.get_namespaced_custom_object.return_value = training["build"](
        job, "attempt", "nvidia.com/gpu"
    )
    core.read_namespaced_config_map.return_value = Obj(
        data={"start": "true"} if started else {}
    )
    core.read_node.return_value = Obj(
        status=Obj(conditions=[Obj(type="Ready", status="True")])
    )
    core.list_namespaced_pod.return_value.items = [
        pod("a", False, "Failed" if reason else "Pending", reason)
    ]
    controller.reconcile(job, None, 41)
    status = custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"]
    assert status["phase"] == "Draining"
    assert status["afterDrain"] == expected
    controller.reconcile({**job, "status": status}, None, 42)
    assert custom.patch_namespaced_custom_object_status.call_count == 1
    core.delete_namespaced_config_map.assert_not_called()
    core.list_namespaced_pod.return_value.items = []
    controller.reconcile({**job, "status": status}, None, 43)
    assert custom.delete_namespaced_custom_object.call_args.kwargs["body"] == {
        "propagationPolicy": "Foreground"
    }


def test_reservation_only_blocks_new_jobs_in_same_pool(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    job["status"] = {"phase": "Admitting"}
    same, other = copy.deepcopy(job), copy.deepcopy(job)
    same["metadata"]["uid"] = "uid-next"
    other["metadata"]["uid"] = "uid-other"
    other["spec"]["resources"]["gpuClass"] = "other"
    other.pop("status")
    custom.list_namespaced_custom_object.return_value = {"items": [other, same, job]}
    controller.reconcile = Mock()
    controller.tick()
    reservations = {
        call.args[0]["metadata"]["uid"]: call.args[1]
        for call in controller.reconcile.call_args_list
    }
    assert reservations == {"uid": "uid", "uid-next": "uid", "uid-other": None}


def test_tidal_gate_freezes_only_new_silver_jobs_in_selected_pool(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    custom.get_namespaced_custom_object.return_value = None
    core.read_namespaced_config_map.return_value = Obj(data={"pool": "frozen"})
    job["spec"]["qosClass"] = "Silver"

    controller.reconcile(job, None, 10)
    custom.create_namespaced_custom_object.assert_not_called()
    status = custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"]
    assert status["phase"] == "Admitting"
    assert status["reason"] == training["TIDAL_WAIT"]

    other = copy.deepcopy(job)
    other["spec"]["resources"]["gpuClass"] = "other"
    controller.reconcile(other, None, 11)
    assert custom.create_namespaced_custom_object.call_count == 1

    gold = copy.deepcopy(job)
    gold["spec"]["qosClass"] = "Gold"
    controller.reconcile(gold, None, 12)
    assert custom.create_namespaced_custom_object.call_count == 2

    core.read_namespaced_config_map.return_value = Obj(data={})
    controller.reconcile(job, None, 13)
    assert custom.create_namespaced_custom_object.call_count == 3


def test_running_silver_projects_checkpoint_request_once(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    job["spec"]["qosClass"] = "Silver"
    job["spec"]["resources"]["nodes"] = 1
    job["metadata"]["annotations"] = {
        "traininfer.io/checkpoint-request": '{"attempt":"ti-uid-0","id":"req-1","deadline":40}'
    }
    child = training["build"](job, "ti-uid-0", "nvidia.com/gpu")
    custom.get_namespaced_custom_object.return_value = child
    core.list_namespaced_pod.return_value.items = [pod("a")]
    core.read_node.return_value = Obj(
        status=Obj(conditions=[Obj(type="Ready", status="True")])
    )
    gate = {"start": "true"}
    core.read_namespaced_config_map.return_value = Obj(data=gate)
    controller.reconcile(job, None, 10)
    request = job["metadata"]["annotations"]["traininfer.io/checkpoint-request"]
    core.patch_namespaced_config_map.assert_called_once_with(
        "ti-uid-0", "test", {"data": {"checkpoint-request": request}}
    )
    gate["checkpoint-request"] = request
    controller.reconcile(job, None, 11)
    assert core.patch_namespaced_config_map.call_count == 1
    controller.reconcile(job, None, 41)
    assert core.patch_namespaced_config_map.call_args.args[-1] == {
        "data": {"checkpoint-request": None}
    }
    custom.delete_namespaced_custom_object.assert_not_called()


def test_checkpoint_exit_is_drained_into_paused_state(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    job["spec"]["qosClass"] = "Silver"
    job["spec"]["resources"]["nodes"] = 1
    request = '{"attempt":"ti-uid-0","id":"req-1","deadline":40}'
    job["metadata"]["annotations"] = {"traininfer.io/checkpoint-request": request}
    core.read_namespaced_config_map.return_value = Obj(
        data={"start": "true", "checkpoint-request": request}
    )
    custom.get_namespaced_custom_object.return_value = training["build"](
        job, "ti-uid-0", "nvidia.com/gpu"
    )
    worker = pod("a", False, "Failed")
    worker.status.container_statuses[0].state.terminated = Obj(
        exit_code=75,
        reason="Error",
        message='{"checkpoint_ready":{"attempt":"ti-uid-0","requestId":"req-1","step":3,"confirmedAt":30}}',
    )
    core.list_namespaced_pod.return_value.items = [worker]
    core.read_node.return_value = Obj(
        status=Obj(conditions=[Obj(type="Ready", status="True")])
    )
    controller.reconcile(job, None, 41)
    status = custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"]
    assert status["phase"] == "Draining"
    assert status["afterDrain"] == "Paused"
    assert status["checkpointStep"] == 3
    custom.get_namespaced_custom_object.return_value = None
    controller.reconcile({**job, "status": status}, None, 42)
    assert custom.patch_namespaced_custom_object_status.call_count == 1
    core.delete_namespaced_config_map.assert_not_called()
    core.list_namespaced_pod.return_value.items = []
    controller.reconcile({**job, "status": status}, None, 43)
    assert (
        custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"][
            "phase"
        ]
        == "Paused"
    )


def test_paused_job_resumes_only_after_gate_opens(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    job["spec"]["qosClass"] = "Silver"
    job["status"] = {
        "phase": "Paused",
        "checkpointStep": 3,
        "checkpointRequestID": "req-1",
    }
    job["metadata"]["annotations"] = {"traininfer.io/resume-request": "req-1"}
    core.read_namespaced_config_map.return_value = Obj(data={"pool": "frozen"})
    controller.reconcile(job, None, 45)
    custom.patch_namespaced_custom_object_status.assert_not_called()
    core.read_namespaced_config_map.return_value = Obj(data={})
    controller.reconcile(job, None, 46)
    status = custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"]
    assert status["phase"] == "Admitting"
    assert status["resumeCount"] == 1
    custom.get_namespaced_custom_object.return_value = None
    controller.reconcile({**job, "status": status}, None, 47)
    child = custom.create_namespaced_custom_object.call_args.args[-1]
    assert child["metadata"]["name"] == "ti-uid-0-r1"
    env = child["spec"]["tasks"][0]["template"]["spec"]["containers"][0]["env"]
    assert {"name": "TRAININFER_RESUME_STEP", "value": "3"} in env


def test_opted_in_paused_job_resumes_after_new_tidal_release(job):
    custom, core = Mock(), Mock()
    controller = training["Controller"](custom, core, "test", APIError)
    job["spec"]["qosClass"] = "Silver"
    job["status"] = {
        "phase": "Paused",
        "checkpointStep": 3,
        "checkpointRequestID": "req-1",
        "checkpointConfirmedAt": 30,
    }
    job["metadata"]["labels"] = {"traininfer.io/tidal-auto-resume": "true"}
    gate = Obj(
        data={}, metadata=Obj(annotations={"tidal-release.traininfer.io/pool": "29"})
    )
    core.read_namespaced_config_map.return_value = gate
    controller.reconcile(job, None, 45)
    custom.patch_namespaced_custom_object_status.assert_not_called()
    gate.metadata.annotations["tidal-release.traininfer.io/pool"] = "40"
    gate.data["pool"] = "frozen"
    controller.reconcile(job, None, 46)
    custom.patch_namespaced_custom_object_status.assert_not_called()
    gate.data.clear()
    controller.reconcile(job, None, 47)
    status = custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"]
    assert status["phase"] == "Admitting" and status["resumeCount"] == 1


def test_direct_start_only_after_member_ready(job):
    custom, core, direct_start = Mock(), Mock(), Mock()
    controller = training["Controller"](
        custom, core, "test", APIError, direct_start=direct_start
    )
    job["metadata"]["labels"] = {"traininfer.io/checkpoint-capable": "true"}
    job["spec"]["resources"]["nodes"] = 1
    custom.get_namespaced_custom_object.return_value = training["build"](
        job, "ti-uid-0", "nvidia.com/gpu"
    )
    core.read_namespaced_config_map.return_value = Obj(data={})
    core.read_node.return_value = Obj(
        status=Obj(conditions=[Obj(type="Ready", status="True")])
    )
    core.list_namespaced_pod.return_value.items = [pod("a", ready=False)]
    controller.reconcile(job, None, 10)
    direct_start.assert_not_called()
    core.list_namespaced_pod.return_value.items = [pod("a")]
    controller.reconcile(job, None, 11)
    direct_start.assert_called_once_with("a")
