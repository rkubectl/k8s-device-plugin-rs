#!/usr/bin/env python3
"""VM-free guard and lifecycle checks for the shared fabric acceptance test."""

import importlib.util
import io
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.dont_write_bytecode = True

spec = importlib.util.spec_from_file_location(
    "fabric", Path(__file__).with_name("validate-shared-fabric.py")
)
fabric = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fabric)


class CollectiveTest(unittest.TestCase):
    def test_only_init_containers_receive_projected_access(self):
        mount = {
            "name": "api",
            "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount",
            "readOnly": True,
        }
        resources = {"claims": [{"name": "fabric"}]}
        app = {"resources": resources}
        spec = {
            "serviceAccountName": "participant",
            "automountServiceAccountToken": False,
            "restartPolicy": "Never",
            "resourceClaims": [{"name": "fabric", "resourceClaimName": "shared"}],
            "containers": [app],
            "initContainers": [
                {"name": name, "args": [name, "required"], "volumeMounts": [mount]}
                for name in ("arrive", "wait")
            ],
        }
        spec["initContainers"][0]["resources"] = resources
        fabric.validate_init_access(spec, False)
        for target, change in (
            (spec, {"automountServiceAccountToken": True}),
            (app, {"volumeMounts": [mount]}),
            (app, {"envFrom": [{"secretRef": {"name": "token"}}]}),
            (mount, {"readOnly": False}),
        ):
            with patch.dict(target, change), self.assertRaises(RuntimeError):
                fabric.validate_init_access(spec, False)
        with self.assertRaises(RuntimeError):
            fabric.validate_init_access(spec, True)

    def test_lone_member_must_never_have_started(self):
        status = {"restartCount": 0, "state": {"waiting": {"reason": "PodInitializing"}}}
        pod = {"status": {"containerStatuses": [status]}}
        fabric.require_blocked(pod)
        for change in (
            {"state": {"running": {}}},
            {"state": {"terminated": {"exitCode": 0}}},
            {"lastState": {"terminated": {"exitCode": 1}}},
            {"restartCount": 1},
        ):
            with patch.dict(status, change), self.assertRaises(RuntimeError):
                fabric.require_blocked(pod)

    def test_current_arrivals_must_precede_both_application_starts(self):
        claim = {"metadata": {"uid": "claim"}}
        backend = {
            "metadata": {"uid": "slot"},
            "data": {"slot.json": json.dumps({**fabric.SLOT, "version": 1, "counter": 2})},
        }
        pods = []
        for uid in ("a", "b"):
            evidence = {"version": 1, "podUid": uid, "node": uid, "claimUid": "claim", "epoch": "slot:2"}
            done = {"exitCode": 0, "message": json.dumps(evidence), "finishedAt": "2026-12-20T00:00:02Z"}
            pods.append(
                {
                    "metadata": {"uid": uid},
                    "spec": {"nodeName": uid},
                    "status": {
                        "initContainerStatuses": [{"name": "arrive", "state": {"terminated": done}}],
                        "containerStatuses": [
                            {"state": {"running": {"startedAt": "2026-12-20T00:00:03Z"}}}
                        ],
                    },
                }
            )
        order = fabric.verify_order(pods, claim, backend)
        self.assertEqual(set(order["arrived"]), {"a", "b"})
        for change in ({"podUid": "old"}, {"claimUid": "old"}, {"epoch": "slot:1"}, {"node": "a"}):
            with (
                patch.dict(done, {"message": json.dumps({**evidence, **change})}),
                self.assertRaises(RuntimeError),
            ):
                fabric.verify_order(pods, claim, backend)
        pods[0]["status"]["containerStatuses"][0]["state"]["running"]["startedAt"] = (
            "2026-12-20T00:00:01Z"
        )
        with self.assertRaisesRegex(RuntimeError, "before both arrivals"):
            fabric.verify_order(pods, claim, backend)


class FabricTest(unittest.TestCase):
    def test_all_namespaces_requires_an_isolated_137_fixture(self):
        for version, flags in [("v1.36.4", []), ("v1.37.0", ["--collective"]), ("v1.37.0", ["--endpoints"])]:
            args = ["test", "--kubernetes-version", version, "--all-namespaces", *flags, "fabric.tar"]
            with (
                patch.object(sys, "argv", args),
                patch.object(sys, "stderr", new_callable=io.StringIO) as error,
                patch.object(fabric, "run") as run,
                self.assertRaises(SystemExit),
            ):
                fabric.main()
            self.assertIn("--all-namespaces requires", error.getvalue())
            run.assert_not_called()

    def test_endpoints_reject_unsupported_modes_before_creation(self):
        for version, flags in [("v1.36.4", []), ("v1.37.0", ["--collective"])]:
            args = ["test", "--kubernetes-version", version, "--endpoints", *flags, "fabric.tar"]
            with (
                patch.object(sys, "argv", args),
                patch.object(sys, "stderr", new_callable=io.StringIO) as error,
                patch.object(fabric, "run") as run,
                self.assertRaises(SystemExit),
            ):
                fabric.main()
            self.assertIn("--endpoints requires", error.getvalue())
            run.assert_not_called()

    def test_controller_only_rejects_unsupported_version_before_creation(self):
        args = ["test", "--kubernetes-version", "v1.36.4", "--controller-only", "fabric.tar"]
        with (
            patch.object(sys, "argv", args),
            patch.object(sys, "stderr", new_callable=io.StringIO) as error,
            patch.object(fabric, "run") as run,
            self.assertRaises(SystemExit),
        ):
            fabric.main()
        self.assertIn("--controller-only requires Kubernetes v1.37.0", error.getvalue())
        run.assert_not_called()

    def test_gate_requires_updated_control_plane_and_both_live_kubelets(self):
        writes = {}
        restarts = []
        workers = {"a", "b"}

        def command(*args, **kwargs):
            if args[0] == "yq":
                return kwargs["input"]
            self.assertEqual(args[:2], ("container", "exec"))
            if args[2] == "-i":
                writes[args[3], args[-1]] = json.loads(kwargs["input"])
                return
            node = args[2]
            if args[3] == "hostname":
                return node
            if args[3] == "systemctl":
                self.assertEqual(args[4:], ("restart", "kubelet"))
                restarts.append(node)
                return
            self.assertEqual(args[3], "cat")
            if node in workers:
                return json.dumps(
                    {
                        "apiVersion": "kubelet.config.k8s.io/v1beta1",
                        "kind": "KubeletConfiguration",
                        "featureGates": {"Other": True},
                    }
                )
            component = Path(args[-1]).stem
            return json.dumps(
                {
                    "kind": "Pod",
                    "metadata": {"name": component},
                    "spec": {"containers": [{"command": [component, "--other"]}]},
                }
            )

        pods = []
        enabled = set()

        def kubectl(*args):
            if args[0] == "wait":
                return
            if "--raw" in args:
                worker = args[-1].split("/")[4]
                return json.dumps({"kubeletconfig": {"featureGates": {fabric.GATE: worker in enabled}}})
            return json.dumps({"items": pods})

        def rollout(description, check):
            self.assertEqual(set(restarts), workers)
            for worker in workers:
                config = writes[worker, "/var/lib/kubelet/config.yaml"]
                self.assertEqual(config["featureGates"], {"Other": True, fabric.GATE: True})
            for component in ("kube-apiserver", "kube-controller-manager", "kube-scheduler"):
                pod = writes["test", f"/etc/kubernetes/manifests/{component}.yaml"]
                self.assertEqual(
                    pod["spec"]["containers"][0]["command"],
                    [component, "--other", "--feature-gates=DRAOptionalNodeOperations=true"],
                )
                pod["metadata"]["name"] += "-test"
                pod["status"] = {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}
                pods.append(pod)
            enabled.add("a")
            self.assertFalse(check())
            enabled.add("b")
            self.assertTrue(check())
            pods[-1]["spec"]["containers"][0]["command"].pop()
            self.assertFalse(check())

        with patch.object(fabric, "run", command), patch.object(fabric, "until", rollout):
            fabric.enable_optional_operations("test", workers, kubectl)

    def test_gate_refuses_unexpected_worker_config_before_write(self):
        config = {"kind": "Pod", "apiVersion": "v1"}
        with (
            patch.object(fabric, "run", side_effect=["test", "yaml", json.dumps(config)]) as run,
            self.assertRaisesRegex(RuntimeError, "worker configuration"),
        ):
            fabric.enable_optional_operations("test", {"a", "b"}, None)
        self.assertEqual(run.call_count, 3)

    def test_controller_only_rejects_stripped_slice_before_submitting_workload(self):
        test = fabric.Fabric("test", {"a", "b"}, "image", controller_only=True)
        with (
            patch.object(test, "k") as k,
            patch.object(test, "access"),
            patch.object(fabric, "until", side_effect=[{"controller"}, [{"spec": {}}]]),
            self.assertRaisesRegex(RuntimeError, "skipNodeOperations"),
        ):
            test.provision()
        applied = [c.args[-1] for c in k.call_args_list if c.args[0] == "apply"]
        self.assertEqual(applied, [fabric.FIXTURE / "controller-only/driver"])
        self.assertEqual(test.workload, fabric.FIXTURE / "controller-only/workload")

    def test_controller_only_requires_one_ready_controller_and_no_daemonset(self):
        test = fabric.Fabric("test", {"a", "b"}, "image", controller_only=True)
        pod = {
            "metadata": {"uid": "controller"},
            "spec": {"serviceAccountName": "controller", "containers": [{"args": ["controller-only"]}]},
            "status": {
                "phase": "Running",
                "conditions": [{"type": "Ready", "status": "True"}],
                "containerStatuses": [{"imageID": "image", "ready": True, "restartCount": 0}],
            },
        }
        daemonsets = []
        with patch.object(
            test,
            "get",
            side_effect=lambda resource, **kwargs: {"items": [pod] if resource == "pods" else daemonsets},
        ):
            self.assertEqual(test.drivers(), {"controller"})
            pod["status"]["conditions"][0]["status"] = "False"
            self.assertIsNone(test.drivers())
            pod["status"]["conditions"][0]["status"] = "True"
            daemonsets.append({"metadata": {"name": "node"}})
            with self.assertRaisesRegex(RuntimeError, "DaemonSet"):
                test.drivers()

    def test_profile_or_vm_collision_and_busy_runtime(self):
        for name, state in [("test", "stopped"), ("other", "running")]:
            with (
                self.subTest(name=name),
                patch.object(fabric, "inventory", return_value={name: {"status": {"state": state}}}),
                self.assertRaises(RuntimeError),
            ):
                fabric.preflight({"test"})

    def test_rejects_emulation_or_shared_store(self):
        config = {"sharedImageStore": False, "kubernetesVersion": "v1.36.4"}
        node = {"platform": {"architecture": "arm64"}, "rosetta": False}
        rows = {n: {"configuration": node, "status": {"state": "running"}} for n in ("test", "a", "b")}
        with patch.object(fabric, "inventory", return_value=rows):
            fabric.verify_profile("test", {"a", "b"}, "v1.36.4", config)
            for target, replacement in (
                (config, {"sharedImageStore": True}),
                (node, {"rosetta": True}),
                (node, {"platform": {"architecture": "amd64"}}),
            ):
                with patch.dict(target, replacement), self.assertRaises(RuntimeError):
                    fabric.verify_profile("test", {"a", "b"}, "v1.36.4", config)

    def test_failed_creation_does_not_authorize_deletion(self):
        with (
            patch.object(fabric, "run", side_effect=TimeoutError) as run,
            self.assertRaises(TimeoutError),
        ):
            fabric.run_cluster("test", {"a", "b"}, None, "v1.36.4")
        run.assert_called_once()
        self.assertEqual(run.call_args.args[2], "create")

    def test_cleanup_after_failure_requires_unchanged_profile(self):
        config = {
            "name": "test",
            "creationDate": "original",
            "nodes": [{"name": n} for n in ("test", "a", "b")],
        }
        profile = {"test": {"configuration": config}}
        for changed in (False, True):
            current = (
                {"test": {"configuration": dict(config, creationDate="other")}} if changed else profile
            )
            with (
                self.subTest(changed=changed),
                patch.object(fabric, "run") as run,
                patch.object(fabric, "inventory", side_effect=[profile, current, {}, {}]),
            ):
                # Fail the native VM gate after creation.
                with patch.object(fabric, "verify_profile", side_effect=RuntimeError("unsafe VM")):
                    message = "refusing deletion" if changed else "unsafe VM"
                    with self.assertRaisesRegex(RuntimeError, message):
                        fabric.run_cluster("test", {"a", "b"}, None, "v1.36.4")
                self.assertEqual(run.call_count, 1 if changed else 2)
                if not changed:
                    run.assert_called_with(
                        "container", "cluster-versioned", "delete", "--name", "test", timeout=180
                    )

    def test_pending_requires_both_reserved_pods_and_scheduler_events(self):
        pods = [{"metadata": {"uid": i}, "spec": {}, "status": {"phase": "Pending"}} for i in ("a", "b")]
        events = [{"involvedObject": p["metadata"], "reason": "BindingConditionsPending"} for p in pods]
        status = {"allocation": {"devices": {}}, "reservedFor": [p["metadata"] for p in pods]}
        claim = {"status": status}
        self.assertTrue(fabric.held(claim, pods, events))
        self.assertFalse(fabric.held(claim, pods, events[:1]))
        self.assertFalse(fabric.held(claim, pods, [events[0], events[0]]))
        pods[0]["spec"]["nodeName"] = "worker"
        self.assertFalse(fabric.held(claim, pods, events))
        pods[0]["spec"].clear()
        status["reservedFor"].pop()
        self.assertFalse(fabric.held(claim, pods, events))

    def test_slot_and_id_must_match_ready_claim(self):
        device = {
            **fabric.SLOT,
            "data": {"fabricID": "new", "allocationEpoch": "backend:2"},
            "conditions": [
                {"type": "fabric.example.com/Ready", "status": "True"},
                {"type": "fabric.example.com/Failed", "status": "False"},
            ],
        }
        result = {**fabric.SLOT, **fabric.CONDITIONS, "request": "fabric"}
        claim = {
            "metadata": {"name": "shared", "uid": "new"},
            "status": {"allocation": {"devices": {"results": [result]}}, "devices": [device]},
        }
        owner = {"name": "shared", "namespace": fabric.WORK, "uid": "new"}
        slot = {**fabric.SLOT, "version": 1, "counter": 2, "state": {"Active": owner}}
        backend = {"metadata": {"uid": "backend"}, "data": {"slot.json": json.dumps(slot)}}
        fabric.validate_claim(claim, backend)
        for policy in ({}, {"skipNodeOperations": []}, {"skipNodeOperations": ["Prepare"]}):
            with patch.dict(result, policy), self.assertRaisesRegex(RuntimeError, "skipNodeOperations"):
                fabric.validate_claim(claim, backend, controller_only=True)
        with patch.dict(result, {"skipNodeOperations": ["*"]}):
            fabric.validate_claim(claim, backend, controller_only=True)
            with self.assertRaisesRegex(RuntimeError, "skipNodeOperations"):
                fabric.validate_claim(claim, backend)
        for change in (
            {"counter": 1},
            {"state": "Idle"},
            {"state": {"Active": {**owner, "uid": "old"}}},
        ):
            with (
                patch.dict(backend["data"], {"slot.json": json.dumps({**slot, **change})}),
                self.assertRaises(RuntimeError),
            ):
                fabric.validate_claim(claim, backend)
        for change in ({"data": {"fabricID": "old"}}, {"device": "slot-1"}, {"conditions": []}):
            with (
                self.subTest(change=change),
                patch.dict(device, change),
                self.assertRaises(RuntimeError),
            ):
                fabric.validate_claim(claim, backend)

    def test_rejects_partial_or_stale_worker_files(self):
        files = [
            "hash  fabric.example.com_metadata_new_fabric.json",
            "hash  dra-device-metadata/new/journal.json",
        ]
        self.assertTrue(fabric.attached(files, "new"))
        self.assertTrue(fabric.attached([], None))
        self.assertFalse(fabric.attached(files, None))
        self.assertFalse(fabric.attached(files[:1], "new"))
        self.assertFalse(fabric.attached(files + ["hash  dra-device-metadata/old/journal.json"], "new"))

    def test_contention_requires_explicit_allocation_rejection(self):
        test = fabric.Fabric("test", {"a", "b"}, "image")
        condition = {"reason": "Unschedulable", "message": "untolerated taint"}
        pod = {"metadata": {"uid": "waiting"}, "spec": {}, "status": {"conditions": [condition]}}
        with patch.object(
            test, "get", side_effect=[pod, {}, pod, {}, pod, {"status": {"allocation": {"devices": {}}}}]
        ):
            self.assertIsNone(test.blocked())
            condition["message"] = "2 cannot allocate all claims"
            self.assertEqual(test.blocked(), "waiting")
            with self.assertRaises(RuntimeError):
                test.blocked()


if __name__ == "__main__":
    unittest.main()
