#!/usr/bin/env python3
"""VM-free guard and lifecycle checks for the shared fabric acceptance test."""

import importlib.util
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


class FabricTest(unittest.TestCase):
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
