#!/usr/bin/env python3
"""Exercise shared_fabric on a new, private Apple Container cluster."""

import argparse
import json
import os
import platform
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

FIXTURE = Path(__file__).resolve().parents[1] / "examples/shared_fabric"
SYSTEM = "fabric-system"
WORK = "fabric-example"
DRIVER = "fabric.example.com"
LABEL = DRIVER + "/island"
SLOT = {"driver": DRIVER, "pool": "island-a", "device": "slot-0"}
CONDITIONS = {"bindingConditions": [DRIVER + "/Ready"], "bindingFailureConditions": [DRIVER + "/Failed"]}
GATE = "DRAOptionalNodeOperations"
CONTROL_PLANE = ("kube-apiserver", "kube-controller-manager", "kube-scheduler")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def until(description, check, timeout=150):
    print(description, file=sys.stderr, flush=True)
    deadline = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(2)


def run(*args, timeout=40, **kwargs):
    return subprocess.run(
        args, check=True, stdout=subprocess.PIPE, text=True, timeout=timeout, **kwargs
    ).stdout.strip()


def inventory(*command):
    rows = json.loads(run("container", *command, "--format", "json"))
    require(
        isinstance(rows, list) and all(row["id"] and row["status"]["state"] for row in rows),
        "Invalid Container inventory",
    )
    by_id = {row["id"]: row for row in rows}
    require(len(by_id) == len(rows), "Duplicate IDs in Container inventory")
    return by_id


def preflight(names):
    for command in (
        ("cluster", "ls"),
        ("cluster-versioned", "list"),
        ("list", "--all"),
        ("machine", "list"),
    ):
        rows = inventory(*command)
        require(names.isdisjoint(rows), "Existing profile or VM")
        require(
            all(row["status"]["state"] == "stopped" for row in rows.values()),
            f"Container runtime in use: {command}",
        )


def verify_profile(cluster, workers, version, config):
    names = workers | {cluster}
    require(
        config["sharedImageStore"] is False and config["kubernetesVersion"] == version,
        "Unexpected profile",
    )
    nodes = inventory("cluster-versioned", "list")
    for name in names:
        node = nodes[name]
        require(
            node["status"]["state"] == "running"
            and node["configuration"]["platform"]["architecture"] == "arm64"
            and node["configuration"]["rosetta"] is False,
            f"Unsafe VM: {name}",
        )


def load_image(worker, archive):
    require(run("container", "exec", worker, "hostname") == worker, "Wrong worker")
    with archive.open("rb") as stream:
        run(
            "container",
            "exec",
            "-i",
            worker,
            "ctr",
            "-n",
            "k8s.io",
            "images",
            "import",
            "--local",
            "-",
            stdin=stream,
            timeout=120,
        )
    run(
        "container",
        "exec",
        worker,
        "timeout",
        "60",
        "crictl",
        "pull",
        "docker.io/library/busybox:1.37",
        timeout=70,
    )
    images = json.loads(run("container", "exec", worker, "crictl", "images", "-o", "json"))
    [image] = [i for i in images["images"] if "docker.io/library/shared-fabric:local" in i["repoTags"]]
    return image["id"]


def uid(obj):
    return obj["metadata"]["uid"]


def pod_ready(pod):
    return (
        not pod["metadata"].get("deletionTimestamp")
        and pod["status"].get("phase") == "Running"
        and any(
            c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", [])
        )
    )


def ready(pod):
    statuses = pod["status"].get("containerStatuses", [])
    return (
        pod_ready(pod)
        and len(statuses) == 1
        and statuses[0]["ready"]
        and statuses[0]["restartCount"] == 0
    )


def reservations(claim):
    return {r["uid"] for r in claim.get("status", {}).get("reservedFor", [])}


def held(claim, pods, events):
    pending = {e["involvedObject"]["uid"] for e in events if e["reason"] == "BindingConditionsPending"}
    ids = {uid(p) for p in pods}
    return (
        len(ids) == 2
        and ids <= pending
        and reservations(claim) == ids
        and claim["status"].get("allocation")
        and not claim["status"].get("devices")
        and all(p["status"]["phase"] == "Pending" and not p["spec"].get("nodeName") for p in pods)
    )


def record(backend):
    slot = json.loads(backend["data"]["slot.json"])
    require(slot["version"] == 1 and all(slot[k] == v for k, v in SLOT.items()), "Wrong backend")
    return slot


def epoch(backend):
    return f"{uid(backend)}:{record(backend)['counter']}"


def check_policy(spec, controller_only):
    expected = ["*"] if controller_only else []
    require(spec.get("skipNodeOperations", []) == expected, f"Expected skipNodeOperations {expected}")


def validate_claim(claim, backend, controller_only=False):
    [result] = claim["status"]["allocation"]["devices"]["results"]
    check_policy(result, controller_only)
    [device] = claim["status"]["devices"]
    require(all(result[k] == device[k] == v for k, v in SLOT.items()), "Wrong slot")
    require(
        result["request"] == "fabric" and all(result[k] == v for k, v in CONDITIONS.items()),
        "Wrong request or missing binding conditions",
    )
    owner = {"namespace": WORK, "name": claim["metadata"]["name"], "uid": uid(claim)}
    slot = record(backend)
    require(slot["state"] == {"Active": owner} and slot["counter"] > 0, "Wrong active owner")
    require(
        device["data"] == {"fabricID": uid(claim), "allocationEpoch": epoch(backend)},
        "Stale fabric identity",
    )
    require(
        {c["type"]: c["status"] for c in device["conditions"]}
        == {DRIVER + "/Ready": "True", DRIVER + "/Failed": "False"},
        "Wrong device status",
    )


def hashes(worker):
    # The runtime image has no shell. Inspect the worker's two stores directly.
    script = """
        set -eu
        cd /var/run/cdi
        for f in fabric.example.com_metadata_*.json; do
            if test -f "$f"; then sha256sum "$f"; fi
        done
        cd /var/lib/kubelet/plugins/fabric.example.com
        for f in dra-device-metadata/*/journal.json; do
            if test -f "$f"; then sha256sum "$f"; fi
        done
    """
    return run("container", "exec", worker, "sh", "-ec", script).splitlines()


def attached(files, identity):
    expected = (
        {f"{DRIVER}_metadata_{identity}_fabric.json", f"dra-device-metadata/{identity}/journal.json"}
        if identity
        else set()
    )
    return {line.split(maxsplit=1)[1] for line in files} == expected


def competitor(claim, deployment):
    # Reuse the submitted fixture, dropping anti-affinity so only the slot blocks us.
    spec = deployment["spec"]["template"]["spec"]
    spec.pop("affinity")
    spec["resourceClaims"][0]["resourceClaimName"] = "waiting"
    args = spec["containers"][0]["args"]
    args[0] = args[0].replace("/shared/", "/waiting/")
    return [
        {
            "apiVersion": claim["apiVersion"],
            "kind": "ResourceClaim",
            "metadata": {"name": "waiting", "namespace": WORK},
            "spec": claim["spec"],
        },
        {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "waiting-consumer", "namespace": WORK},
            "spec": spec,
        },
    ]


def validate_init_access(spec, controller_only):
    require(
        spec["serviceAccountName"] == "participant"
        and spec.get("automountServiceAccountToken") is False
        and spec["restartPolicy"] == "Never",
        "Unsafe participant credentials or restart policy",
    )
    [app] = spec["containers"]
    require(not app.get("volumeMounts") and not app.get("envFrom"), "Application received credentials")
    [arrival, waiter] = spec["initContainers"]
    for container, name in ((arrival, "arrive"), (waiter, "wait")):
        [mount] = container["volumeMounts"]
        require(
            container["name"] == name
            and container["args"] == [name, "controller-only" if controller_only else "required"]
            and mount["name"] == "api"
            and mount["mountPath"] == "/var/run/secrets/kubernetes.io/serviceaccount"
            and mount["readOnly"],
            "Wrong init configuration",
        )
    require(
        spec["resourceClaims"] == [{"name": "fabric", "resourceClaimName": "shared"}]
        and arrival["resources"]["claims"] == app["resources"]["claims"] == [{"name": "fabric"}],
        "Wrong collective claim",
    )


def arrival_status(pod, claim, backend):
    statuses = {s["name"]: s["state"] for s in pod["status"].get("initContainerStatuses", [])}
    done = statuses.get("arrive", {}).get("terminated")
    if not done:
        return None
    require(done["exitCode"] == 0, "Arrival failed")
    require(
        json.loads(done["message"])
        == {
            "version": 1,
            "podUid": uid(pod),
            "node": pod["spec"]["nodeName"],
            "claimUid": uid(claim),
            "epoch": epoch(backend),
        },
        "Mismatched arrival",
    )
    return done["finishedAt"]


def require_blocked(pod):
    for status in pod["status"].get("containerStatuses", []):
        require(
            not status.get("started")
            and not status.get("lastState")
            and not status["restartCount"]
            and "waiting" in status["state"],
            "Application started before peer arrival",
        )


def verify_order(pods, claim, backend):
    arrivals = {uid(p): arrival_status(p, claim, backend) for p in pods}
    starts = {uid(p): p["status"]["containerStatuses"][0]["state"]["running"]["startedAt"] for p in pods}
    require(
        len(arrivals) == 2 and all(arrivals.values()) and max(arrivals.values()) <= min(starts.values()),
        "Application started before both arrivals",
    )
    return {"arrived": arrivals, "started": starts}


class Fabric:
    def __init__(self, cluster, workers, image, controller_only=False):
        self.cluster = cluster
        self.workers = workers
        self.image = image
        self.controller_only = controller_only
        self.driver = FIXTURE / ("controller-only/driver" if controller_only else "k8s")
        self.workload = FIXTURE / ("controller-only/workload" if controller_only else "workload")

    def k(self, *args, ns=WORK, **kwargs):
        return run(
            "kubectl",
            "--context",
            self.cluster,
            "--request-timeout=130s",
            *(["-n", ns] if ns else []),
            *args,
            timeout=140,
            **kwargs,
        )

    def get(self, resource, *args, ns=WORK):
        return json.loads(self.k("get", resource, *args, "-o", "json", ns=ns))

    def create(self, obj):
        self.k("create", "-f", "-", ns=obj["metadata"].get("namespace"), input=json.dumps(obj))

    def slices(self):
        return self.get("resourceslices", "--field-selector", f"spec.driver={DRIVER}")["items"]

    def drivers(self):
        pods = self.get("pods", ns=SYSTEM)["items"]
        if len(pods) != (1 if self.controller_only else 3) or not all(ready(p) for p in pods):
            return None
        require(
            all(p["status"]["containerStatuses"][0]["imageID"] == self.image for p in pods),
            "Driver image differs from imported image",
        )
        [controller] = [p for p in pods if p["spec"]["serviceAccountName"] == "controller"]
        role = "controller-only" if self.controller_only else "controller"
        require(controller["spec"]["containers"][0]["args"] == [role], "Wrong controller mode")
        if self.controller_only:
            require(not self.get("daemonsets", ns=SYSTEM)["items"], "Unexpected node DaemonSet")
        else:
            require(
                {p["spec"]["nodeName"] for p in pods if p["spec"]["serviceAccountName"] == "node"}
                == self.workers,
                "Missing node plugin",
            )
        return {uid(p) for p in pods}

    def scale(self, count):
        self.k("scale", "deployment/participants", f"--replicas={count}")

    def backend(self):
        return self.get("configmap/fabric-slot", ns=SYSTEM)

    def access(self):
        for account in ("node", "controller"):
            for verb, name in (("get", "fabric-slot"), ("update", "fabric-slot"), ("get", "other")):
                allowed = name == "fabric-slot" and (
                    account == "controller" or (verb == "get" and not self.controller_only)
                )
                self.check_access(
                    f"system:serviceaccount:{SYSTEM}:{account}",
                    SYSTEM,
                    verb,
                    "configmaps/" + name,
                    allowed,
                )

    def check_access(self, account, namespace, verb, resource, allowed):
        try:
            answer = self.k("auth", "can-i", verb, resource, "--as=" + account, ns=namespace)
        except subprocess.CalledProcessError as exc:
            if exc.returncode != 1 or exc.stdout.strip() != "no":
                raise
            answer = "no"
        require(answer == ("yes" if allowed else "no"), f"Unexpected {account} {verb} on {resource}")

    def worker_files(self):
        if not self.controller_only:
            return {w: hashes(w) for w in self.workers}
        # Fresh workers must never acquire the fixture's registration, plugin or CDI files.
        for worker in self.workers:
            run(
                "container",
                "exec",
                worker,
                "sh",
                "-ec",
                """
                cd /var/lib/kubelet
                test ! -e plugins/fabric.example.com
                for f in plugins_registry/fabric_example_com-* /var/run/cdi/fabric.example.com*; do
                    test ! -e "$f"
                done
                """,
            )
        return {w: [] for w in self.workers}

    def attachment(self, name, count):
        pods = [
            p
            for p in self.get("pods")["items"]
            if p["spec"]["resourceClaims"][0]["resourceClaimName"] == name
        ]
        if len(pods) != count or not all(ready(p) for p in pods):
            return None
        claim = self.get("resourceclaim/" + name)
        if reservations(claim) != {uid(p) for p in pods}:
            return None
        validate_claim(claim, self.backend(), self.controller_only)
        placement = {p["spec"]["nodeName"]: uid(p) for p in pods}
        require(len(placement) == count and placement.keys() <= self.workers, "Wrong placement")
        files = self.worker_files()
        if not self.controller_only and not all(
            attached(files[w], uid(claim) if w in placement else None) for w in files
        ):
            return None
        for pod in pods:
            path = f"/var/run/kubernetes.io/dra-device-attributes/resourceclaims/{name}/fabric/{DRIVER}-metadata.json"
            if self.controller_only:
                self.k("exec", pod["metadata"]["name"], "--", "test", "!", "-e", path)
                continue
            meta = json.loads(self.k("exec", pod["metadata"]["name"], "--", "cat", path))
            require(
                uid(meta) == uid(claim)
                and meta["metadata"]["name"] == name
                and meta["metadata"]["namespace"] == WORK,
                "Wrong mounted claim",
            )
            [request] = meta["requests"]
            [device] = request["devices"]
            require(
                request["name"] == "fabric"
                and device["driver"] == DRIVER
                and device["pool"] == SLOT["pool"]
                and device["name"] == SLOT["device"],
                "Wrong mounted slot",
            )
        return claim, placement, files

    def binding(self):
        claim = self.get("resourceclaim/shared")
        pods = self.get("pods")["items"]
        if held(claim, pods, self.get("events")["items"]):
            [result] = claim["status"]["allocation"]["devices"]["results"]
            check_policy(result, self.controller_only)
            return claim

    def blocked(self):
        pod = self.get("pod/waiting-consumer")
        require(
            not pod["spec"].get("nodeName")
            and not self.get("resourceclaim/waiting").get("status", {}).get("allocation"),
            "Competing claim acquired the occupied slot",
        )
        if any(
            c.get("reason") == "Unschedulable" and "cannot allocate all claims" in c["message"]
            for c in pod["status"].get("conditions", [])
        ):
            return uid(pod)

    def stop_controller(self):
        self.k("scale", "deployment/controller", "--replicas=0", ns=SYSTEM)
        until(
            "Stopping controller",
            lambda: not self.get("pods", "-l", "app=fabric-controller", ns=SYSTEM)["items"],
        )

    def install(self):
        self.k("label", "nodes", *sorted(self.workers), LABEL + "=a")
        # Kustomize includes objects in two namespaces. Do not override them.
        if self.controller_only:
            self.k("create", "namespace", SYSTEM, "--save-config", ns=None)
        else:
            self.k("apply", "-f", FIXTURE / "k8s/access.yaml", ns=None)
        self.k("create", "-f", FIXTURE / "backend.yaml", ns=SYSTEM)
        self.k("apply", "-k", self.driver, ns=None)
        self.access()
        until("Waiting for driver Pods", self.drivers)
        slices = until("Waiting for shared slot", self.slices)
        [published] = slices
        check_policy(published["spec"], self.controller_only)
        require(
            published["spec"]["devices"] == [{"name": SLOT["device"], **CONDITIONS}],
            "Missing binding conditions",
        )
        return slices

    def provision(self):
        slices = self.install()
        self.stop_controller()
        self.k("apply", "-k", self.workload)
        pending = until("Waiting for both unbound reservations", self.binding)
        self.k("scale", "deployment/controller", "--replicas=1", ns=SYSTEM)
        before = until("Checking both participants", lambda: self.attachment("shared", 2))
        claim, _, _ = before
        require(
            uid(claim) == uid(pending)
            and reservations(claim) == reservations(pending)
            and claim["status"]["allocation"] == pending["status"]["allocation"],
            "Allocation changed during binding",
        )

        return slices, before

    def restart(self, slices, before):
        backend = self.backend()
        self.k("apply", "-k", self.driver, ns=None)
        drivers = until("Checking restored controller", self.drivers)
        resources = ["deployment/controller"]
        if not self.controller_only:
            resources.append("daemonset/node")
        for resource in resources:
            print("Restarting", resource, file=sys.stderr, flush=True)
            self.k("rollout", "restart", resource, ns=SYSTEM)
            self.k("rollout", "status", resource, "--timeout=120s", ns=SYSTEM)
        restarted = until("Checking restarted driver Pods", self.drivers)
        require(
            drivers.isdisjoint(restarted)
            and self.backend() == backend
            and self.slices() == slices
            and self.attachment("shared", 2) == before,
            "Restart changed live attachments",
        )
        self.reject_withdrawal()

    def reject_withdrawal(self):
        try:
            self.k(
                "exec",
                "deployment/controller",
                "--",
                "/usr/local/bin/k8s-device-plugin-dra-example",
                "withdraw",
                ns=SYSTEM,
                stderr=subprocess.PIPE,
            )
        except subprocess.CalledProcessError as exc:
            if "remove all fixture claims before withdrawal" not in exc.stderr:
                raise
        else:
            raise RuntimeError("Withdrawal succeeded while occupied")

    def reacquire(self, before):
        # Hide deallocation from the controller. The old backend still owns the
        # same UID when it next sees a new allocation without a device marker.
        stale = self.backend()
        self.stop_controller()
        self.scale(0)

        def drained():
            claim = self.get("resourceclaim/shared")
            return (
                not self.get("pods")["items"]
                and not any(
                    claim.get("status", {}).get(k) for k in ("allocation", "devices", "reservedFor")
                )
                and not any(self.worker_files().values())
            )

        until("Waiting for release with controller offline", drained)
        self.scale(2)
        pending = until("Waiting for same-UID allocation", self.binding)
        require(uid(pending) == uid(before[0]) and self.backend() == stale, "Lost original identity")
        self.k("scale", "deployment/controller", "--replicas=1", ns=SYSTEM)
        renewed = until("Checking a fresh epoch for the same UID", lambda: self.attachment("shared", 2))
        current = self.backend()
        require(
            uid(renewed[0]) == uid(pending)
            and reservations(renewed[0]) == reservations(pending)
            and uid(current) == uid(stale)
            and record(current)["counter"] > record(stale)["counter"],
            "Same-UID acquisition reused stale state",
        )
        # Send the old owner's conditional release. Only a real conflict counts.
        stale["data"]["slot.json"] = json.dumps({**record(stale), "state": "Idle"})
        try:
            self.k("replace", "-f", "-", input=json.dumps(stale), ns=SYSTEM, stderr=subprocess.PIPE)
        except subprocess.CalledProcessError as exc:
            if "(Conflict)" not in exc.stderr:
                raise
        else:
            raise RuntimeError("Stale release succeeded")
        require(self.backend() == current, "Stale release changed backend")
        return renewed

    def reassign(self, before):
        claim, both, files = before
        for obj in competitor(claim, self.get("deployment/participants")):
            self.create(obj)
        waiting = until("Checking allocation rejection", self.blocked)
        replacement_id = uid(self.get("resourceclaim/waiting"))
        self.scale(1)
        partial, survivor, remaining = until(
            "Checking independent detach", lambda: self.attachment("shared", 1)
        )
        require(
            uid(partial) == uid(claim)
            and survivor.items() < both.items()
            and all(remaining[w] == files[w] for w in survivor)
            and self.blocked() == waiting,
            "Premature reassignment or changed survivor",
        )
        self.scale(0)
        after = until("Checking reassignment", lambda: self.attachment("waiting", 1))
        replacement, active, _ = after
        require(
            uid(replacement) == replacement_id != uid(claim) and list(active.values()) == [waiting],
            "Replacement identity changed",
        )
        old = self.get("resourceclaim/shared")
        require(
            uid(old) == uid(claim)
            and not any(old.get("status", {}).get(k) for k in ("allocation", "devices", "reservedFor")),
            "Original claim still allocated",
        )
        self.k("delete", "resourceclaim/shared")
        require(self.attachment("waiting", 1) == after, "Late deletion damaged replacement")

        return {
            "shared": uid(claim),
            "participants": both,
            "survivor": survivor,
            "waiting": replacement_id,
            "replacement": active,
        }

    def retire(self, slices):
        # Leave residual ownership for the one-shot withdrawal to recover.
        self.stop_controller()
        active = self.backend()
        self.k("delete", "pod/waiting-consumer")
        until("Checking worker cleanup", lambda: not any(self.worker_files().values()))
        self.k("delete", "resourceclaim/waiting", "deployment/participants")
        self.withdraw(slices, active)

    def withdraw(self, slices, active, endpoints=False):
        if not endpoints:
            self.k("delete", "deviceclass/" + DRIVER, ns=None)
        spec = self.get("deployment/controller", ns=SYSTEM)["spec"]["template"]["spec"]
        print("Stopping controller for withdrawal", file=sys.stderr, flush=True)
        self.k("delete", "deployment/controller", "--cascade=foreground", ns=SYSTEM)
        require(self.slices() == slices, "Slot changed before withdrawal")
        spec["containers"][0]["args"] = ["withdraw"]
        spec["restartPolicy"] = "Never"
        self.create(
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "spec": spec,
                "metadata": {"name": "retire", "namespace": SYSTEM},
            }
        )
        self.k(
            "wait", "--for=jsonpath={.status.phase}=Succeeded", "pod/retire", "--timeout=90s", ns=SYSTEM
        )
        expected = [s for s in slices if s["spec"].get("nodeName")] if endpoints else []
        require(self.slices() == expected, "Withdrawal changed the wrong inventory")
        idle = self.backend()
        require(record(idle)["state"] == "Idle" and epoch(idle) == epoch(active), "Backend did not drain")

    def participant_access(self):
        account = f"system:serviceaccount:{WORK}:participant"
        for ns, resource, names in (
            (WORK, "pods", ["member-a", "member-b"]),
            (WORK, "resourceclaims", ["shared"]),
            (SYSTEM, "configmaps", ["fabric-slot"]),
        ):
            for name in names:
                self.check_access(account, ns, "get", f"{resource}/{name}", True)
            self.check_access(account, ns, "get", resource + "/other", False)
            self.check_access(account, ns, "list", resource, False)
            for verb in ("patch", "update", "delete"):
                self.check_access(account, ns, verb, f"{resource}/{names[0]}", False)

    def lone_member(self, timed_out=False):
        pod = self.get("pod/member-a")
        require_blocked(pod)
        validate_init_access(pod["spec"], self.controller_only)
        statuses = {s["name"]: s for s in pod["status"].get("initContainerStatuses", [])}
        waiting = statuses.get("wait", {}).get("state", {})
        if timed_out:
            if pod["status"]["phase"] != "Failed":
                return None
            require(waiting["terminated"]["exitCode"] != 0, "Missing peer did not block startup")
            logs = self.k("logs", "member-a", "-c", "wait")
            require("collective startup timeout" in logs, "Unexpected failure while waiting for peer")
            return uid(pod)
        require(pod["status"]["phase"] != "Failed", "First member failed")
        if "running" not in waiting:
            return None
        claim = self.get("resourceclaim/shared")
        backend = self.backend()
        validate_claim(claim, backend, self.controller_only)
        require(
            reservations(claim) == {uid(pod)} and arrival_status(pod, claim, backend),
            "Wrong initial reservation or arrival",
        )
        return uid(pod), uid(claim), backend

    def drain_pair(self, *pods):
        self.k("delete", *pods)

        def idle():
            claim = self.get("resourceclaim/shared")
            return (
                not self.get("pods")["items"]
                and not any(
                    claim.get("status", {}).get(k) for k in ("allocation", "devices", "reservedFor")
                )
                and record(self.backend())["state"] == "Idle"
                and not any(self.worker_files().values())
            )

        until("Waiting for released claim and idle backend", idle)

    def collective(self):
        slices = self.install()
        overlay = FIXTURE / (
            "controller-only/collective" if self.controller_only else "collective/workload"
        )
        rendered = run("kubectl", "kustomize", overlay)
        objects = [
            json.loads(line) for line in run("yq", "-o=json", "-I=0", ".", input=rendered).splitlines()
        ]
        members = {}
        for obj in objects:
            if obj["kind"] == "Pod":
                validate_init_access(obj["spec"], self.controller_only)
                members[obj["metadata"]["name"]] = obj
            else:
                self.create(obj)
        require(set(members) == {"member-a", "member-b"}, "Unexpected participants")
        self.participant_access()
        self.create(members["member-a"])
        first, claim_id, original = until("Checking first arrival with peer absent", self.lone_member)
        expired = until(
            "Waiting for the missing-peer deadline", lambda: self.lone_member(True), timeout=165
        )
        require(first == expired, "Timeout Pod changed")
        self.drain_pair("pod/member-a")

        self.create(members["member-a"])
        retry, shared, renewed = until("Checking a fresh arrival after drain", self.lone_member)
        require(
            retry != first
            and shared == claim_id
            and uid(renewed) == uid(original)
            and record(renewed)["counter"] > record(original)["counter"],
            "Reused stale arrival or allocation",
        )
        drivers = until("Checking controller before restart", self.drivers)
        self.k("rollout", "restart", "deployment/controller", ns=SYSTEM)
        self.k("rollout", "status", "deployment/controller", "--timeout=120s", ns=SYSTEM)
        restarted = until("Checking controller after restart", self.drivers)
        require(
            len(drivers - restarted) == 1 and self.lone_member() == (retry, shared, renewed),
            "Controller restart changed the waiting participant",
        )

        self.create(members["member-b"])
        claim, placement, _ = until("Waiting for both applications", lambda: self.attachment("shared", 2))
        pods = self.get("pods")["items"]
        require(
            uid(claim) == shared
            and retry in placement.values()
            and self.backend() == renewed
            and {uid(p) for p in pods} == reservations(claim)
            and {p["metadata"]["name"] for p in pods} == set(members),
            "Collective membership changed",
        )
        for pod in pods:
            validate_init_access(pod["spec"], self.controller_only)
            require(
                all(s["imageID"] == self.image for s in pod["status"]["initContainerStatuses"]),
                "Unexpected participant image",
            )
            self.k(
                "exec",
                pod["metadata"]["name"],
                "-c",
                "participant",
                "--",
                "test",
                "!",
                "-e",
                "/var/run/secrets/kubernetes.io/serviceaccount/token",
            )
        order = verify_order(pods, claim, renewed)
        self.drain_pair("pod/member-a", "pod/member-b")
        self.stop_controller()
        self.k("delete", "resourceclaim/shared")
        for obj in objects:
            if obj["kind"] in ("RoleBinding", "Role", "ServiceAccount"):
                self.k("delete", "-f", "-", input=json.dumps(obj), ns=None)
        self.withdraw(slices, renewed)
        return {
            "mode": "controller-only" if self.controller_only else "controller-and-node",
            "image": self.image,
            "slice": uid(slices[0]),
            "shared": shared,
            "timedOut": first,
            "participants": placement,
            **order,
            "epochs": [epoch(original), epoch(renewed)],
            "remainingSlices": 0,
        }

    def check_endpoint(self, pod, routes, shared):
        node = pod["spec"]["nodeName"]
        [local] = [
            r["resourceClaimName"]
            for r in pod["status"]["resourceClaimStatuses"]
            if r["name"] == "local"
        ]
        claim = self.get("resourceclaim", local)
        [entry] = [r for r in routes["pair"] if r["uid"] == uid(pod)]
        require(
            entry["node"] == node
            and entry["claim"]["uid"] == uid(claim)
            and reservations(claim) == {uid(pod)},
            "Wrong endpoint identity",
        )
        devices = claim["status"]["allocation"]["devices"]
        require(
            devices.get("config") == [
                {
                    "source": "FromClass",
                    "requests": ["nic"],
                    "opaque": {"driver": DRIVER, "parameters": {"profile": "local-nic"}},
                }
            ],
            "Expected the NIC class profile on the local allocation",
        )
        results = devices["results"]
        require(
            len(results) == 2 and {r["request"] for r in results} == {"nic", "accelerator"},
            "Incomplete local allocation",
        )
        for result in results:
            check_policy(result, False)
            require(
                result["driver"] == DRIVER
                and result["pool"] == "endpoint/" + node
                and result["device"] == result["request"],
                "Wrong worker or device",
            )
        [nic] = claim["status"]["devices"]
        [success] = [c for c in nic["conditions"] if c["type"] == DRIVER + "/Programmed"]
        require(
            nic["device"] == "nic"
            and success["status"] == "True"
            and success["message"] == routes["token"],
            "Unconfirmed NIC",
        )
        log = self.k("logs", pod["metadata"]["name"])
        files = hashes(node)
        expected = {f"{DRIVER}_metadata_{uid(claim)}_{r}.json" for r in ("nic", "accelerator")}
        expected.add(f"dra-device-metadata/{uid(claim)}/journal.json")
        if not self.controller_only:
            expected.update(
                [
                    f"{DRIVER}_metadata_{uid(shared)}_fabric.json",
                    f"dra-device-metadata/{uid(shared)}/journal.json",
                ]
            )
        require(
            {line.split(maxsplit=1)[1] for line in files} == expected,
            f"Unexpected preparation on {node}: {files}",
        )
        require(
            uid(claim) in log and (uid(shared) in log) != self.controller_only,
            "Missing or unexpected mounted metadata",
        )
        return {"pod": uid(pod), "node": node, "local": uid(claim), "files": sorted(expected)}

    def endpoints(self):
        fixture = FIXTURE / "endpoints"
        self.k("label", "nodes", *sorted(self.workers), LABEL + "=a")
        self.k("apply", "-f", FIXTURE / "k8s/access.yaml", ns=None)
        self.k("create", "-f", FIXTURE / "backend.yaml", ns=SYSTEM)
        self.k("apply", "-k", fixture / ("skip-slot" if self.controller_only else "driver"), ns=None)
        for resource in ("deployment/controller", "daemonset/node"):
            self.k("rollout", "status", resource, "--timeout=120s", ns=SYSTEM)
        drivers = self.get("pods", ns=SYSTEM)["items"]
        require(
            len(drivers) == 3
            and all(p["status"]["containerStatuses"][0]["imageID"] == self.image for p in drivers),
            "Wrong driver image",
        )
        until("Checking cluster and node publications", lambda: len(self.slices()) == 3)
        slices = self.slices()
        require(
            {s["spec"]["pool"]["name"] for s in slices}
            == {"island-a", *("endpoint/" + w for w in self.workers)},
            "Pool collision",
        )
        for item in slices:
            check_policy(item["spec"], self.controller_only and not item["spec"].get("nodeName"))
        for name in ("classes", "local", "shared", "member-a"):
            self.k("create", "-f", fixture / (name + ".json"), ns=None)

        def pending():
            pod = self.get("pod/member-a")
            shared = self.get("resourceclaim/shared")
            if not shared.get("status", {}).get("devices"):
                return None
            if not any(
                c["type"] == DRIVER + "/Ready" and c["status"] == "True"
                for c in shared["status"]["devices"][0]["conditions"]
            ):
                return None
            backend = self.backend()
            validate_claim(shared, backend, self.controller_only)
            [name] = [
                s["resourceClaimName"]
                for s in pod["status"]["resourceClaimStatuses"]
                if s["name"] == "local"
            ]
            local = self.get("resourceclaim", name)
            if reservations(local) != {uid(pod)}:
                return None
            require(
                not pod["spec"].get("nodeName")
                and not local["status"].get("devices")
                and "endpoints.json" not in backend["data"],
                "Premature setup",
            )
            return local

        attempt = until("Slot Ready with only A reserved and unbound", pending)
        name = attempt["metadata"]["name"]
        until(
            "Waiting for driver setup timeout",
            lambda: any(
                e["reason"] == "FailedScheduling"
                and "PeerTimeout" in e["message"]
                and e["involvedObject"]["name"] == "member-a"
                for e in self.get("events")["items"]
            ),
        )
        path = (
            f"/apis/resource.k8s.io/v1/namespaces/{WORK}/resourceclaims?watch=true&timeoutSeconds=2"
            f"&fieldSelector=metadata.name%3D{name}&resourceVersion={attempt['metadata']['resourceVersion']}"
        )
        history = [
            json.loads(line)["object"] for line in self.k("get", "--raw", path, ns=None).splitlines()
        ]
        require(
            any(
                uid(c) == uid(attempt)
                and not reservations(c)
                and not c.get("status", {}).get("allocation")
                and not c.get("status", {}).get("devices")
                for c in history
            ),
            "Missing unreserve after setup timeout",
        )
        retry = until("Checking clean same-UID NIC retry", pending)
        require(uid(retry) == uid(attempt), "Endpoint replaced")
        self.k("create", "-f", fixture / "member-b.json", ns=WORK)
        self.k("wait", "--for=condition=Ready", "pod/member-a", "pod/member-b", "--timeout=100s")
        active = self.backend()
        routes = json.loads(active["data"]["endpoints.json"])
        shared = self.get("resourceclaim/shared")
        validate_claim(shared, active, self.controller_only)
        require(
            routes["owner"]["uid"] == uid(shared) and routes["epoch"] == epoch(active),
            "Stale switch state",
        )
        members = [
            self.check_endpoint(self.get("pod/member-" + letter), routes, shared) for letter in "ab"
        ]
        require(
            {m["node"] for m in members} == self.workers and members[0]["local"] == uid(retry),
            "Missing scheduled pair",
        )
        self.reject_withdrawal()
        self.k("delete", "pod/member-a")
        until(
            "Confirming pair revocation with B still running",
            lambda: "endpoints.json" not in self.backend()["data"],
        )
        require(
            ready(self.get("pod/member-b")) and epoch(self.backend()) == epoch(active),
            "Live owner disrupted",
        )
        self.k("delete", "pod/member-b")
        until(
            "Checking unprepare and slot release",
            lambda: (
                all(not hashes(w) for w in self.workers)
                and record(self.backend())["state"] == "Idle"
                and len(self.get("resourceclaims")["items"]) == 1
            ),
        )
        self.k("delete", "resourceclaim/shared", "resourceclaimtemplate/local")
        self.k("delete", "-f", fixture / "classes.json", ns=None)
        self.stop_controller()
        self.withdraw(slices, active, endpoints=True)
        return {
            "image": self.image,
            "skipSlot": self.controller_only,
            "members": members,
            "epoch": epoch(active),
            "shared": uid(shared),
            "token": routes["token"],
            "timeoutUnreserved": uid(attempt),
            "revoked": True,
            "workerFilesAfter": 0,
            "remainingNodePools": 2,
        }

    def exercise(self):
        slices, before = self.provision()
        self.restart(slices, before)
        original = self.backend()
        renewed = self.reacquire(before)
        reacquired = self.backend()
        result = self.reassign(renewed)
        replacement = self.backend()
        require(
            uid(replacement) == uid(original)
            and record(replacement)["counter"] > record(reacquired)["counter"],
            "Reused epoch",
        )
        result["epochs"] = [epoch(b) for b in (original, reacquired, replacement)]
        result["initialParticipants"] = before[1]
        result["mode"] = "controller-only" if self.controller_only else "controller-and-node"
        if self.controller_only:
            result["slicePolicy"] = slices[0]["spec"]["skipNodeOperations"]
            [allocation] = before[0]["status"]["allocation"]["devices"]["results"]
            result["allocationPolicy"] = allocation["skipNodeOperations"]
        self.retire(slices)
        return {"image": self.image, "slice": uid(slices[0]), **result, "remainingSlices": 0}


def enable_optional_operations(cluster, workers, k):
    """Enable the alpha gate only on the runner's verified, disposable 1.37 VMs."""
    flag = f"--feature-gates={GATE}=true"
    require(run("container", "exec", cluster, "hostname") == cluster, "Wrong control plane")

    def read(node, path):
        source = run("container", "exec", node, "cat", path)
        return json.loads(run("yq", "-o=json", ".", input=source))

    def replace(node, path, config):
        # Atomic replacement. Kubelet ignores dotfiles in the static Pod directory.
        run(
            "container",
            "exec",
            "-i",
            node,
            "sh",
            "-ec",
            'tmp=$(mktemp "$(dirname "$1")/.fabric.XXXXXX"); cat >"$tmp"; mv "$tmp" "$1"',
            "sh",
            path,
            input=json.dumps(config),
        )

    for worker in sorted(workers):
        path = "/var/lib/kubelet/config.yaml"
        config = read(worker, path)
        require(
            config["kind"] == "KubeletConfiguration"
            and config["apiVersion"] == "kubelet.config.k8s.io/v1beta1"
            and GATE not in config.get("featureGates", {}),
            "Unexpected worker configuration",
        )
        config.setdefault("featureGates", {})[GATE] = True
        replace(worker, path, config)
        run("container", "exec", worker, "systemctl", "restart", "kubelet")

    for component in CONTROL_PLANE:
        path = f"/etc/kubernetes/manifests/{component}.yaml"
        pod = read(cluster, path)
        [container] = pod["spec"]["containers"]
        command = container["command"]
        require(
            pod["kind"] == "Pod"
            and pod["metadata"]["name"] == component
            and command[0] == component
            and not any(arg.startswith("--feature-gates") for arg in command),
            "Unexpected control-plane manifest",
        )
        command.append(flag)
        replace(cluster, path, pod)

    def worker_enabled(worker):
        data = json.loads(k("get", "--raw", f"/api/v1/nodes/{worker}/proxy/configz"))
        return data["kubeletconfig"].get("featureGates", {}).get(GATE) is True

    def enabled():
        # The API server restarts. Old Ready conditions alone do not prove adoption.
        try:
            pods = json.loads(k("-n", "kube-system", "get", "pods", "-o", "json"))["items"]
            running = {
                p["metadata"]["name"]
                for p in pods
                if flag in p["spec"]["containers"][0].get("command", []) and pod_ready(p)
            }
            return all(f"{c}-{cluster}" in running for c in CONTROL_PLANE) and all(
                worker_enabled(w) for w in workers
            )
        except subprocess.CalledProcessError:
            return False

    until(f"Waiting for {GATE} on control plane and workers", enabled)
    k("wait", "--for=condition=Ready", "nodes", "--all", "--timeout=120s")


def validate(cluster, workers, archive, version, controller_only, collective, endpoints=False, all_namespaces=False):
    def k(*args):
        return run("kubectl", "--context", cluster, *args, timeout=150)

    require(run("kubectl", "config", "current-context") == cluster, "Wrong kubeconfig")
    require(
        json.loads(k("version", "-o", "json"))["serverVersion"]["gitVersion"] == version,
        "Unexpected Kubernetes version",
    )
    k("wait", "--for=condition=Ready", "nodes", "--all", "--timeout=120s")
    nodes = json.loads(k("get", "nodes", "-o", "json"))["items"]
    require(
        {n["metadata"]["name"] for n in nodes} == workers | {cluster}
        and all(
            n["status"]["nodeInfo"]["architecture"] == "arm64"
            and n["status"]["nodeInfo"]["kubeletVersion"] == version
            for n in nodes
        ),
        "Unexpected Kubernetes nodes",
    )
    print("Loading driver on both workers", file=sys.stderr, flush=True)
    [image] = {load_image(w, archive) for w in sorted(workers)}
    if controller_only:
        enable_optional_operations(cluster, workers, k)
    fabric = Fabric(cluster, workers, image, controller_only)
    try:
        if all_namespaces:
            mode = "controller-only" if controller_only else "required"
            output = run(
                "cargo", "test", "--locked", "-p", "k8s-device-plugin-dra", "--example",
                "shared_fabric", "--", "--ignored", "--exact",
                "tests::live::tenants::all_namespaces", "--nocapture",
                cwd=FIXTURE, timeout=720,
                env=dict(os.environ, FABRIC_TEST_CONTEXT=cluster, FABRIC_IMAGE_ID=image,
                         FABRIC_MODE=mode, K8S_OPENAPI_ENABLED_VERSION="1.37"),
            )
            [report] = [line for line in output.splitlines() if line.startswith("FABRIC_REPORT=")]
            return json.loads(report.removeprefix("FABRIC_REPORT="))
        if endpoints:
            return fabric.endpoints()
        return fabric.collective() if collective else fabric.exercise()
    except Exception:
        if collective:
            for name in ("member-a", "member-b"):
                for step in ("arrive", "wait"):
                    try:
                        print(k("-n", WORK, "logs", name, "-c", step, "--tail=8"), file=sys.stderr)
                    except subprocess.SubprocessError:
                        pass
        for ns in (WORK, SYSTEM):
            for resource in ("pods", "events"):
                try:
                    print(k("-n", ns, "get", resource, "-o", "wide"), file=sys.stderr)
                except subprocess.SubprocessError:
                    pass
        raise


def run_cluster(cluster, workers, archive, version, controller_only=False, collective=False, endpoints=False, all_namespaces=False):
    print("Creating", cluster, file=sys.stderr, flush=True)
    run(
        "container",
        "cluster-versioned",
        "create",
        "--name",
        cluster,
        "--kubernetes-version",
        version,
        "--cpus",
        "2",
        "--memory",
        "3g",
        "--workers",
        "count=2,cpus=2,memory=2g",
        timeout=420,
    )
    # A failed create or ambiguous membership does not grant deletion authority.
    config = inventory("cluster", "ls")[cluster]["configuration"]
    names = workers | {cluster}
    require(
        config["name"] == cluster
        and config["creationDate"]
        and {n["name"] for n in config["nodes"]} == names,
        f"Cannot confirm ownership of {cluster}",
    )
    try:
        verify_profile(cluster, workers, version, config)
        return validate(cluster, workers, archive, version, controller_only, collective, endpoints, all_namespaces)
    finally:
        require(
            inventory("cluster", "ls")[cluster]["configuration"] == config,
            f"Profile changed, refusing deletion: {cluster}",
        )
        print("Deleting", cluster, file=sys.stderr, flush=True)
        run("container", "cluster-versioned", "delete", "--name", cluster, timeout=180)
        require(
            cluster not in inventory("cluster", "ls")
            and names.isdisjoint(inventory("cluster-versioned", "list")),
            "Cleanup failed",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="linux/arm64 shared-fabric:local OCI tar")
    parser.add_argument("--kubernetes-version", choices=["v1.36.4", "v1.37.0"], required=True)
    parser.add_argument(
        "--controller-only",
        action="store_true",
        help="skip the slot on v1.37.0 (with --endpoints, node plugins still serve local claims)",
    )
    parser.add_argument(
        "--collective", action="store_true", help="test the two-Pod startup barrier, timeout and retry"
    )
    parser.add_argument("--endpoints", action="store_true", help="test per-Pod NIC and accelerator claims")
    parser.add_argument("--all-namespaces", action="store_true", help="test changing tenants and guarded retirement")
    args = parser.parse_args()
    if args.all_namespaces and (args.endpoints or args.collective or args.kubernetes_version != "v1.37.0"):
        parser.error("--all-namespaces requires v1.37.0 and excludes --endpoints and --collective")
    if args.endpoints and (args.collective or args.kubernetes_version != "v1.37.0"):
        parser.error("--endpoints requires v1.37.0 and excludes --collective")
    if args.controller_only and args.kubernetes_version != "v1.37.0":
        parser.error("--controller-only requires Kubernetes v1.37.0")
    if args.controller_only or args.collective:
        yq = run("yq", "--version")
        require("mikefarah/yq/" in yq and "version v4." in yq, "Requires Mike Farah yq v4")
    require(args.archive.is_file(), "Missing OCI archive")
    require(
        platform.system() == "Darwin" and platform.machine() == "arm64", "Requires native macOS arm64"
    )
    cluster = "dra-fab-" + secrets.token_hex(5)
    workers = {cluster + "-worker-1", cluster + "-worker-2"}
    preflight(workers | {cluster})
    with tempfile.TemporaryDirectory() as private:
        os.environ["KUBECONFIG"] = str(Path(private) / "config")
        report = run_cluster(
            cluster, workers, args.archive, args.kubernetes_version, args.controller_only, args.collective,
            args.endpoints, args.all_namespaces,
        )
    print(json.dumps({"profile": cluster, "version": args.kubernetes_version, **report}, indent=2))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
