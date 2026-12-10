#!/usr/bin/env bash
# Exercise the health protocol and observe changes on one running consumer.
set -euo pipefail
KUBECTL=${KUBECTL:-kubectl}
KUBE_CONTEXT=${KUBE_CONTEXT:?select a native validation context}
JQ=${JQ:-jq}
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
NAMESPACE=k8s-device-plugin-dra-example
DS=daemonset/k8s-device-plugin-dra-example
FIXTURE=$SCRIPT_DIR/e2e-first-available.yaml
CONSUMER=dra-example-first-available-consumer
CLAIM=dra-example-first-available
ANNOTATION=dra.example.com/fixture-health
driver_pod=
annotation_owned=0
k() { "$KUBECTL" --context "$KUBE_CONTEXT" --request-timeout=15s "$@"; }
minor=$(k version -o json | "$JQ" -er '.serverVersion.minor | capture("^(?<minor>[0-9]+)").minor | tonumber')
if ((minor >= 37)); then
    health_service=v1.DRAResourceHealth
else
    health_service=v1alpha1.DRAResourceHealth
fi
# The script owns only this opt-in env var. Refuse an existing override so
# cleanup can restore the absent/default state exactly.
k -n "$NAMESPACE" get "$DS" -o json |
    "$JQ" -e 'all(.spec.template.spec.containers[].env[]; .name != "DRA_EXAMPLE_RESOURCE_HEALTH" and .name != "DRA_EXAMPLE_DEVICE_METADATA")' >/dev/null
existing=$(k get -f "$FIXTURE" --ignore-not-found -o name)
test -z "$existing"
cleanup() {
    local result=$? cleanup_result=0
    trap - EXIT
    set +e
    k delete --ignore-not-found -f "$FIXTURE" --timeout=180s >/dev/null || cleanup_result=$?
    if ((annotation_owned)); then
        k -n "$NAMESPACE" annotate "$driver_pod" "$ANNOTATION-" >/dev/null || cleanup_result=$?
    fi
    k -n "$NAMESPACE" set env "$DS" DRA_EXAMPLE_RESOURCE_HEALTH- >/dev/null || cleanup_result=$?
    k -n "$NAMESPACE" rollout status "$DS" --timeout=180s || cleanup_result=$?
    if ((result == 0)); then result=$cleanup_result; fi
    exit "$result"
}
trap cleanup EXIT
k -n "$NAMESPACE" set env "$DS" DRA_EXAMPLE_RESOURCE_HEALTH=1
k -n "$NAMESPACE" rollout status "$DS" --timeout=180s
k apply -f "$FIXTURE"
k -n "$NAMESPACE" wait --for=condition=Ready "pod/$CONSUMER" --timeout=180s
k -n "$NAMESPACE" logs "pod/$CONSUMER" | grep -Fx 'DRA_E2E_DEVICE=widget-0'
consumer=$(k -n "$NAMESPACE" get "pod/$CONSUMER" -o json)
consumer_uid=$("$JQ" -er '.metadata.uid' <<< "$consumer")
node=$("$JQ" -er '.spec.nodeName' <<< "$consumer")
device=$(k -n "$NAMESPACE" get "resourceclaim/$CLAIM" -o json |
    "$JQ" -er '[.status.allocation.devices.results[] | select(.driver == "dra.example.com")] |
        if length == 1 then .[0].device else error("expected one allocated fixture device") end')
device_id="dra.example.com/widget=$device"
driver=$(k -n "$NAMESPACE" get pods -l app=k8s-device-plugin-dra-example --field-selector "spec.nodeName=$node" -o json |
    "$JQ" -ec 'if (.items | length) == 1 then .items[0] else error("expected one driver Pod on the consumer node") end')
driver_pod=pod/$("$JQ" -er '.metadata.name' <<< "$driver")
driver_uid=$("$JQ" -er '.metadata.uid' <<< "$driver")
restarts=$("$JQ" -er '.status.containerStatuses[] | select(.name == "dra-driver") | .restartCount' <<< "$driver")
"$JQ" -e --arg annotation "$ANNOTATION" '.metadata.annotations[$annotation] == null' <<< "$driver" >/dev/null

wait_health() {
    local expected=$1 attempt
    # Downward API volumes refresh on the kubelet's sync cycle.
    for attempt in {1..90}; do
        if k -n "$NAMESPACE" get "pod/$CONSUMER" -o json |
            "$JQ" -e --arg uid "$consumer_uid" --arg device "$device_id" --arg health "$expected" '
                .metadata.uid == $uid and .status.phase == "Running" and
                any(.status.containerStatuses[]? | select(.name == "consumer") |
                    .allocatedResourcesStatus[]?.resources[]?; .resourceID == $device and .health == $health)' >/dev/null; then
            printf '%s reported %s for %s\n' "$health_service" "$expected" "$device_id"
            return 0
        fi
        sleep 2
    done
    printf 'kubelet did not report %s for %s\n' "$expected" "$device_id" >&2
    return 1
}

wait_health Healthy
k -n "$NAMESPACE" logs "$driver_pod" --tail=100 | grep -F 'kubelet opened resource health watch'
k -n "$NAMESPACE" logs "$driver_pod" --tail=100 | grep -F 'serving DRA resource health watch' | grep -F "$health_service"
annotation_owned=1
for health in Unhealthy Unknown Healthy; do
    k -n "$NAMESPACE" annotate "$driver_pod" --overwrite "$ANNOTATION=$device=$health" >/dev/null
    wait_health "$health"
done
k -n "$NAMESPACE" get "$driver_pod" -o json |
    "$JQ" -e --arg uid "$driver_uid" --argjson restarts "$restarts" '
        .metadata.uid == $uid and any(.status.containerStatuses[];
            .name == "dra-driver" and .restartCount == $restarts)' >/dev/null
printf 'kubelet %s health transitions passed without a driver restart\n' "$health_service"
