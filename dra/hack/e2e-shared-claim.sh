#!/usr/bin/env bash
# Exercise a standalone claim whose two consumers leave at different times.
set -euo pipefail
KUBECTL=${KUBECTL:-kubectl}
KUBE_CONTEXT=${KUBE_CONTEXT:?select a native validation context}
JQ=${JQ:-jq}
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
NAMESPACE=k8s-device-plugin-dra-example
NAME=dra-example-shared-claim
FIXTURE=$SCRIPT_DIR/e2e-shared-claim.yaml
k() { "$KUBECTL" --context "$KUBE_CONTEXT" --request-timeout=15s "$@"; }

existing=$(k get -f "$FIXTURE" --ignore-not-found -o name)
test -z "$existing"
trap 'k delete --ignore-not-found -f "$FIXTURE" --timeout=180s >/dev/null' EXIT
k apply -f "$FIXTURE"

for pod in "$NAME-a" "$NAME-b"; do
    k -n "$NAMESPACE" wait --for=condition=Ready "pod/$pod" --timeout=180s
    k -n "$NAMESPACE" logs "pod/$pod" | grep -Fx 'DRA_E2E_DEVICE=widget-0'
done

first=$(k -n "$NAMESPACE" get "pod/$NAME-a" -o json)
second=$(k -n "$NAMESPACE" get "pod/$NAME-b" -o json)
first_uid=$("$JQ" -er '.metadata.uid' <<< "$first")
second_uid=$("$JQ" -er '.metadata.uid' <<< "$second")
node=$("$JQ" -er '.spec.nodeName' <<< "$second")
test "$("$JQ" -er '.spec.nodeName' <<< "$first")" = "$node"
claim_uid=$(k -n "$NAMESPACE" get "resourceclaim/$NAME" -o json | "$JQ" -er '.metadata.uid')
driver_pod=pod/$(k -n "$NAMESPACE" get pods -l app=k8s-device-plugin-dra-example --field-selector "spec.nodeName=$node" -o json |
    "$JQ" -er 'if (.items | length) == 1 then .items[0].metadata.name else error("expected one driver Pod on the consumer node") end')

wait_reservations() {
    local expected=$1 attempt
    for attempt in {1..90}; do
        if k -n "$NAMESPACE" get "resourceclaim/$NAME" -o json |
            "$JQ" -e --arg uid "$claim_uid" --argjson reserved "$expected" '
                .metadata.uid == $uid and
                ([.status.reservedFor[]?.uid] | sort) == ($reserved | sort) and
                any(.status.allocation.devices.results[]?; .driver == "dra.example.com" and .device == "widget-0")' >/dev/null; then
            return 0
        fi
        sleep 2
    done
    printf 'claim %s did not reach the expected Pod reservations\n' "$claim_uid" >&2
    return 1
}

wait_reservations "$("$JQ" -nc --arg a "$first_uid" --arg b "$second_uid" '[$a,$b]')"
k -n "$NAMESPACE" delete "pod/$NAME-a" --wait=true --timeout=180s
wait_reservations "$("$JQ" -nc --arg b "$second_uid" '[$b]')"
# Allow kubelet to process the first Pod's deletion while the other still runs.
for attempt in {1..5}; do
    logs=$(k -n "$NAMESPACE" logs "$driver_pod")
    if grep -F 'unpreparing DRA claim' <<< "$logs" | grep -F "$claim_uid" >/dev/null; then
        printf 'claim %s was unprepared while its second consumer remained\n' "$claim_uid" >&2
        exit 1
    fi
    sleep 2
done
k -n "$NAMESPACE" exec "pod/$NAME-b" -- sh -ec 'test "$DRA_E2E_DEVICE" = "widget-0"'

k -n "$NAMESPACE" delete "pod/$NAME-b" --wait=true --timeout=180s
for attempt in {1..90}; do
    logs=$(k -n "$NAMESPACE" logs "$driver_pod")
    if grep -F 'unpreparing DRA claim' <<< "$logs" | grep -F "$claim_uid"; then
        printf 'standalone shared claim remained prepared until the final consumer exited\n'
        exit 0
    fi
    sleep 2
done
printf 'kubelet did not unprepare claim %s after its final consumer exited\n' "$claim_uid" >&2
exit 1
