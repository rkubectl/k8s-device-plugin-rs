#!/usr/bin/env bash
# Install the opt-in policy and exercise admissions against the deployed widget driver.
set -euo pipefail
KUBECTL=${KUBECTL:-kubectl}
KUBE_CONTEXT=${KUBE_CONTEXT:?select a native validation context}
JQ=${JQ:-jq}
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
NAMESPACE=k8s-device-plugin-dra-example
USER_NAME="system:serviceaccount:$NAMESPACE:k8s-device-plugin-dra-example"
POLICY=$SCRIPT_DIR/../k8s/resource-slice-policy.yaml
PROBE=dra-example-resource-slice-policy-probe
probe_created=0
k() { "$KUBECTL" --context "$KUBE_CONTEXT" --request-timeout=15s "$@"; }

existing_policy=$(k get -f "$POLICY" --ignore-not-found -o name)
existing_probe=$(k get "resourceslice/$PROBE" --ignore-not-found -o name)
test -z "$existing_policy$existing_probe"
driver=$(k -n "$NAMESPACE" get pods -l app=k8s-device-plugin-dra-example -o json |
    "$JQ" -ec 'if (.items | length) == 1 then .items[0] else error("expected a single fixture driver Pod") end')
pod_uid=$("$JQ" -er '.metadata.uid' <<< "$driver")
node=$("$JQ" -er '.spec.nodeName' <<< "$driver")
node_uid=$(k get "node/$node" -o jsonpath='{.metadata.uid}')
source_slice=$(k get resourceslices --field-selector "spec.driver=dra.example.com,spec.nodeName=$node" -o json |
    "$JQ" -ec 'if (.items | length) == 1 then .items[0] else error("expected a single fixture ResourceSlice") end')
slice_name=$("$JQ" -er '.metadata.name' <<< "$source_slice")
probe=$("$JQ" -c --arg name "$PROBE" '.metadata |= {name:$name,ownerReferences}' <<< "$source_slice")

as_driver_on_node() {
    k --as="$USER_NAME" --as-user-extra="authentication.kubernetes.io/pod-uid=$pod_uid" \
        --as-user-extra="authentication.kubernetes.io/node-name=$node" \
        --as-user-extra="authentication.kubernetes.io/node-uid=$node_uid" "$@"
}

expect_denied() {
    local message=$1 output
    shift
    if output=$("$@" 2>&1); then
        printf 'expected admission to deny %s\n' "$*" >&2
        return 1
    fi
    if ! grep -Fq "$message" <<< "$output"; then
        printf 'expected admission message %s, got:\n%s\n' "$message" "$output" >&2
        return 1
    fi
}

cleanup() {
    local result=$? cleanup_result=0
    trap - EXIT
    set +e
    if ((probe_created)); then
        k delete "resourceslice/$PROBE" --ignore-not-found >/dev/null || cleanup_result=$?
    fi
    k delete -f "$POLICY" --ignore-not-found >/dev/null || cleanup_result=$?
    if ((result == 0)); then result=$cleanup_result; fi
    exit "$result"
}
trap cleanup EXIT
k apply -f "$POLICY"

# Admission registration is asynchronous. Confirm the binding is effective
# before relying on either the positive or negative dry-run cases.
enforced=0
for attempt in {1..30}; do
    if expect_denied 'ResourceSlice writes require pod-bound node identity' \
        k --as="$USER_NAME" create --dry-run=server -f - <<< "$probe" 2>/dev/null; then
        enforced=1
        break
    fi
    sleep 1
done
if ((enforced == 0)); then
    expect_denied 'ResourceSlice writes require pod-bound node identity' \
        k --as="$USER_NAME" create --dry-run=server -f - <<< "$probe"
fi

as_driver_on_node create --dry-run=server -f - <<< "$probe"
as_driver_on_node label "resourceslice/$slice_name" dra.example.com/policy-probe=accepted --dry-run=server
as_driver_on_node delete "resourceslice/$slice_name" --dry-run=server
"$JQ" -c '.spec.nodeName = "other-node.invalid"' <<< "$probe" |
    expect_denied "ResourceSlice must belong to the service account's node" as_driver_on_node create --dry-run=server -f -
"$JQ" -c '.metadata.ownerReferences[0].uid = "11111111-1111-4111-8111-111111111111"' <<< "$probe" |
    expect_denied 'ResourceSlice must have the authenticated Node as controller owner' as_driver_on_node create --dry-run=server -f -
foreign=$("$JQ" -c '.spec.driver = "other-driver.invalid" | del(.spec.devices)' <<< "$probe")
expect_denied 'ResourceSlice must name the permitted driver' as_driver_on_node create --dry-run=server -f - <<< "$foreign"
k create -f - <<< "$foreign"
probe_created=1
expect_denied 'ResourceSlice must name the permitted driver' as_driver_on_node delete "resourceslice/$PROBE" --dry-run=server
printf 'ResourceSlice admission scoped writes and deletes to the authenticated node and driver\n'
