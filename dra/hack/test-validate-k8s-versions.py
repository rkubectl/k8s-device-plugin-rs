#!/usr/bin/env python3
"""Exercise the matrix's orchestration and recovery without touching a VM."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


# Stateful command doubles reject concurrent profiles and raw starts. The real
# matrix and jq run unchanged; fake smoke scripts stand in for cluster workloads.
FAKE_COMMAND = r'''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

root = Path(os.environ['MATRIX_TEST_ROOT'])
state = json.loads((root / 'state.json').read_text())
args = sys.argv[1:]
kind = Path(sys.argv[0]).name
with (root / 'calls.jsonl').open('a') as log:
    log.write(json.dumps([kind, *args, *([os.environ.get('KUBE_CONTEXT')] if kind.startswith('e2e-') else [])]) + '\n')

def save():
    (root / 'state.json').write_text(json.dumps(state))

def fail(code):
    save()
    sys.exit(code)

if kind == 'container':
    if args == ['k8s-versioned', 'list', '--format', 'json']:
        state['lists'] = state.get('lists', 0) + 1
        if state.get('fail_list_after') == state['lists']:
            fail(23)
        save()
        print(json.dumps([{'id': name, 'status': {'state': status},
            'configuration': {'rosetta': state.get('rosetta', False),
                              'platform': {'architecture': state.get('arch', 'arm64')}}}
            for name, status in state['clusters'].items()]))
    elif args[:3] == ['k8s-versioned', 'stop', '--name'] and len(args) == 4:
        if args[3] == state.get('fail_stop'):
            fail(24)
        state['clusters'][args[3]] = 'stopped'
        save()
    elif args[:2] == ['k8s-versioned', 'start']:
        name = args[3]
        starts = state.setdefault('starts', {})
        starts[name] = starts.get(name, 0) + 1
        if name == state.get('fail_start') and starts[name] == state.get('fail_start_n', 1):
            fail(25)
        if any(status == 'running' for other, status in state['clusters'].items() if other != name):
            fail(99)
        state['clusters'][name] = 'running'
        save()
    elif args[:2] != ['k8s-versioned', 'load-image'] and args[0] != 'build':
        fail(98)
elif kind == 'kubectl':
    name = args[1]
    if args[2] == 'version':
        print(json.dumps({'serverVersion': {'gitVersion': state.get('version_override',
            'v1.37.0' if name.endswith('-137') else 'v1.36.4')}}))
    elif 'logs' in args and state.get('fail_logs'):
        fail(26)
else:
    if kind == state.get('fail_smoke'):
        fail(27)
'''


class MatrixTests(unittest.TestCase):
    def run_matrix(self, overrides=None, env_overrides=None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = {'clusters': {'dra-validation-1364': 'stopped', 'dra-validation-137': 'stopped'}}
            state.update(overrides or {})
            (root / 'state.json').write_text(json.dumps(state))
            script = root / 'validate-k8s-versions.sh'
            shutil.copyfile(Path(__file__).with_name(script.name), script)
            for name in ['container', 'kubectl', 'e2e-smoke.sh', 'e2e-first-available.sh', 'e2e-shared-claim.sh', 'e2e-resource-health.sh', 'e2e-extended-resource.sh', 'e2e-taints.sh', 'e2e-binding.sh', 'e2e-workload.sh', 'e2e-pool-status.sh', 'e2e-metadata.sh', 'e2e-shared-counters.sh']:
                path = root / name
                path.write_text(FAKE_COMMAND)
                path.chmod(0o755)
            env = dict(os.environ, MATRIX_TEST_ROOT=tmp, CONTAINER=str(root / 'container'),
                       KUBECTL=str(root / 'kubectl'), JQ=shutil.which('jq'),
                       DRA_E2E_SKIP_BUILD='1', DRA_E2E_TAINTS='0', DRA_E2E_BINDING='0', DRA_E2E_WORKLOAD='0', DRA_E2E_POOL_STATUS='0', DRA_E2E_METADATA='0', DRA_E2E_METADATA_SHARED='0', DRA_E2E_SHARED_COUNTERS='0',
                       DRA_E2E_IMAGE='docker.io/library/k8s-device-plugin-dra-example:latest',
                       DRA_E2E_V136_CLUSTER='',
                       DRA_E2E_V137_CLUSTER='')
            env.update(env_overrides or {})
            result = subprocess.run(['bash', str(script)], env=env, capture_output=True, text=True)
            calls_file = root / 'calls.jsonl'
            calls = [json.loads(line) for line in calls_file.read_text().splitlines()] if calls_file.exists() else []
            state = json.loads((root / 'state.json').read_text())
            return result, calls, state

    def assert_baseline(self, state):
        self.assertEqual(state['clusters'], {'dra-validation-1364': 'stopped', 'dra-validation-137': 'stopped'})

    def test_success_is_serial_and_uses_guarded_restore(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_SKIP_BUILD': '0'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_baseline(state)
        self.assertIn(['container', 'build', '--platform', 'linux/arm64', '-f', 'dra/Dockerfile',
                       '-t', 'docker.io/library/k8s-device-plugin-dra-example:latest', '.'], calls)
        self.assertEqual([c for c in calls if c[:3] == ['container', 'k8s-versioned', 'load-image']], [
            ['container', 'k8s-versioned', 'load-image', '--name', name,
             'docker.io/library/k8s-device-plugin-dra-example:latest']
            for name in ['dra-validation-1364', 'dra-validation-137']])
        self.assertEqual([c for c in calls if c[:3] == ['container', 'k8s-versioned', 'start']], [
            ['container', 'k8s-versioned', 'start', '--name', 'dra-validation-1364'],
            ['container', 'k8s-versioned', 'start', '--name', 'dra-validation-137']])
        self.assertEqual([c for c in calls if c[0] == 'e2e-smoke.sh'], [
            ['e2e-smoke.sh', 'dra-validation-1364'], ['e2e-smoke.sh', 'dra-validation-137']])
        self.assertEqual(sum(c[0] == 'e2e-extended-resource.sh' for c in calls), 1)
        self.assertFalse(any(c[0] == 'e2e-taints.sh' for c in calls))
        self.assertFalse(any(c[0] == 'e2e-binding.sh' for c in calls))
        for name in state['clusters']:
            logs = next(i for i, c in enumerate(calls) if c[:3] == ['kubectl', '--context', name] and 'logs' in c)
            stop = calls.index(['container', 'k8s-versioned', 'stop', '--name', name])
            self.assertLess(logs, stop)

    def test_first_available_and_shared_claim_run_on_both_profiles(self):
        image = 'docker.io/library/k8s-device-plugin-dra-example:review3'
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_IMAGE': image})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([c for c in calls if c[0] == 'e2e-first-available.sh'], [
            ['e2e-first-available.sh', 'dra-validation-1364'], ['e2e-first-available.sh', 'dra-validation-137']])
        self.assertEqual([c for c in calls if c[0] == 'e2e-shared-claim.sh'], [
            ['e2e-shared-claim.sh', 'dra-validation-1364'], ['e2e-shared-claim.sh', 'dra-validation-137']])
        self.assertEqual(sum('dra-driver=' + image in c for c in calls), 2)
        self.assert_baseline(state)

    def test_health_watch_failure_restores_baseline(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-resource-health.sh'},
                                              {'DRA_E2E_RESOURCE_HEALTH': '1'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_shared_counters_use_both_profiles_and_restore_on_failure(self):
        for failure in [None, 'e2e-shared-counters.sh']:
            result, calls, state = self.run_matrix({'fail_smoke': failure},
                                                  {'DRA_E2E_SHARED_COUNTERS': '1'})
            self.assertEqual(result.returncode, 27 if failure else 0, result.stderr)
            expected = ['dra-validation-1364'] if failure else ['dra-validation-1364', 'dra-validation-137']
            self.assertEqual([c for c in calls if c[0] == 'e2e-shared-counters.sh'],
                             [['e2e-shared-counters.sh', name] for name in expected])
            self.assert_baseline(state)

    def test_health_build_and_both_profile_watches(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_RESOURCE_HEALTH': '1', 'DRA_E2E_SKIP_BUILD': '0'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(any(c[:2] == ['container', 'build'] and '-f' in c and 'dra/Dockerfile' in c for c in calls))
        self.assertEqual([c for c in calls if c[0] == 'e2e-resource-health.sh'], [
            ['e2e-resource-health.sh', 'dra-validation-1364'], ['e2e-resource-health.sh', 'dra-validation-137']])
        self.assert_baseline(state)

    def test_running_profile_still_gets_guarded_repair(self):
        result, calls, state = self.run_matrix({'clusters': {
            'dra-validation-1364': 'running', 'dra-validation-137': 'stopped'}})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(state['starts']['dra-validation-1364'], 2)
        self.assertEqual(state['clusters'], {'dra-validation-1364': 'running', 'dra-validation-137': 'stopped'})

    def test_initial_v137_running_is_restored(self):
        result, calls, state = self.run_matrix({'clusters': {
            'dra-validation-1364': 'stopped', 'dra-validation-137': 'running'}})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(state['clusters'], {'dra-validation-1364': 'stopped', 'dra-validation-137': 'running'})

    def test_opt_in_taints_use_both_profile_contexts(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_TAINTS': '1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([c for c in calls if c[0] == 'e2e-taints.sh'], [
            ['e2e-taints.sh', 'dra-validation-1364'], ['e2e-taints.sh', 'dra-validation-137']])
        self.assert_baseline(state)

    def test_opt_in_taint_failure_restores_baseline(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-taints.sh'},
                                              {'DRA_E2E_TAINTS': '1'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_opt_in_binding_uses_both_profiles(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_BINDING': '1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([c for c in calls if c[0] == 'e2e-binding.sh'], [
            ['e2e-binding.sh', 'dra-validation-1364'], ['e2e-binding.sh', 'dra-validation-137']])
        self.assert_baseline(state)

    def test_binding_failure_restores_baseline(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-binding.sh'},
                                              {'DRA_E2E_BINDING': '1'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_workload_uses_only_v137(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_WORKLOAD': '1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([c for c in calls if c[0] == 'e2e-workload.sh'], [
            ['e2e-workload.sh', 'dra-validation-137']])
        self.assert_baseline(state)

    def test_workload_failure_restores_baseline(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-workload.sh'},
                                              {'DRA_E2E_WORKLOAD': '1'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_pool_status_uses_only_v137(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_POOL_STATUS': '1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([c for c in calls if c[0] == 'e2e-pool-status.sh'], [
            ['e2e-pool-status.sh', 'dra-validation-137']])
        self.assert_baseline(state)

    def test_pool_status_failure_restores_baseline(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-pool-status.sh'},
                                              {'DRA_E2E_POOL_STATUS': '1'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_metadata_uses_both_profiles(self):
        result, calls, state = self.run_matrix(env_overrides={'DRA_E2E_METADATA': '1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([c for c in calls if c[0] == 'e2e-metadata.sh'], [
            ['e2e-metadata.sh', 'dra-validation-1364'], ['e2e-metadata.sh', 'dra-validation-137']])
        self.assert_baseline(state)

    def test_metadata_failure_restores_baseline(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-metadata.sh'},
                                              {'DRA_E2E_METADATA': '1'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_workload_fixture_matches_group_and_pod_claim_references(self):
        items = json.loads(Path(__file__).with_name('e2e-workload.json').read_text())['items']
        group = next(x for x in items if x['kind'] == 'PodGroup')
        workload = next(x for x in items if x['kind'] == 'Workload')
        template = next(x for x in items if x['kind'] == 'ResourceClaimTemplate')
        pods = [x for x in items if x['kind'] == 'Pod']
        self.assertEqual(len(pods), 2)
        group_claims = group['spec']['resourceClaims']
        self.assertEqual(group_claims[0]['resourceClaimTemplateName'], template['metadata']['name'])
        self.assertEqual(group['spec']['schedulingPolicy'], {'basic': {}})
        for pod in pods:
            self.assertEqual(pod['spec']['resourceClaims'], group_claims)
            self.assertEqual(pod['spec']['schedulingGroup']['podGroupName'], group['metadata']['name'])
        group_template = workload['spec']['podGroupTemplates'][0]
        self.assertEqual(group_template['resourceClaims'], group_claims)
        self.assertEqual(group['spec']['workloadRef'], {
            'workloadName': workload['metadata']['name'], 'templateName': group_template['name']})

    def test_start_failure_preserved_and_baseline_restored(self):
        result, calls, state = self.run_matrix({'fail_start': 'dra-validation-137'})
        self.assertEqual(result.returncode, 25, result.stderr)
        self.assert_baseline(state)

    def test_smoke_failure_collects_logs_and_restores(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-extended-resource.sh'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)
        self.assertTrue(any(c[:3] == ['kubectl', '--context', 'dra-validation-137'] and 'logs' in c for c in calls))

    def test_failed_restoration_makes_success_nonzero(self):
        result, calls, state = self.run_matrix({'fail_start': 'dra-validation-1364', 'fail_start_n': 2,
            'clusters': {'dra-validation-1364': 'running', 'dra-validation-137': 'stopped'}})
        self.assertEqual(result.returncode, 25, result.stderr)
        self.assertIn('failed to restore', result.stderr)

    def test_cleanup_failure_preserves_original_failure(self):
        result, calls, state = self.run_matrix({'fail_smoke': 'e2e-extended-resource.sh',
                                               'fail_start': 'dra-validation-1364', 'fail_start_n': 2,
                                               'clusters': {'dra-validation-1364': 'running', 'dra-validation-137': 'stopped'}})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assertIn('failed to restore', result.stderr)

    def test_failed_stop_prevents_baseline_start(self):
        result, calls, state = self.run_matrix({'fail_stop': 'dra-validation-137'})
        self.assertEqual(result.returncode, 24, result.stderr)
        self.assertEqual(state['starts']['dra-validation-1364'], 1)
        self.assertEqual(state['clusters']['dra-validation-137'], 'running')

    def test_status_query_failure_is_not_treated_as_stopped(self):
        result, calls, state = self.run_matrix({'fail_list_after': 3})
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertFalse(any(c[0] == 'e2e-smoke.sh' for c in calls))
        self.assert_baseline(state)

    def test_failed_cleanup_status_query_prevents_baseline_start(self):
        result, calls, state = self.run_matrix({'fail_list_after': 11})
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(state['starts']['dra-validation-1364'], 1)
        self.assertIn('failed to restore', result.stderr)

    def test_unavailable_logs_do_not_hide_smoke_result(self):
        result, calls, state = self.run_matrix({'fail_logs': True, 'fail_smoke': 'e2e-smoke.sh'})
        self.assertEqual(result.returncode, 27, result.stderr)
        self.assert_baseline(state)

    def test_wrong_server_version_fails_and_reports_restore_failure(self):
        result, calls, state = self.run_matrix({'version_override': 'v1.35.0',
            'clusters': {'dra-validation-1364': 'running', 'dra-validation-137': 'stopped'}})
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('failed to restore', result.stderr)
        self.assertFalse(any(c[0] == 'e2e-smoke.sh' for c in calls))

    def test_binding_manifest_discovery_fails_before_cluster_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cargo = root / 'cargo'
            cargo.write_text('#!/bin/sh\nexit 17\n')
            cargo.chmod(0o755)
            kubectl = root / 'kubectl'
            marker = root / 'unexpected-kubectl'
            kubectl.write_text('#!/bin/sh\ntouch "$BINDING_TEST_MARKER"\nexit 99\n')
            kubectl.chmod(0o755)
            env = dict(os.environ, CARGO=str(cargo), KUBECTL=str(kubectl),
                       JQ=shutil.which('jq'), BINDING_TEST_MARKER=str(marker))
            script = Path(__file__).resolve().with_name('e2e-binding.sh')
            result = subprocess.run(['bash', str(script)], cwd=root, env=env,
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 17, result.stderr)
            self.assertFalse(marker.exists())

    def test_taint_fixture_transform_accepts_object_streams_and_lists(self):
        objects = [
            {'kind': 'DeviceClass', 'spec': {'selectors': ['keep']}},
            {'kind': 'ResourceClaim', 'spec': {'devices': {'requests': [{'exactly': {
                'deviceClassName': 'test-class', 'tolerations': [{'key': 'test'}]}}]}}},
            {'kind': 'Pod', 'spec': {'tolerations': [{'key': 'node-taint'}]}},
        ]
        transform = Path(__file__).with_name('without-device-tolerations.jq')
        for data in [json.dumps({'kind': 'List', 'items': objects}),
                     '\n'.join(json.dumps(obj) for obj in objects)]:
            with self.subTest(data=data):
                result = subprocess.run(['jq', '-se', '-f', str(transform)],
                                        input=data, text=True, capture_output=True, check=True)
                actual = json.loads(result.stdout)
                self.assertEqual(actual['kind'], 'List')
                self.assertEqual(actual['items'][0], objects[0])
                self.assertEqual(actual['items'][2], objects[2])
                self.assertEqual(actual['items'][1]['spec']['devices']['requests'][0]['exactly'],
                                 {'deviceClassName': 'test-class'})

    def test_preflight_failure_never_starts_or_stops(self):
        for overrides, env in [({'rosetta': True}, {}), ({'arch': 'amd64'}, {}),
                               ({}, {'DRA_E2E_V137_CLUSTER': 'dra-validation-1364'}),
                               ({}, {'KUBECTL': '/nonexistent/kubectl'})]:
            with self.subTest(overrides=overrides, env=env):
                result, calls, state = self.run_matrix(overrides, env)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(any(c[0] == 'container' and c[1:3] != ['k8s-versioned', 'list'] for c in calls))


if __name__ == '__main__':
    if not shutil.which('jq'):
        raise SystemExit('jq is required to test the matrix')
    unittest.main()
