"""Run with the local Encore checkout. No cluster, registry, broker or storage calls."""
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]
DRIVERS = {'spark-nov-full': 'spark-decision', 'delta': 'delta-loader'}
APPS = {'redis-consumer': 'redis-consumer', **DRIVERS}


def render(root, name):
    directory = release.GITOPS_PATHS.get(name, name)
    raw = subprocess.check_output(['kubectl', 'kustomize', str(root/'apps'/directory)])
    return {d['metadata']['name']: d for d in yaml.safe_load_all(raw) if d['kind'] == 'Deployment'}


def pod(obj):
    return obj['spec']['template']['spec']


class StreamMigration(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(patch.object(os, 'environ', dict(os.environ, CD_GITOPS_ENABLED='true')))
        for app in APPS:
            directory = release.GITOPS_PATHS.get(app, app)
            shutil.copytree(ROOT/'apps'/directory, self.root/'apps'/directory)
        result = receipt('redis-consumer', 'spark', 'spark-decision', feedback=True)
        result['gitops_revision'] = 'b' * 40
        plan = release.preview(release.build_plan(result, streams=True, feedback=False,
                                                  profile='spark-nov-full'))
        self.assertEqual(plan['applications']['feedback-bronze-1216']['action'], 'guarded')
        self.assertEqual(plan['applications']['spark']['action'], 'inactive-profile')
        self.apps = {a: plan['applications'][a] for a in APPS}

    def test_initial_bindings(self):
        redis = render(self.root, 'redis-consumer')
        consumer = pod(redis['redis-consumer'])
        watcher = pod(redis['redis-recovery-watcher'])
        driver = pod(render(self.root, 'delta')['delta-loader'])
        self.assertEqual(consumer['containers'][0]['image'], watcher['containers'][0]['image'])
        self.assertEqual(redis['redis-recovery-watcher']['spec']['replicas'], 1)
        for spec, role, modules in (
            (consumer, 'data06', {'redis_kafka.py'}),
            (driver, 'spark-stream', {'refined.py', 'delta_memory.py', 'feature_history.py'}),
        ):
            c, = spec['containers']
            self.assertRegex(c['image'], '^seonghyeonjo2/final-project:' + role + '-sha-[0-9a-f]{7}@sha256:[a-f0-9]{64}$')
            env = {v['name']: v for v in c['env']}
            for key in ('RUN_ID', 'ACTION_TOPIC', 'REFINED_TOPIC', 'DATA06_STARTING_OFFSETS_JSON'):
                self.assertEqual(env[key]['valueFrom']['configMapKeyRef'],
                                 {'name': 'nov-full-20261212-run', 'key': key})
            if role == 'spark-stream':
                self.assertEqual(env['DELTA_IMAGE']['value'], c['image'])
                self.assertEqual(env['DATA06_CHECKPOINT_ROOT']['valueFrom']['configMapKeyRef'],
                                 {'name': 'delta-storage', 'key': 'DATA06_CHECKPOINT_ROOT'})
            mounted = [m for m in c['volumeMounts'] if m['mountPath'].endswith('.py')]
            self.assertEqual({m['subPath'] for m in mounted}, modules)
            self.assertTrue(all(m['readOnly'] and m['mountPath'] == '/opt/data06/' + m['subPath']
                                for m in mounted))

    def test_redis_prediction_args_match_worker(self):
        consumer, = pod(render(self.root, 'redis-consumer')['redis-consumer'])['containers']
        worker, = pod(render(ROOT, 'conversion-request-worker')['conversion-request-worker'])['containers']
        topic, = [v['value'] for v in worker['env'] if v['name'] == 'CONVERSION_WORKER_TOPIC']
        self.assertEqual(topic, 'rec_conversion_request')
        args = consumer['args']
        for flag, value in (
            ('--prediction-topic', topic),
            ('--prediction-input-calculator', 'libs.features.redis_purchase_inputs:calculate'),
            ('--prediction-input-version', 'sequence-input-v1'),
        ):
            self.assertEqual(args.count(flag), 1, flag)
            self.assertEqual(args[args.index(flag) + 1], value, flag)
        self.assertEqual(args.count('--benchmark-progress'), 1)

    def test_redis_metrics_init(self):
        spec = pod(render(self.root, 'redis-consumer')['redis-consumer'])
        consumer, = spec['containers']
        port, = [p for p in consumer['ports'] if p['name'] == 'apply-metrics']
        self.assertEqual(port['containerPort'], 9110)
        self.assertEqual(port.get('protocol', 'TCP'), 'TCP')
        self.assertEqual(consumer['readinessProbe']['httpGet'], {'path': '/metrics', 'port': 9110})
        init, = spec['initContainers']
        self.assertEqual(init['name'], 'provide-prometheus-client')
        self.assertIs(init['securityContext']['allowPrivilegeEscalation'], False)
        self.assertEqual(init['command'][:3], ['python', '-B', '-c'])
        self.assertIn('copytree', init['command'][3])
        self.assertIn('/shared/prometheus_client', init['command'][3])
        self.assertEqual(init['volumeMounts'], [{'name': 'metrics-library', 'mountPath': '/shared'}])
        volume, = [v for v in spec['volumes'] if v['name'] == 'metrics-library']
        self.assertIn('emptyDir', volume)
        mount, = [m for m in consumer['volumeMounts'] if m['name'] == 'metrics-library']
        self.assertEqual(mount['mountPath'], '/opt/data06/prometheus_client')
        self.assertEqual(mount['subPath'], 'prometheus_client')
        self.assertIs(mount['readOnly'], True)

    def test_worker_placement_and_termination(self):
        for app in ('cart-worker', 'conversion-request-worker'):
            spec = render(ROOT, app)[app]['spec']
            worker_drain.check_spec(spec)
            template = spec['template']['spec']
            self.assertEqual(template['terminationGracePeriodSeconds'], 90, app)
            if app == 'cart-worker':
                affinity = template.get('affinity', {}).get('nodeAffinity', {})
                required = affinity.get('requiredDuringSchedulingIgnoredDuringExecution', {})
                terms = required.get('nodeSelectorTerms', [])
                self.assertTrue(terms, 'cart-worker must exclude k8s-02')
                # Terms are ORed. Every alternative must exclude this host.
                for term in terms:
                    self.assertIn({'key': 'kubernetes.io/hostname', 'operator': 'NotIn',
                                   'values': ['k8s-02']}, term['matchExpressions'])

    def test_stopped_drivers_block_release(self):
        for app, name in DRIVERS.items():
            with self.subTest(app=app):
                doc = render(self.root, app)[name]
                self.assertEqual(doc['spec']['replicas'], 0)
                self.assertEqual(doc['spec']['strategy']['type'], 'Recreate')
                current = deepcopy(doc)
                current['status'] = {'replicas': 0}
                self.assertFalse(guard.stable(app, current))
                issues = gitops_cutover.compare(app, {'kind': 'List', 'items': [current]}, [doc])
                self.assertIn(name + '.replicas', issues)
                state = {'run': 'test', 'positions': {'0': 31}, 'identity': ['uri', 'query']}
                with self.assertRaisesRegex(ValueError, 'unexpected Recreate topology'):
                    guard.check(app, doc, current, {}, [], state, 'test',
                                pod(doc)['containers'][0]['image'], 'before')

    def test_only_images_change(self):
        before = {app: render(self.root, app) for app in APPS}
        files = gitops_main.update(self.root, self.apps)
        self.assertEqual(set(files), {'apps/redis-consumer/deployment.yaml',
                                     'apps/redis-consumer/recovery-watcher.yaml',
                                     'apps/spark/decision.yaml',
                                     'apps/delta/deployment.yaml'})
        for app, docs in before.items():
            image = self.apps[app]['images'][app]
            for doc in docs.values():
                container, = pod(doc)['containers']
                container['image'] = image
                if app in DRIVERS:
                    self.assertEqual(doc['spec']['replicas'], 0)
                    key = 'DELTA_IMAGE' if app == 'delta' else 'SPARK_IMAGE'
                    var, = [e for e in container['env'] if e['name'] == key]
                    var['value'] = image
            self.assertEqual(docs, render(self.root, app))

    def test_running_stream_guard(self):
        states = []
        for app, name in APPS.items():
            doc = render(self.root, app)[name]
            if app in DRIVERS:
                # Exercise the running path only in memory, never in the GitOps source.
                self.assertEqual(doc['spec']['replicas'], 0)
                doc['spec']['replicas'] = 1
            c, = pod(doc)['containers']
            n = 3 if app == 'redis-consumer' else 1
            self.assertEqual(doc['spec']['replicas'], n)
            doc['metadata']['generation'] = 2
            doc['status'] = dict(observedGeneration=2, replicas=n, updatedReplicas=n,
                                 readyReplicas=n, availableReplicas=n)
            maps = {'redis-consumer-run': {'data': {'RUN_ID': 'old'}}}
            for e in c['env']:
                ref = e.get('valueFrom', {}).get('configMapKeyRef')
                if ref:
                    maps.setdefault(ref['name'], {'data': {}})['data'][ref['key']] = ref['key']
            values = guard.resolved(c, maps)
            values = {k: v for k, v in values.items() if v is not None}
            with patch.object(probe, 'os', type('Env', (), {'environ': values})), patch.object(
                    probe, 'checkpoint', return_value={}), patch.object(
                    probe, 'kafka', return_value={}), patch('builtins.print') as out:
                probe.main(app)
            state = json.loads(out.call_args.args[0])
            state.update(positions={'0': 31}, group_verified=True,
                         identity=['RUN_ID-redis-group', 'REFINED_TOPIC'] if n == 3 else ['uri', 'query'])
            states.append(state)
            args = dict(app=app, desired=doc, live=deepcopy(doc), maps=maps, jobs=[],
                        probe=state, expected_run='RUN_ID', phase='before', image=c['image'])
            guard.check(**args)
            args.update(phase='after', before=deepcopy(state))
            guard.check(**args)
            with self.assertRaises(ValueError):
                guard.check(**dict(args, expected_run='other'))
            with self.assertRaises(ValueError):
                guard.check(**dict(args, probe=dict(state, positions={'0': 30})))
            if app == 'redis-consumer':
                stale = deepcopy(doc)
                flags = pod(stale)['containers'][0]['args']
                index = flags.index('--prediction-topic')
                del flags[index:index + 2]
                with self.assertRaisesRegex(ValueError, 'stream settings differ'):
                    guard.check(**dict(args, live=stale))
            if app == 'delta':
                with patch.dict(maps['delta-storage']['data'], DATA06_CHECKPOINT_ROOT='other'):
                    with self.assertRaises(ValueError):
                        guard.check(**args)
        for state in states[1:]:
            guard.same_input(states[0], state)


if __name__ == '__main__':
    root = Path(sys.argv.pop(1)).resolve()
    sys.path.insert(0, str(root/'infra/srcs/kubernetes/ci-cd/dispatcher/tests'))
    from test_release import receipt, release
    import gitops_cutover
    import gitops_main
    import stream_guard as guard
    import stream_probe as probe
    import worker_drain
    unittest.main()
