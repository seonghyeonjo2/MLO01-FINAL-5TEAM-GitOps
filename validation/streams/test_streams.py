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


def legacy(spec):
    return ':data06-sha-38d0e69@' in spec['containers'][0]['image']


class StreamMigration(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(patch.object(os, 'environ', dict(os.environ, CD_GITOPS_ENABLED='true')))
        for app in APPS:
            directory = release.GITOPS_PATHS.get(app, app)
            shutil.copytree(ROOT/'apps'/directory, self.root/'apps'/directory)
        result = receipt('redis-consumer', 'spark', 'spark-decision', feedback=True)
        result['gitops_revision'] = 'b' * 40
        persist_scope(self, result)
        plan = release.preview(release.build_plan(result, streams=True, feedback=False,
                                                  profile='spark-nov-full'))
        self.assertEqual(plan['applications']['feedback-bronze-1216']['action'], 'guarded')
        self.assertEqual(plan['applications']['spark']['action'], 'inactive-profile')
        self.apps = {a: plan['applications'][a] for a in APPS}

    def redis_inventory(self):
        rendered = render(self.root, 'redis-consumer')
        live = []
        for name, original in rendered.items():
            dep = deepcopy(original)
            dep['metadata'].update(generation=1, uid=name)
            count = dep['spec']['replicas']
            dep['status'] = dict(observedGeneration=1, readyReplicas=count, updatedReplicas=count,
                                 replicas=count, availableReplicas=count)
            owner = dict(kind='Deployment', uid=name, controller=True)
            rs = dict(kind='ReplicaSet', metadata=dict(name=name, uid='rs-'+name, ownerReferences=[owner]))
            live.extend([dep, rs])
            for i in range(count):
                uid = name + str(i)
                ref = dict(controller=True, kind='ReplicaSet', uid='rs-'+name)
                spec = deepcopy(pod(dep))
                state = dict(phase='Running', conditions=[dict(type='Ready', status='True')])
                for key, field in [('containers', 'containerStatuses'), ('initContainers', 'initContainerStatuses')]:
                    state[field] = [dict(name=c['name'], ready=True, imageID=c['image'], containerID=uid,
                                         state=dict(terminated=dict(exitCode=0))) for c in spec.get(key, [])]
                live.append(dict(kind='Pod', spec=spec, status=state,
                                 metadata=dict(name=uid, uid=uid, labels=dict(app=name), ownerReferences=[ref])))
        live.append(dict(kind='PersistentVolumeClaim', metadata=dict(name='delta-state', uid='original'),
                         status=dict(phase='Bound')))
        return live, list(rendered.values())

    def test_redis_first_adoption_counts_only_owned_pods(self):
        import redis_handover as check
        items, rendered = self.redis_inventory()
        if not legacy(pod(rendered[0])):
            self.skipTest('First adoption already complete')
        result = check.fleet(items, rendered)
        self.assertEqual(sorted(map(len, result.values())), [1, 3])
        old = dict(kind='Pod', metadata=dict(uid='evicted'), status=dict(phase='Failed', reason='Evicted'))
        self.assertEqual(check.fleet(items+[old], rendered), result)
        for obj in [p for p in items if p['kind'] == 'Pod']:
            with patch.dict(obj['metadata'], deletionTimestamp='now'), self.assertRaises(ValueError):
                check.fleet(items, rendered)
            with patch.dict(obj['metadata']['ownerReferences'][0], uid='other'), self.assertRaises(ValueError):
                check.fleet(items, rendered)
            with patch.dict(obj['status']['containerStatuses'][0], imageID='wrong'), self.assertRaises(ValueError):
                check.fleet(items, rendered)

    def test_redis_first_adoption_preserves_watcher_and_init(self):
        import redis_handover as check
        items, rendered = self.redis_inventory()
        fleet = {d['metadata']['name']: d for d in items if d['kind'] == 'Deployment'}
        consumer = fleet['redis-consumer']
        if not legacy(pod(consumer)):
            self.skipTest('First adoption already complete')
        watcher = fleet['redis-recovery-watcher']
        init = next(p for p in items if p['kind'] == 'Pod' and p['spec'].get('initContainers'))
        changes = [(consumer['spec'], 'strategy', {'type': 'RollingUpdate'}),
                   (pod(consumer)['containers'][0], 'readinessProbe', {}),
                   (pod(watcher)['containers'][0], 'securityContext', {}),
                   (pod(watcher)['containers'][0]['volumeMounts'][1], 'readOnly', False),
                   (init['status']['initContainerStatuses'][0]['state']['terminated'], 'exitCode', 1),
                   (init['spec']['containers'][0], 'volumeMounts', []),
                   (items[-1]['status'], 'phase', 'Lost')]
        for obj, key, value in changes:
            with self.subTest(field=key), patch.dict(obj, {key: value}), self.assertRaises(ValueError):
                check.fleet(items, rendered)

    def test_redis_candidate_rejects_watcher_code_shadowing(self):
        app = 'redis-consumer'
        path = self.root/'apps'/app/'recovery-watcher.yaml'
        doc = yaml.safe_load(path.read_bytes())
        pod(doc)['containers'][0]['volumeMounts'].append({
            'name': 'state', 'mountPath': '/opt/data06/redis_recovery_ready.py'})
        path.write_text(yaml.safe_dump(doc), encoding='utf8')
        with self.assertRaises(ValueError):
            gitops_main.update(self.root, {app: self.apps[app]})

    def test_redis_file_guard_before_promotion_after_and_after_rollback(self):
        import redis_handover as check
        from unittest.mock import Mock
        for promoted in (False, True):
            if promoted:
                gitops_main.update(self.root, {check.APP: self.apps[check.APP]})
            items, rendered = self.redis_inventory()
            by_name = {dep['metadata']['name']: dep for dep in rendered}
            native = not legacy(pod(by_name[check.APP]))
            expected = pod(by_name[check.APP])['containers'][0]['image'] if native else None

            def get(kind, name, *params):
                if kind == 'deployment':
                    return by_name[name]
                if kind == 'configmap':
                    return {'data': {}}
                self.assertEqual((kind, name), ('pods', '-l'))
                return {'items': [d for d in items if d['kind'] == 'Pod'
                                  and params[0] == 'app=' + d['metadata']['labels']['app']]}

            def read(client, name, deployment, container, mode, **opts):
                self.assertEqual((mode, opts['script']), ('files', 'stream_probe.py'))
                calls.append(opts['pod'])
                return check.expected_files(name, promoted=native)

            calls = []
            client = Mock(get=get)
            with patch.dict(os.environ, CD_REDIS_LEGACY_SHA256=check.code.LEGACY_DIGEST):
                check.running(client, read, expected)
                self.assertEqual(len(set(calls)), 4)
                bad = check.expected_files(check.WATCH, promoted=native)
                bad['partitioned_restart.py'] = '0' * 64
                with self.assertRaisesRegex(ValueError, 'execution code'):
                    check.running(client, lambda cd, name, *a, **kw: bad if name == check.WATCH else
                                  check.expected_files(name, promoted=native), expected)
                with patch.object(gitops_main.operator_cd, 'legacy_guard'), \
                        patch.object(gitops_main.policy_checks, 'probe', side_effect=read):
                    gitops_main.verify_recovered_stream(client, check.APP, self.root)
                    client.stream_proof.assert_called_once_with(check.APP, self.root)

    def test_initial_bindings(self):
        redis = render(self.root, 'redis-consumer')
        consumer = pod(redis['redis-consumer'])
        watcher = pod(redis['redis-recovery-watcher'])
        driver = pod(render(self.root, 'delta')['delta-loader'])
        self.assertEqual(consumer['containers'][0]['image'], watcher['containers'][0]['image'])
        self.assertEqual(redis['redis-recovery-watcher']['spec']['replicas'], 1)
        for spec, role, modules in (
            (consumer, 'data06', {'redis_kafka.py'} if legacy(consumer) else set()),
            (driver, 'spark-stream', {'refined.py', 'delta_memory.py', 'feature_history.py'}),
        ):
            c, = spec['containers']
            self.assertRegex(c['image'], '^seonghyeonjo2/final-project:' + role + '-sha-[0-9a-f]{7}@sha256:[a-f0-9]{64}$')
            env = {v['name']: v for v in c['env']}
            for key in ('RUN_ID', 'ACTION_TOPIC', 'REFINED_TOPIC', 'DATA06_STARTING_OFFSETS_JSON'):
                self.assertEqual(env[key]['valueFrom']['configMapKeyRef'],
                                 {'name': 'redis-consumer-run' if role == 'data06' else 'nov-full-20261212-run', 'key': key})
            if role == 'spark-stream':
                self.assertEqual(env['DELTA_IMAGE']['value'], c['image'])
                self.assertEqual(env['DATA06_CHECKPOINT_ROOT']['valueFrom']['configMapKeyRef'],
                                 {'name': 'delta-storage', 'key': 'DATA06_CHECKPOINT_ROOT'})
            mounted = [m for m in c['volumeMounts'] if m['mountPath'].endswith('.py')]
            self.assertEqual({m['subPath'] for m in mounted}, modules)
            self.assertTrue(all(m['readOnly'] and m['mountPath'] == '/opt/data06/' + m['subPath']
                                for m in mounted))

    def test_redis_startup_and_run_bindings(self):
        spec = pod(render(self.root, 'redis-consumer')['redis-consumer'])
        consumer, = spec['containers']
        self.assertEqual(consumer['command'], ['python3', '-u', '/opt/data06/stream.py'])
        self.assertEqual(consumer['args'], [
            '--stage', 'redis', '--continuous', '--redis-direct', '--redis-direct-offsets', 'kafka',
            '--kafka', '$(KAFKA_BOOTSTRAP_SERVERS)', '--run-id', '$(RUN_ID)',
            '--topic', '$(ACTION_TOPIC)', '--refined-topic', '$(REFINED_TOPIC)',
            '--prediction-topic', 'rec_conversion_request',
            '--prediction-input-calculator', 'libs.features.redis_purchase_inputs:calculate',
            '--prediction-input-version', 'sequence-input-v1', '--benchmark-progress',
        ])
        self.assertEqual(consumer['envFrom'], [{'configMapRef': {'name': 'redis-consumer-run'}}])
        env = {entry['name']: entry for entry in consumer['env']}
        self.assertEqual(len(env), len(consumer['env']))
        self.assertNotIn('DATA06_REDIS_GROUP_ID', env)
        for key in ('RUN_ID', 'ACTION_TOPIC', 'REFINED_TOPIC', 'DATA06_STARTING_OFFSETS_JSON',
                    'DATA06_REPLAY_SPEED', 'DATA06_DECISION_ID_RETENTION_SECONDS'):
            self.assertEqual(env[key]['valueFrom'], {
                'configMapKeyRef': {'name': 'redis-consumer-run', 'key': key}})
        self.assertEqual(list(env), [
            'KAFKA_BOOTSTRAP_SERVERS', 'DATA06_REDIS_URL', 'DATA06_INTEREST_STORAGE_FORMAT',
            'DATA06_USER_STATE_STORAGE_FORMAT', 'RUN_ID', 'ACTION_TOPIC', 'REFINED_TOPIC',
            'DATA06_REPLAY_SPEED', 'DATA06_DECISION_ID_RETENTION_SECONDS', 'DATA06_STARTING_OFFSETS_JSON',
        ])
        mounts = ['state', 'metrics-library'] + (['redis-users'] if legacy(spec) else [])
        self.assertEqual([entry['name'] for entry in consumer['volumeMounts']], mounts)
        self.assertEqual([entry['name'] for entry in spec['volumes']], mounts)

    def test_redis_prediction_args_match_worker(self):
        consumer, = pod(render(self.root, 'redis-consumer')['redis-consumer'])['containers']
        worker, = pod(render(ROOT, 'conversion-request-worker')['conversion-request-worker'])['containers']
        topic, = [v['value'] for v in worker['env'] if v['name'] == 'CONVERSION_WORKER_TOPIC']
        self.assertEqual(topic, 'rec_conversion_request')
        args = consumer['args']
        self.assertEqual(args[args.index('--prediction-topic') + 1], topic)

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
        self.assertEqual(init['command'], ['python', '-B', '-c', (
            'import shutil, prometheus_client, pathlib; '
            'shutil.copytree(pathlib.Path(prometheus_client.__file__).parent, '
            "'/shared/prometheus_client', dirs_exist_ok=True, ignore=shutil.ignore_patterns('__pycache__'))"
        )])
        for field in ('args', 'env', 'envFrom'):
            self.assertFalse(init.get(field), field)
        self.assertNotIn('volumeDevices', init)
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
                self.assertEqual(affinity['preferredDuringSchedulingIgnoredDuringExecution'], [{
                    'weight': 100, 'preference': {'matchExpressions': [
                        {'key': 'kubernetes.io/hostname', 'operator': 'In', 'values': ['k8s-03']},
                    ]},
                }])

    def test_worker_release_rejects_unsafe_termination(self):
        for app in ('cart-worker', 'conversion-request-worker'):
            spec = render(ROOT, app)[app]['spec']
            worker, = spec['template']['spec']['containers']
            self.assertEqual(worker['name'], worker_drain.WORKERS[app])
            expected = (['python', 'manage.py', 'run_cart_worker'] if app == 'cart-worker'
                        else ['python', '-u', '/app/conversion_request_worker.py'])
            self.assertEqual(worker['command'], expected)
            for change in ({'replicas': 2}, {'paused': True}, {'strategy': {'type': 'RollingUpdate'}}):
                with self.subTest(app=app, change=change), self.assertRaises(RuntimeError):
                    worker_drain.check_spec({**spec, **change})
            spec['template']['spec']['terminationGracePeriodSeconds'] = 30
            with patch.object(gitops_main.operator_cd, 'legacy_guard'), patch.object(
                    gitops_main.policy_checks, 'rendered', return_value=spec):
                with self.assertRaisesRegex(RuntimeError, 'unsafe worker grace period'):
                    gitops_main.capture_baseline(None, None, [app], 'fixture', {app})

    def test_worker_only_preview_preserves_siblings_and_runtime_inputs(self):
        names = ('frontend', 'cart-worker', 'conversion-request-worker')
        candidate = dict(receipt('frontend', 'conversion-worker'), gitops_revision='b' * 40)
        apps = release.preview(release.build_plan(candidate, feedback=True))['applications']
        for name in names:
            shutil.copytree(ROOT/'apps'/name, self.root/'apps'/name)
        for app in names[1:]:
            with self.subTest(app=app):
                previous = {n: render(self.root, n)[n] for n in names}
                expected = deepcopy(previous)
                target, = pod(expected[app])['containers']
                target['image'] = apps[app]['images'][app]
                changed = gitops_main.update(self.root, {app: apps[app]})
                self.assertEqual(changed, ['apps/' + app + '/deployment.yaml'])
                actual = {n: render(self.root, n)[n] for n in names}
                self.assertEqual(actual, expected)
                self.assertNotEqual(actual[app], previous[app])

    def test_replay_driver_resources(self):
        for app, name in DRIVERS.items():
            with self.subTest(app=app):
                driver, = pod(render(self.root, app)[name])['containers']
                memory = '5Gi' if app == 'delta' else '4Gi'
                self.assertEqual(driver['resources']['requests'], {'cpu': '1500m', 'memory': memory})
                self.assertEqual(driver['resources']['limits']['memory'], memory)

    def test_replay_executor_settings(self):
        for app, name in DRIVERS.items():
            with self.subTest(app=app):
                spec = pod(render(self.root, app)[name])
                driver, = spec['containers']
                args = driver['args']
                entry = args.index('/opt/data06/stream.py')
                submit = args[:entry]
                volume, = [v for v in spec['volumes'] if v['name'] == 'resources']
                self.assertEqual(volume['configMap']['name'], 'spark-streaming-resources')
                mount, = [m for m in driver['volumeMounts'] if m['name'] == 'resources']
                self.assertEqual(submit.count('--properties-file'), 1)
                self.assertEqual(submit[submit.index('--properties-file') + 1],
                                 mount['mountPath'] + '/spark-resources.conf')
                expected = (['spark.executor.memory=4g', 'spark.executor.memoryOverhead=3g']
                            if app == 'delta' else ['spark.executor.memoryOverhead=1536m'])
                settings = [value for value in args if value.startswith(
                    ('spark.executor.memory=', 'spark.executor.memoryOverhead='))]
                self.assertCountEqual(settings, expected)
                for value in settings:
                    self.assertIn(('--conf', value), list(zip(submit, submit[1:])))
                self.assertEqual(args.count('--executor-memory'), int(app == 'spark-nov-full'))
                if app == 'spark-nov-full':
                    self.assertIn('spark.kubernetes.executor.request.cores=1500m', submit)
                    self.assertEqual(submit[submit.index('--executor-memory') + 1], '4g')

    def test_replay_stream_options(self):
        for app, name in DRIVERS.items():
            with self.subTest(app=app):
                driver, = pod(render(self.root, app)[name])['containers']
                args = driver['args']
                options = args[args.index('/opt/data06/stream.py') + 1:]
                self.assertEqual(options.count('--benchmark-progress'), 1)
                expected = ({'--delta-batch-size': '64000', '--trigger': '30 seconds'}
                            if app == 'delta' else {'--batch-size': '16000'})
                for flag, value in expected.items():
                    self.assertEqual(options.count(flag), 1)
                    self.assertEqual(options[options.index(flag) + 1], value)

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

    def test_image_promotion_removes_only_consumer_code(self):
        before = {app: render(self.root, app) for app in APPS}
        files = gitops_main.update(self.root, self.apps)
        old = pod(before['redis-consumer']['redis-consumer'])
        if legacy(old):
            files.remove('apps/redis-consumer/kustomization.yaml')
            c, = old['containers']
            c['volumeMounts'] = [m for m in c['volumeMounts'] if m['name'] != 'redis-users']
            old['volumes'] = [v for v in old['volumes'] if v['name'] != 'redis-users']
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

    def test_redis_rejects_unreviewed_patch_or_old_digest(self):
        app = 'redis-consumer'
        folder = self.root / 'apps' / app
        spec = pod(render(self.root, app)[app])
        if not legacy(spec):
            return
        apps = {app: deepcopy(self.apps[app])}
        image = spec['containers'][0]['image']
        original = {p: p.read_bytes() for p in folder.glob('*.yaml')}
        apps[app]['images'][app] = image.replace('38d0e69', '123abcd')
        with self.assertRaises(ValueError):
            gitops_main.update(self.root, apps)
        self.assertEqual(original, {p: p.read_bytes() for p in original})
        entry = folder / 'kustomization.yaml'
        entry.write_bytes(original[entry].replace(b'readOnly: true', b'readOnly: false'))
        with self.assertRaises(ValueError):
            gitops_main.update(self.root, {app: self.apps[app]})

    def test_redis_reviewed_mount_positions(self):
        import redis_transition
        app = 'redis-consumer'
        folder = self.root / 'apps' / app
        if not legacy(pod(render(self.root, app)[app])):
            self.skipTest('The legacy mount was retired')
        entry = folder / 'kustomization.yaml'
        original = entry.read_bytes()
        image = self.apps[app]['images'][app]
        for index in (1, 2):
            with self.subTest(index=index):
                raw = original
                for key in (b'volumeMounts', b'volumes'):
                    raw = raw.replace(key + b'/2', key + b'/' + str(index).encode())
                entry.write_bytes(raw)
                self.assertTrue(redis_transition.legacy_patch(entry))
                with patch.object(redis_transition, 'check', wraps=redis_transition.check) as check:
                    self.assertEqual(redis_transition.prepare(folder, image), entry)
                previous, candidate = check.call_args.args[:2]
                self.assertEqual(previous, render(self.root, app)[app])
                self.assertEqual(pod(previous)['volumes'][index]['name'], 'redis-users')
                self.assertEqual(pod(previous)['containers'][0]['volumeMounts'][index]['name'], 'redis-users')
                self.assertNotIn('redis-users', [v['name'] for v in pod(candidate)['volumes']])
        entry.write_bytes(original.replace(b'volumeMounts/2', b'volumeMounts/1'))
        self.assertFalse(redis_transition.legacy_patch(entry))
        with self.assertRaisesRegex(ValueError, 'unreviewed Redis'):
            redis_transition.prepare(folder, image)

    def test_redis_rollback_restores_pair(self):
        before = render(self.root, 'redis-consumer')
        apps = {'redis-consumer': self.apps['redis-consumer']}
        # Disposable fixture, no remote and no hooks. Exercise the real GitOps tree restoration.
        git = gitops_main.git
        git(self.root, 'init', '-q')
        git(self.root, 'config', 'core.autocrlf', 'false')
        git(self.root, 'add', '--', 'apps/redis-consumer')
        git(self.root, '-c', 'user.name=fixture', '-c', 'user.email=fixture@example.invalid',
            'commit', '-qm', 'fixture')
        base = git(self.root, 'rev-parse', 'HEAD')
        if pod(before['redis-consumer'])['containers'][0]['image'] == apps['redis-consumer']['images']['redis-consumer']:
            self.assertEqual(gitops_main.commit(self.root, apps, 'a'*40), base)
            # A repeated receipt is a no-op, so exercise rollback with a distinct synthetic release.
            next_release = receipt('redis-consumer', sha='d'*40)
            next_release['gitops_revision'] = 'b'*40
            plan = release.preview(release.build_plan(next_release, streams=True, feedback=False,
                                                       profile='spark-nov-full'))
            apps = {'redis-consumer': plan['applications']['redis-consumer']}
        failed = gitops_main.commit(self.root, apps, 'a'*40)
        self.assertNotEqual(failed, base)
        changed = render(self.root, 'redis-consumer')
        self.assertFalse(any(v['name'] == 'redis-users' for v in pod(changed['redis-consumer'])['volumes']))
        self.assertNotIn('apps/redis-consumer/kustomization.yaml', gitops_main.update(self.root, apps))
        restored = gitops_main.revert_commit(self.root, base, failed)
        self.assertEqual(git(self.root, 'rev-parse', restored + '^{tree}'),
                         git(self.root, 'rev-parse', base + '^{tree}'))
        git(self.root, 'checkout', '-q', '--detach', restored)
        self.assertEqual(render(self.root, 'redis-consumer'), before)

    def check_redis_drift(self, args):
        for field in ('init', 'mounts'):
            stale = deepcopy(args['live'])
            if field == 'init':
                pod(stale)['initContainers'][0]['command'][0] = 'python3'
            else:
                pod(stale)['containers'][0]['volumeMounts'].reverse()
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'stream settings differ'):
                guard.check(**dict(args, live=stale))
        inherited = args['maps']['redis-consumer-run']['data']
        with patch.dict(inherited, DATA06_REDIS_GROUP_ID='other'):
            with self.assertRaisesRegex(ValueError, 'unexpected Redis group override'):
                guard.check(**args)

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
                self.check_redis_drift(args)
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
    from test_release import persist_scope, receipt, release
    import gitops_cutover
    import gitops_main
    import stream_guard as guard
    import stream_probe as probe
    import worker_drain
    unittest.main()
