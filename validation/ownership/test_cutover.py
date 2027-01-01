"""Offline cross-repository contract. Only temporary manifests and synthetic receipts."""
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


class Cutover(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        for name in ('apps', 'migration'):
            shutil.copytree(ROOT / name, self.root / name)
        self.enterContext(patch.dict(os.environ, CD_GITOPS_ENABLED='true'))
        self.enterContext(patch.object(release, 'K8S', self.root / 'no-legacy-yaml'))
        self.enterContext(patch.object(check, 'K8S', self.root / 'no-legacy-yaml'))

        # Synthetic review for this temporary tree only. Never use the operational run or pin.
        import live_guard
        self.enterContext(patch.dict(os.environ, CD_STREAM_RUN_ID='demo', CD_LIVE_DECISION_RUN_ID='demo'))
        layout = yaml.safe_load(subprocess.check_output(
            ['kubectl', 'kustomize', str(self.root / 'apps/live-decision')]))
        self.assertEqual(layout['spec']['replicas'], 1)
        self.enterContext(patch.dict(os.environ, CI_LIVE_ACTIVATION_SHA256=live_guard.active_contract(layout)))

    def test_payment_secret_gate(self):
        import external_refs as refs
        app = self.root / "apps/frontend"
        config = app / "kustomization.yaml"
        rules = yaml.safe_load((self.root / "migration/ownership/sources.yaml").read_bytes())
        raw = config.read_text(encoding="utf8")
        for flag in ("0", "1"):
            config.write_text(raw.replace("TOSS_ENABLED=0", "TOSS_ENABLED=" + flag)
                              .replace("TOSS_ENABLED=1", "TOSS_ENABLED=" + flag), encoding="utf8")
            docs = list(yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(app)])))
            rendered = {"frontend": docs}
            self.assertEqual(refs.payment_mode(rendered), flag)
            needed = refs.requirements(rendered, rules)
            payment = {k: v for k, v in needed.items() if k[1] == "frontend-toss-test"}
            if flag == "0":
                self.assertFalse(payment)
                continue
            keys = {"TOSS_CLIENT_KEY", "TOSS_SECRET_KEY"}
            self.assertEqual(payment, {("secret", "frontend-toss-test", False): keys})
            for missing in (set(), {"TOSS_CLIENT_KEY"}, {"TOSS_SECRET_KEY"}):
                with self.assertRaises(ValueError):
                    refs.verify(payment, lambda *_: missing)
            self.assertEqual(refs.verify(payment, lambda *_: keys), [])
            deployment, = [doc for doc in docs if doc["kind"] == "Deployment"]
            containers = deployment["spec"]["template"]["spec"]["containers"]
            django, = [c for c in containers if c["name"] == "django"]
            secret, = [e for e in django["env"] if e["name"] == "TOSS_SECRET_KEY"]
            secret["valueFrom"]["secretKeyRef"]["name"] = "frontend-env"
            with self.assertRaises(ValueError):
                refs.requirements(rendered, rules)

    def test_dormant_live_decision(self):
        app = self.root / 'apps/live-decision'
        raw = subprocess.check_output(['kubectl', 'kustomize', str(app)])
        doc, = yaml.safe_load_all(raw)
        gitops_check.live_decision([doc])
        doc['spec']['replicas'] = 0
        gitops_check.live_decision([doc])
        for field, value in [('replicas', 2), ('strategy', {'type': 'RollingUpdate'})]:
            bad = yaml.safe_load(raw)
            bad['spec'][field] = value
            with self.assertRaises(ValueError):
                gitops_check.live_decision([bad])
        for key, value in [('args', ['--handoff', '{}']), ('args', ['--retained-handoff', '--check-handoff']),
                           ('image', 'consumer:latest'),
                           ('command', ['python3', 'stream.py']), ('envFrom', [{'configMapRef': {'name': 'x'}}])]:
            bad = yaml.safe_load(raw)
            bad['spec']['template']['spec']['containers'][0][key] = value
            with self.assertRaises(ValueError):
                gitops_check.live_decision([bad])
        entries = doc['spec']['template']['spec']['containers'][0]['env']
        for invalid in (entries[::-1], entries + entries[:1], entries[:-1]):
            with self.assertRaises(ValueError):
                gitops_check.live_environment(invalid)
        entries[0]['valueFrom']['configMapKeyRef']['name'] = 'redis-consumer-run'
        with self.assertRaises(ValueError):
            gitops_check.live_environment(entries)

    def test_live_activation_requires_reviewed_run_and_layout(self):
        import live_guard
        raw = subprocess.check_output(['kubectl', 'kustomize', str(self.root/'apps/live-decision')])
        doc = yaml.safe_load(raw)
        spec = doc['spec']
        spec['replicas'] = 1
        with patch.dict(os.environ, CD_STREAM_RUN_ID='demo', CI_LIVE_ACTIVATION_SHA256=''):
            with self.assertRaises(ValueError):
                gitops_check.live_decision([doc])
            os.environ['CI_LIVE_ACTIVATION_SHA256'] = live_guard.active_contract(doc)
            gitops_check.live_decision([doc])
            with patch.dict(os.environ, CD_STREAM_RUN_ID='other', CD_LIVE_DECISION_RUN_ID='other'), self.assertRaises(ValueError):
                gitops_check.live_decision([doc])
            for change in (dict(replicas=True), dict(replicas=2), dict(paused=True),
                           dict(strategy={'type': 'RollingUpdate'}), dict(minReadySeconds=5)):
                with patch.dict(spec, change), self.assertRaises(ValueError):
                    gitops_check.live_decision([doc])
            container = spec['template']['spec']['containers'][0]
            with patch.dict(container, args=['--handoff']), self.assertRaises(ValueError):
                gitops_check.live_decision([doc])
            with patch.dict(container, image='latest'), self.assertRaises(ValueError):
                gitops_check.live_decision([doc])

    def test_verified_writer_cutover_matches_ci_contract(self):
        from types import SimpleNamespace
        import gitops_cutover
        import live_guard
        raw = subprocess.check_output(['kubectl', 'kustomize', str(self.root/'apps/live-decision')])
        writer = yaml.safe_load(raw)
        writer['spec']['replicas'] = 1
        container = writer['spec']['template']['spec']['containers'][0]
        image = container['image']
        pos = {'0': 8}
        handoff = dict(run='demo', journal='live-judge-demo', image=image, broker='b'*64, spark_next=pos,
                       spark_stopped=True, checkpoint_preserved=True, ingress_paused=True, redis_db=1,
                       redis_lag=0, spark_lag=0, isolation='read_committed',
                       check_log="LIVE_HANDOFF_CHECKED 8 state_changes 2\nLIVE_HANDOFF_VERIFIED {'0': 8}")
        report = dict(run='demo', journal=handoff['journal'], broker=handoff['broker'], owner='10.0.0.3',
                      topic=live_guard.TOPICS[0], output=live_guard.TOPICS[1], bounds=[[0, 8]], cursor=[1, 2, pos],
                      contract=['demo', *live_guard.TOPICS, 1, 60000, 'demo-kafka-judge'])
        args = SimpleNamespace(app='live-decision', action='enable', revision='a'*40, check_refs=True,
                               live=self.root/'live.json', rendered=self.root/'desired.yaml',
                               worker_evidence=self.root/'worker.json')
        args.rendered.write_text(yaml.safe_dump(writer))
        writer['metadata']['generation'] = 2
        writer['status'] = dict(readyReplicas=1, availableReplicas=1, updatedReplicas=1, observedGeneration=2)
        old = dict(kind='Deployment', metadata=dict(name='live-spark-decision'), spec=dict(replicas=0))
        pod = dict(kind='Pod', metadata=dict(name='new', uid='u', labels=dict(app='live-decision')),
                   spec=dict(containers=[container]), status=dict(phase='Running', podIP=report['owner'],
                   conditions=[dict(type='Ready', status='True')], containerStatuses=[dict(imageID=image)]))
        args.live.write_text(json.dumps(dict(kind='List', items=[old, writer, pod])))
        proof = dict(uid='u', revision=args.revision, report=report, handoff=handoff)
        args.worker_evidence.write_text(json.dumps(proof))
        with patch.dict(os.environ, CD_STREAM_RUN_ID='demo'):
            pin = gitops_cutover.require_match(args, None)
            with patch.dict(os.environ, CI_LIVE_ACTIVATION_SHA256=pin):
                gitops_check.live_decision([yaml.safe_load(args.rendered.read_bytes())])
            handoff['redis_lag'] = 1
            args.worker_evidence.write_text(json.dumps(proof))
            with self.assertRaises(ValueError):
                gitops_cutover.require_match(args, None)

    def test_selected_images_and_next_job_templates(self):
        apps = ci.validate_cutover(self.root)
        before = gitops_check.validate(self.root)
        jobs = ('frontend', 'backend', 'conversion-worker', 'ml', 'redis-consumer',
                'day-close', 'airflow', 'airflow-task', 'mlflow')
        rules = detect_changes.load_rules()
        scoped = dict(rules, pipelines={job: rules['pipelines'][job] for job in jobs})
        plan = detect_changes.plan([], scoped, full=True, present=set(), gitops_apps=apps)
        self.assertEqual(set(plan['ci']['builds']), set(jobs))
        head = 'f' * 40
        plan.update(head=head, base='b'*40, gitops_revision='a'*40, gitops_manual_review=[])
        plan['tags'] = {job: ci.REPO + ':' + role + '-sha-' + (head if job == 'ml' else head[:7])
                        for job, role in plan['ci']['builds'].items()}
        receipts = {job: f'sha256:{i:064x}' for i, job in enumerate(plan['tags'], 1)}
        candidate = ci.candidate(plan, receipts, True)
        expected_apps = {'frontend', 'backend', 'conversion-request-worker', 'cart-worker', 'mlflow',
                         'live-decision', 'redis-consumer', 'replay', 'day-close', 'airflow', 'airflow-task-release'}
        # Use a temporary publication ledger, never the Jenkins volume.
        import pending_cd
        ledger = self.root / 'ci-ledger'
        ledger.mkdir()
        self.enterContext(patch.object(pending_cd, 'CI_ROOT', ledger))
        pending_cd.success.update(ledger, 'ci', 1, pending_cd.success.published(candidate))
        os.environ.pop('CD_BACKEND_ONLY_REVISION', None)
        os.environ.pop('CD_GITOPS_IMAGE_APPS', None)
        default = release.build_plan(candidate, feedback=False, streams=True, profile='spark-nov-full')
        for name in expected_apps:
            action = 'sync' if name in {'frontend', 'backend'} else 'hold-cutover'
            self.assertEqual(default['applications'][name]['action'], action, name)
        with patch.dict(os.environ, CD_GITOPS_IMAGE_APPS=','.join(sorted(expected_apps)), CD_STREAM_ENABLED='true'):
            plan = release.build_plan(candidate, feedback=False, streams=True, profile='spark-nov-full')
            approved_scope, _ = release.deployment_policy.targets(plan)
            self.assertEqual(set(approved_scope), expected_apps | {'airflow-worker-release'})
            preview = release.preview(plan)['applications']
        # A shared image can mention the registration-only consumer without approving it.
        if 'live-redis-consumer' in preview:
            self.assertEqual(preview['live-redis-consumer']['action'], 'hold-cutover')
            self.assertNotIn('live-redis-consumer', approved_scope)
        selected = {name: item for name, item in preview.items() if name in approved_scope}
        self.assertEqual(set(preview) - set(selected), {'live-redis-consumer'} & set(preview))
        self.assertEqual(set(selected), expected_apps)
        for name, item in selected.items():
            self.assertIn(item['action'], ('sync', 'guarded'))
            self.assertEqual(item['path'], apps[name])
            self.assertTrue(item['images'])
        writer.update(self.root, selected)
        self.assertEqual(gitops_check.validate(self.root), before)
        pods, maps, _, _ = gitops_check.inventory(self.root)
        for name, item in selected.items():
            for role, ref in item['images'].items():
                if role in release.TEMPLATES:
                    self.assertEqual(maps[release.TEMPLATES[role]]['image'], ref)
                elif role == 'airflow-worker-release':
                    self.assertEqual(maps[role]['image'], ref)
                else:
                    web = {'frontend': [('frontend', ['django', 'copy-static'])],
                           'backend': [('backend', ['fastapi'])]}
                    for workload, expected in (web | release.WORKLOADS)[name]:
                        pod = pods[workload]
                        containers = pod.get('initContainers', []) + pod['containers']
                        images = {c['name']: c['image'] for c in containers}
                        self.assertTrue(all(images[k] == ref for k in expected))

    def test_mlflow_promotion_and_recovery_tree(self):
        # A disposable, local repository with no remotes or deployment credentials.
        def git(*args):
            return subprocess.check_output(
                ['git', '-c', 'user.name=test', '-c', 'user.email=test@example.invalid',
                 '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=disabled-hooks', *args],
                cwd=self.root, text=True).strip()

        path = 'apps/mlflow/components.yaml'
        manifest = self.root / path
        git('init', '-q')
        git('add', 'apps/mlflow')
        git('commit', '-qm', 'initial')
        base = git('rev-parse', 'HEAD')
        docs = list(yaml.safe_load_all(manifest.read_bytes()))
        deployment, = [d for d in docs if d['kind'] == 'Deployment']
        container, = deployment['spec']['template']['spec']['containers']
        self.assertRegex(container['image'], r'@sha256:[0-9a-f]{64}$')
        image = ci.REPO + ':mlflow-sha-aaaaaaa@sha256:' + 'a' * 64
        self.assertNotEqual(container['image'], image)
        container['image'] = image
        self.assertEqual(writer.update(self.root, {'mlflow': {'images': {'mlflow': image}}}), [path])
        self.assertEqual(list(yaml.safe_load_all(manifest.read_bytes())), docs)
        git('commit', '-qam', 'candidate')
        failed = git('rev-parse', 'HEAD')
        restored = writer.revert_commit(self.root, base, failed)
        self.assertEqual(git('rev-parse', restored + '^'), failed)
        self.assertEqual(git('rev-parse', restored + '^{tree}'), git('rev-parse', base + '^{tree}'))
        self.assertEqual(git('rev-parse', 'HEAD'), failed)

    def test_missing_feedback_never_falls_back(self):
        path = self.root/'apps/feedback/deployment.yaml'
        path.write_text('kind: List\nmetadata: {name: missing}\nitems: []\n')
        with self.assertRaises((ValueError, KeyError, gitops_check.subprocess.CalledProcessError)):
            gitops_check.validate(self.root)

    def test_live_redis_cannot_inherit_replay_inputs(self):
        path = self.root / 'apps/live-redis-consumer'
        if not path.exists():
            self.assertNotIn('live-redis-consumer', ci.ownership_map(self.root))
            return
        doc = yaml.safe_load(subprocess.check_output(['kubectl', 'kustomize', str(path)]))
        gitops_check.live_redis_registration([doc])
        worker, = doc['spec']['template']['spec']['containers']
        run, = [item for item in worker['env'] if item['name'] == 'RUN_ID']
        run['valueFrom']['configMapKeyRef']['name'] = 'redis-consumer-run'
        with self.assertRaisesRegex(ValueError, 'Unexpected live Redis source'):
            gitops_check.live_redis_registration([doc])

    def test_plan_freezes_only_checked_inputs(self):
        plan = self.root / 'plan.json'
        revision = 'a' * 40
        plan.write_text(json.dumps({
            'gitops_revision': revision,
            'ci': {'checks': [], 'builds': {}, 'validate_manifests': ['frontend', 'airflow-task-release']},
            'cd_candidates': {'images': {}},
        }))
        with patch.object(sys, 'argv', ['check', '--plan', str(plan), str(self.root)]):
            with patch.object(ci, 'checkout_revision', side_effect=[revision, 'b' * 40]):
                with self.assertRaisesRegex(ValueError, 'changed during checks'):
                    gitops_check.main()
            self.assertFalse((self.root / 'inputs').exists())
            with patch.object(ci, 'checkout_revision', return_value=revision):
                gitops_check.main()
        frozen = json.loads(plan.read_bytes())['inputs']
        inputs = gitops_check.inputs
        self.assertEqual(set(frozen['hashes']), {inputs.NGINX, inputs.DAILY})
        self.assertEqual(frozen['hashes'][inputs.NGINX], (self.root / 'nginx.sha256').read_text())
        for name in frozen['hashes']:
            self.assertTrue(inputs.read(self.root / 'inputs', frozen, name, revision))

    def test_nginx_from_rendered_config(self):
        path = self.root/'apps/frontend/nginx-config.yaml'
        path.write_text(path.read_text() + '    # isolated-marker\n')
        result = gitops_check.validate(self.root)
        self.assertIn(b'isolated-marker', result['default.conf'])

    def test_unregistered_app_is_blocked(self):
        (self.root/'apps/new-service').mkdir()
        with self.assertRaisesRegex(ValueError, 'Unregistered'):
            gitops_check.validate(self.root)

    def test_reject_external_resource_before_render(self):
        directory = self.root / 'apps/frontend'
        path = directory / 'kustomization.yaml'
        path.write_text('resources: [https://example.invalid/resource.yaml]')
        with self.assertRaisesRegex(ValueError, 'Non-local'):
            gitops_check.local_inputs(directory)

    def test_settings_cannot_shadow_web_runtime(self):
        path = self.root/'apps/frontend/deployment.yaml'
        source = path.read_text()
        field = 'configMapKeyRef: {name: frontend-runtime, key: SCREEN_BEHAVIOR_SCOPE}'
        self.assertIn(field, source)
        path.write_text(source.replace(field, 'configMapKeyRef: {name: frontend-runtime, key: OTHER}'))
        with self.assertRaisesRegex(ValueError, 'missing managed ConfigMap key: frontend-runtime'):
            gitops_check.validate(self.root)

    def test_wrong_run_is_blocked(self):
        path = self.root/'apps/delta/deployment.yaml'
        path.write_text(path.read_text().replace('nov-full-20261212-run', 'redis-consumer-run'))
        with self.assertRaises(ValueError):
            gitops_check.validate(self.root)


if __name__ == '__main__':
    ci_root = Path(sys.argv.pop(1)).resolve() / 'infra/srcs/kubernetes/ci-cd'
    if sys.argv[1:2] == ['--layout']:
        del sys.argv[1]
        ROOT = Path(sys.argv.pop(1)).resolve()
    sys.path[:0] = [str(ci_root / part) for part in ('config', 'dispatcher', 'argocd')]
    import ci
    import check
    import detect_changes
    import gitops_check
    import gitops_main as writer
    import release
    unittest.main()
