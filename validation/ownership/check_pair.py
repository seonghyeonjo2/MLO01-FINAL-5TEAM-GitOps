"""Verify trusted local CI sources against both local layouts without legacy workloads."""
from pathlib import Path
import argparse
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
CI = Path('infra/srcs/kubernetes/ci-cd')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('encore', type=Path)
    parser.add_argument('--base', default='origin/main')
    args = parser.parse_args()
    source = args.encore.resolve()
    cache = ROOT / '.local-verify'
    cache.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache) as tmp:
        folder = Path(tmp)
        env = dict(os.environ, TEMP=tmp, TMP=tmp, TMPDIR=tmp, GIT_ALLOW_PROTOCOL='file')
        def git(*cmd):
            return subprocess.check_output(['git', '--no-optional-locks', *cmd], cwd=ROOT, env=env)
        revision = git('rev-parse', '--verify', '--end-of-options', args.base+'^{commit}').decode().strip()
        old = folder / 'original'
        listing = git('ls-tree', '-r', '-z', revision, '--', 'apps', 'migration')
        for entry in listing.split(b'\0'):
            if not entry:
                continue
            info, name = entry.decode().split('\t', 1)
            mode, kind, oid = info.split()
            target = (old / name).resolve()
            if mode not in ('100644', '100755') or kind != 'blob' or old not in target.parents:
                raise ValueError('Unexpected GitOps tree entry')
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(git('cat-file', 'blob', oid))
        sparse = folder / 'encore'
        shutil.copytree(source / CI, sparse / CI,
                        ignore=shutil.ignore_patterns('apps', 'pending', '__pycache__', '.ci-results'))
        policy = Path('data-pipeline/data06/replay_policy.py')
        (sparse / policy).parent.mkdir(parents=True)
        shutil.copyfile(source / policy, sparse / policy)
        for layout in (old, ROOT):
            print('Without legacy workload YAML:', revision if layout == old else 'working tree', flush=True)
            subprocess.run([sys.executable, '-B', str(Path(__file__).with_name('test_cutover.py').resolve()),
                            str(sparse), '--layout', str(layout),
                            'Cutover.test_selected_images_and_next_job_templates',
                            'Cutover.test_plan_freezes_only_checked_inputs',
                            'Cutover.test_nginx_from_rendered_config'],
                           cwd=sparse, env=env, check=True)


if __name__ == '__main__':
    main()
