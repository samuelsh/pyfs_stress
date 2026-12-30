import json
import os
import signal
import subprocess
import sys
import tempfile
import time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import fileops_server  # noqa: E402
from fileops_server import build_client_command, get_args, load_config  # noqa: E402


# ---------------------------------------------------------------------------
# get_args
# ---------------------------------------------------------------------------

class TestGetArgs:
    def test_minimal_required_args(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'my-cluster'])
        args = get_args()
        assert args.cluster == 'my-cluster'
        assert args.clients is None
        assert args.export == '/'
        assert args.mtype == 'nfs3'
        assert args.locking == 'native'
        assert args.seed is None
        assert args.strict is False
        assert args.duration is None

    def test_nfs_lookup_cache_disabled_by_default(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c'])
        assert get_args().mount_options == 'lookupcache=none'

    def test_lookupcache_combines_with_extra_mount_options(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '--lookupcache', 'all',
                                         '--mount_options', 'actimeo=0'])
        assert get_args().mount_options == 'lookupcache=all,actimeo=0'

    def test_name_cache_window_follows_the_mount_options(self):
        assert fileops_server.name_cache_s('lookupcache=none,acdirmax=30') == 0
        assert fileops_server.name_cache_s('lookupcache=all') == 60
        assert fileops_server.name_cache_s('lookupcache=pos,actimeo=5,acdirmax=20') == 20
        assert fileops_server.name_cache_s('lookupcache=all,noac') == 0
        assert fileops_server.name_cache_s('', 'smb3') == 2
        assert fileops_server.name_cache_s('actimeo=0', 'smb3') == 2
        assert fileops_server.name_cache_s('cache=none', 'smb3') == 2
        assert fileops_server.name_cache_s('actimeo=5', 'smb3') == 5

    def test_smb_mount_options_default_to_no_cache_no_serverino(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '-m', 'smb3'])
        args = get_args()
        assert args.mount_options == 'cache=none,actimeo=0,mfsymlinks,closetimeo=0,noserverino'
        assert fileops_server.check_ino(args.mount_options, args.mtype) is False
        assert fileops_server.name_cache_s(args.mount_options, args.mtype) == 2

    def test_smb_serverino_opt_in_keeps_inode_checks(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '-m', 'smb2', '--mount_options', 'serverino'])
        args = get_args()
        assert 'noserverino' not in args.mount_options.split(',')
        assert fileops_server.check_ino(args.mount_options, args.mtype) is True

    def test_smb_serializes_operations_per_file(self):
        assert fileops_server.apply_mtype_defaults({}, 'smb3') == {'contended_op_ratio': 0}
        assert fileops_server.apply_mtype_defaults({}, 'nfs3') == {}

    def test_check_ino_last_option_wins(self):
        assert fileops_server.check_ino('noserverino,serverino', 'smb3') is True
        assert fileops_server.check_ino('serverino,noserverino', 'smb3') is False
        assert fileops_server.check_ino('noserverino', 'nfs3') is True

    def test_duration_is_int(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '--duration', '300'])
        assert get_args().duration == 300

    def test_all_args(self, monkeypatch):
        monkeypatch.setattr('sys.argv', [
            'fileops_server.py', 'cluster01',
            '-c', 'client1', 'client2',
            '-e', '/vol1',
            '--start_vip', '10.0.0.1',
            '--end_vip', '10.0.0.5',
            '-m', 'nfs4',
            '-l', 'off',
            '--seed', '42',
            '--strict',
        ])
        args = get_args()
        assert args.cluster == 'cluster01'
        assert args.clients == ['client1', 'client2']
        assert args.export == '/vol1'
        assert args.start_vip == '10.0.0.1'
        assert args.end_vip == '10.0.0.5'
        assert args.mtype == 'nfs4'
        assert args.locking == 'off'
        assert args.seed == 42
        assert args.strict is True

    def test_invalid_mtype_rejected(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '-m', 'cifs'])
        with pytest.raises(SystemExit):
            get_args()

    @pytest.mark.parametrize("locking", ['magic', 'application'])
    def test_invalid_locking_rejected(self, monkeypatch, locking):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '-l', locking])
        with pytest.raises(SystemExit):
            get_args()

    def test_missing_cluster_rejected(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py'])
        with pytest.raises(SystemExit):
            get_args()

    def test_seed_is_int(self, monkeypatch):
        monkeypatch.setattr('sys.argv', ['fileops_server.py', 'c', '--seed', '999'])
        args = get_args()
        assert args.seed == 999
        assert isinstance(args.seed, int)


# ---------------------------------------------------------------------------
# Client command line and environment
# ---------------------------------------------------------------------------

class TestClientCommand:
    def test_controller_settings_are_passed_to_clients(self, monkeypatch):
        monkeypatch.setattr(fileops_server.config, 'CTRL_MSG_PORT', 7000)
        monkeypatch.setattr(fileops_server.config, 'MAX_WORKERS_PER_CLIENT', 8)
        cmd = build_client_command('10.1.2.3', 'cluster', 'vol', 'nfs3', 'native',
                                   mount_options='lookupcache=none,actimeo=0')
        env_part, _, args_part = cmd.partition(fileops_server.config.DYNAMO_BIN_PATH)
        assert env_part.startswith('env ')
        for expected in ('CTRL_MSG_PORT=7000', 'MAX_WORKERS_PER_CLIENT=8', 'PUBSUB_LOGGER_PORT='):
            assert expected in env_part
        assert 'REDIS' not in env_part
        assert '--controller 10.1.2.3' in args_part
        assert '--start_vip' not in args_part
        assert "--mount_options lookupcache=none,actimeo=0" in args_part

    def test_vip_range_needs_both_ends(self):
        assert '--start_vip' not in build_client_command('c', 'cl', 'vol', 'nfs3', 'native', start_vip='10.0.0.1')
        cmd = build_client_command('c', 'cl', 'vol', 'nfs3', 'native', start_vip='10.0.0.1', end_vip='10.0.0.4')
        assert '--start_vip 10.0.0.1 --end_vip 10.0.0.4' in cmd


# ---------------------------------------------------------------------------
# load_config
# ---------------------------------------------------------------------------

class TestLoadConfig:
    def test_loads_valid_json(self, tmp_path, monkeypatch):
        config_data = {
            "workload": "test_workload",
            "access": {
                "server": {"user": "root", "password": "secret"},
                "client": {"user": "admin", "password": "pw"},
            },
        }
        config_dir = tmp_path / "server"
        config_dir.mkdir()
        (config_dir / "config.json").write_text(json.dumps(config_data))
        monkeypatch.chdir(tmp_path)

        result = load_config()
        assert result["workload"] == "test_workload"
        assert result["access"]["server"]["user"] == "root"

    def test_missing_config_raises(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        with pytest.raises(FileNotFoundError):
            load_config()

    def test_malformed_json_raises(self, tmp_path, monkeypatch):
        config_dir = tmp_path / "server"
        config_dir.mkdir()
        (config_dir / "config.json").write_text("{bad json!!!")
        monkeypatch.chdir(tmp_path)

        with pytest.raises(json.JSONDecodeError):
            load_config()


# ---------------------------------------------------------------------------
# Seed determinism (extracted logic from main)
# ---------------------------------------------------------------------------

def test_client_venv_installs_only_when_requirements_change_and_offline_from_wheels(tmp_path):
    venv, requirements, calls = tmp_path / 'venv', tmp_path / 'requirements.txt', tmp_path / 'pip_calls'
    (venv / 'bin').mkdir(parents=True)
    (venv / 'bin' / 'pip').write_text(f'#!/bin/sh\necho "$*" >> {calls}\n')
    (venv / 'bin' / 'pip').chmod(0o755)

    def setup(wheels=None):
        subprocess.run(['sh', '-c', fileops_server.venv_setup_command(venv, requirements, wheels)], check=True)
        return calls.read_text().splitlines() if calls.exists() else []

    requirements.write_text('pyzmq\n')
    assert len(setup()) == 2  # pip upgrade, then the requirements
    assert len(setup()) == 2  # unchanged: no pip at all
    requirements.write_text('pyzmq\nxxhash\n')
    last = setup(wheels='/opt/wheels')[-1]
    assert '--no-index --find-links /opt/wheels' in last and len(setup()) == 3


def test_the_seed_fixes_the_tree_names_and_the_job_choices(tmp_path, monkeypatch):
    import random
    import fileops_server
    drawn = []

    class Recording:
        critical_errors = 0

        def __init__(self, stop_event, dir_tree, *args, **kwargs):
            drawn.append((dir_tree.root.name, [next(dir_tree.file_names) for _ in range(3)], random.random()))

        def run(self):
            pass

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(fileops_server, 'Controller', Recording)
    for seed in (7, 7, 8):
        with pytest.raises(SystemExit):
            fileops_server.run_controller(None, {}, None, seed=seed)
    assert drawn[0] == drawn[1] != drawn[2]


# ---------------------------------------------------------------------------
# OperationJournal
# ---------------------------------------------------------------------------

class TestOperationJournal:
    def test_creates_file_and_records(self, tmp_path):
        from server.journal import OperationJournal
        journal = OperationJournal(output_dir=str(tmp_path))
        assert os.path.isfile(journal.path)

        journal.record(1, "mkdir", {"target": "/d1"})
        journal.record(2, "touch", {"target": "/d1/f1"})
        journal.close()

        with open(journal.path) as f:
            lines = f.readlines()
        assert len(lines) == 2
        entry = json.loads(lines[0])
        assert entry["job_id"] == 1
        assert entry["action"] == "mkdir"
        assert entry["data"]["target"] == "/d1"

    def test_records_results_and_requeues_with_milliseconds(self, tmp_path):
        from server.journal import OperationJournal
        journal = OperationJournal(output_dir=str(tmp_path))
        journal.record('j1', "touch", {"target": "/d1/f1"})
        journal.requeued('j1', b'w1')
        journal.result('j1', b'w2', {"result": "success", "action": "touch"})
        journal.close()

        with open(journal.path) as f:
            entries = [json.loads(line) for line in f]
        assert [(e["event"], e["job_id"]) for e in entries] == [("request", 'j1'), ("requeued", 'j1'), ("result", 'j1')]
        assert entries[2]["message"]["result"] == "success"
        assert len(entries[0]["ts"].rsplit(".", 1)[1]) == 3

    def test_journal_path_contains_timestamp(self, tmp_path):
        from server.journal import OperationJournal
        journal = OperationJournal(output_dir=str(tmp_path))
        assert "journal_" in os.path.basename(journal.path)
        assert journal.path.endswith(".jsonl")
        journal.close()

    def test_records_are_valid_jsonl(self, tmp_path):
        from server.journal import OperationJournal
        journal = OperationJournal(output_dir=str(tmp_path))
        for i in range(20):
            journal.record(i, "write", {"offset": i * 4096})
        journal.close()

        with open(journal.path) as f:
            for line in f:
                entry = json.loads(line)
                assert "ts" in entry
                assert "job_id" in entry


# ---------------------------------------------------------------------------
# client process commands
# ---------------------------------------------------------------------------

def _sleeper(*extra_args, spawn_child=False):
    code = 'import subprocess, sys, time\n'
    if spawn_child:
        code += 'subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])\n'
    code += 'time.sleep(60)\n'
    return subprocess.Popen([sys.executable, '-c', code] + list(extra_args), start_new_session=True)


def _shell(cmd):
    return subprocess.run(['sh', '-c', cmd], capture_output=True, text=True, check=True).stdout.strip()


def _wait_for_count(expected, timeout=10):
    deadline = time.time() + timeout
    while True:
        count = _shell(fileops_server.COUNT_CLIENT_PROCESSES_CMD)
        if count == expected or time.time() > deadline:
            return count
        time.sleep(0.05)


class TestClientProcessCommands:
    def test_kill_hits_starter_group_but_not_other_dynamo_paths(self):
        starter = _sleeper('/opt/pyfs/client/dynamo_starter.py', spawn_child=True)
        decoy = _sleeper('/opt/pyfs/.venv/bin/fileops_server.py')
        # stands in for the controller's ssh launcher, whose arguments contain the starter command line
        launcher = subprocess.Popen(['sh', '-c', 'sleep 60; :', 'python3 /opt/pyfs/client/dynamo_starter.py'],
                                    start_new_session=True)
        try:
            assert _wait_for_count('2') == '2'  # the starter and its worker, which does not carry the starter's name
            _shell(fileops_server.KILL_CLIENTS_CMD)
            starter.wait(timeout=10)
            assert _wait_for_count('0') == '0'
            assert decoy.poll() is None
            assert launcher.poll() is None
        finally:
            for proc in (starter, decoy, launcher):
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
