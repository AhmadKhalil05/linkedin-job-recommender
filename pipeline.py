"""Start/stop only this launcher's processes; Kafka/Mongo data are preserved."""

import argparse
import hashlib
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parent
JAR_PATH = ROOT / 'target/scala-2.12/linkedin-srs.jar'


def _java_cmd():
    explicit = os.getenv('PIPELINE_JAVA_CMD', '').strip()
    if explicit:
        return explicit
    java_home = os.getenv('JAVA_HOME', '').strip()
    if java_home:
        return str(Path(java_home) / 'bin' / ('java.exe' if os.name == 'nt' else 'java'))
    return shutil.which('java') or 'java'


def require_env(name):
    value = os.environ.get(name, '').strip()
    if not value:
        raise RuntimeError(f'Missing required environment variable: {name}')
    return value


def stamp():
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
    temp.write_text(json.dumps(value, indent=2), encoding='utf-8')
    os.replace(temp, path)


class Manager:
    def __init__(self):
        self.runtime = Path(require_env('PIPELINE_RUNTIME_DIR')).expanduser().resolve()
        self.logs = self.runtime / 'logs'

    def state_path(self, name):
        if name not in {'raw', 'trends', 'producer', 'analytics', 'ui', 'console'}:
            raise ValueError('Unknown pipeline service')
        return self.runtime / (name + '.json')

    def read_state(self, name):
        try:
            return json.loads(self.state_path(name).read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return {}

    @contextmanager
    def lock(self):
        self.runtime.mkdir(parents=True, exist_ok=True)
        with (self.runtime / 'manager.lock').open('a+') as file:
            if os.name == 'nt':
                import msvcrt
                file.seek(0)
                while True:
                    try:
                        msvcrt.locking(file.fileno(), msvcrt.LK_LOCK, 1)
                        break
                    except OSError:
                        time.sleep(0.05)
                try:
                    yield
                finally:
                    file.seek(0)
                    msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(file, fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(file, fcntl.LOCK_UN)

    def commands(self, watch=True):
        launcher = os.getenv('SBT_LAUNCH_JAR', '').strip()
        java = _java_cmd()
        sbt = [java, '-Dsbt.log.noformat=true', '-Dsbt.supershell=false', '-jar', launcher] if launcher else [shutil.which('sbt') or 'sbt', '-batch']
        base = 'com.linkedin.recommender.'
        events = require_env('JOBSTREAM_EVENTS_PATH')
        # runMain uses sbt's argument parser; quote paths containing spaces.
        quote = lambda value: '"' + str(value).replace('\\', '\\\\').replace('"', '\\"') + '"'
        cursor = str(Path(require_env('STREAM_CHECKPOINT_ROOT')) / 'producer-cursor.json')
        addr = require_env('STREAMLIT_SERVER_ADDRESS')
        port = require_env('STREAMLIT_SERVER_PORT')
        console_port = os.getenv('STREAMLIT_CONSOLE_PORT', '').strip() or str(int(port) + 1)
        commands = {
            'raw': [*sbt, 'runMain ' + base + 'kafkaConsumer.RawJobStream'],
            'trends': [*sbt, 'runMain ' + base + 'analytics.TrendStream'],
            'producer': [*sbt, f'runMain {base}kafkaProducer.SimpleKafkaProducer {quote(events)} 0 0 --follow --checkpoint {quote(cursor)}'],
            'analytics': [*sbt, 'runMain ' + base + 'analytics.JobAnalytics' + (' --watch' if watch else '')],
            'ui': [sys.executable, '-m', 'streamlit', 'run', str(ROOT / 'app.py'), '--server.headless=true', '--server.address=' + addr, '--server.port=' + port],
            'console': [sys.executable, '-m', 'streamlit', 'run', str(ROOT / 'dashboard/data_app.py'), '--server.headless=true', '--server.address=' + addr, '--server.port=' + console_port],
        }
        memory = require_env('PIPELINE_SPARK_MEMORY')
        if JAR_PATH.is_file():
            prefixes = [java, '--add-exports=java.base/sun.nio.ch=ALL-UNNAMED', '-jar', str(JAR_PATH)]
            commands.update({
                'raw': [prefixes[0], '-Xmx' + memory, *prefixes[1:], 'raw'],
                'trends': [prefixes[0], '-Xmx' + memory, *prefixes[1:], 'trends'],
                'producer': [prefixes[0], '-Xmx256m', *prefixes[1:], 'producer', events, '0', '0', '--follow', '--checkpoint', cursor],
                'analytics': [prefixes[0], '-Xmx' + memory, *prefixes[1:], 'analytics', *(['--watch'] if watch else [])],
            })
            return commands
        classpath = self.runtime / 'classpath.txt'
        if classpath.exists():
            cp = classpath.read_text().strip()
            prefixes = [java, '--add-exports=java.base/sun.nio.ch=ALL-UNNAMED', '-cp', cp]
            commands.update({
                'raw': [prefixes[0], '-Xmx' + memory, *prefixes[1:], base + 'kafkaConsumer.RawJobStream'],
                'trends': [prefixes[0], '-Xmx' + memory, *prefixes[1:], base + 'analytics.TrendStream'],
                'producer': [prefixes[0], '-Xmx256m', *prefixes[1:], base + 'kafkaProducer.SimpleKafkaProducer', events, '0', '0', '--follow', '--checkpoint', cursor],
                'analytics': [prefixes[0], '-Xmx' + memory, *prefixes[1:], base + 'analytics.JobAnalytics', *(['--watch'] if watch else [])],
            })
        return commands

    def build_fingerprint(self):
        digest = hashlib.sha256()
        paths = [ROOT / 'build.sbt', ROOT / 'project/build.properties', *sorted((ROOT / 'src/main/scala').rglob('*.scala'))]
        for path in paths:
            digest.update(str(path.relative_to(ROOT)).encode())
            digest.update(path.read_bytes())
        return digest.hexdigest()

    def ensure_build(self):
        """Compile once, then run Java directly instead of keeping four sbt JVMs alive."""
        if JAR_PATH.is_file():
            jar_mtime = JAR_PATH.stat().st_mtime
            sources = [ROOT / 'build.sbt', ROOT / 'project/build.properties', *(ROOT / 'src/main/scala').rglob('*.scala')]
            if all(not path.exists() or path.stat().st_mtime <= jar_mtime for path in sources):
                return
        fingerprint = self.build_fingerprint()
        cache = self.runtime / 'build.json'
        try:
            saved = json.loads(cache.read_text())
            entries = (self.runtime / 'classpath.txt').read_text().strip().split(os.pathsep)
            if saved.get('fingerprint') == fingerprint and all(Path(entry).exists() for entry in entries):
                return
        except (FileNotFoundError, json.JSONDecodeError):
            pass
        launcher = os.getenv('SBT_LAUNCH_JAR', '').strip()
        java = _java_cmd()
        command = [java, '-Dsbt.log.noformat=true', '-Dsbt.supershell=false', '-jar', launcher] if launcher else [shutil.which('sbt') or 'sbt', '-batch']
        if not shutil.which(command[0]) and not Path(command[0]).is_file():
            raise RuntimeError('Install sbt and JDK 17 before starting processing.')
        extra = json.loads(os.getenv('PIPELINE_BUILD_JAVA_OPTIONS', '[]'))
        if launcher:
            command[1:1] = extra
        result = subprocess.run([*command, 'compile', 'export Compile / fullClasspath'], cwd=ROOT, capture_output=True, text=True)
        self.logs.mkdir(parents=True, exist_ok=True)
        (self.logs / 'build.log').write_text(result.stdout + '\n' + result.stderr)
        if result.returncode:
            raise RuntimeError('Scala build failed. Inspect runtime/logs/build.log before starting the streams.')
        candidates = [line.strip() for line in result.stdout.splitlines() if line.strip().startswith(str(ROOT / 'target')) and os.pathsep in line]
        if not candidates:
            raise RuntimeError('sbt did not export a runtime classpath; inspect runtime/logs/build.log.')
        (self.runtime / 'classpath.txt').write_text(candidates[-1])
        atomic_json(cache, {'fingerprint': fingerprint, 'built_at': stamp()})

    @staticmethod
    def owned_alive(record):
        if not record.get('pid') or not record.get('token'):
            return False
        pid = int(record['pid'])
        if os.name == 'nt':
            result = subprocess.run(
                ['powershell', '-NoProfile', '-Command', f'(Get-CimInstance Win32_Process -Filter "ProcessId={pid}").CommandLine'],
                capture_output=True, text=True,
            )
        else:
            result = subprocess.run(['ps', '-p', str(pid), '-o', 'args='], capture_output=True, text=True)
        return result.returncode == 0 and '_supervise' in result.stdout and record['token'] in result.stdout

    def readiness(self):
        from pymongo import MongoClient
        from pymongo.errors import PyMongoError
        uri = require_env('MONGODB_URI')
        try:
            with MongoClient(uri, serverSelectionTimeoutMS=2500, connectTimeoutMS=2500) as client:
                client.admin.command('ping')
        except PyMongoError as error:
            raise RuntimeError('MongoDB is unavailable. Start your existing database, or use `python pipeline.py start --infrastructure`.') from error
        servers = require_env('KAFKA_BOOTSTRAP_SERVERS').split(',')
        reachable = False
        for server in servers:
            host, separator, port = server.strip().rpartition(':')
            try:
                if separator:
                    with socket.create_connection((host.strip('[]'), int(port)), timeout=2):
                        reachable = True
                        break
            except (ValueError, OSError):
                pass
        if not reachable:
            raise RuntimeError('Kafka TCP endpoint is unavailable. Start Kafka and kafka-init first. Topic/protocol checks are performed by Stream 1 during startup.')

    def start_service(self, name, watch=True):
        with self.lock():
            previous = self.read_state(name)
            if self.owned_alive(previous):
                if name == 'analytics':
                    (self.runtime / 'analytics.request').write_text(uuid.uuid4().hex)
                    return 'Analytics refresh requested; the running worker will check it on its next poll.'
                return f'{name} is already managed and running.'
            if name not in {'ui', 'console'}:
                self.readiness()
                self.ensure_build()
            self.logs.mkdir(parents=True, exist_ok=True)
            token = uuid.uuid4().hex
            args = [sys.executable, str(Path(__file__).resolve()), '_supervise', name, token]
            if not watch:
                args.append('--once')
            with (self.logs / (name + '.log')).open('a') as output:
                popen_kwargs = {'creationflags': subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == 'nt' else {'start_new_session': True}
                process = subprocess.Popen(args, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT, **popen_kwargs)
            atomic_json(self.state_path(name), {'name': name, 'token': token, 'pid': process.pid, 'status': 'starting', 'started_at': stamp(), 'watch': watch})
            return f'Start requested for {name}. Check the progress report and log for readiness.'

    def start_processing(self):
        self.readiness()
        return '\n'.join(self.start_service(name) for name in ['raw', 'trends', 'producer', 'analytics'])

    def stop_service(self, name):
        with self.lock():
            record = self.read_state(name)
            if not self.owned_alive(record):
                return f'{name}: no live process owned by this launcher.'
            if os.name == 'nt':
                subprocess.run(['taskkill', '/PID', str(int(record['pid'])), '/T', '/F'], capture_output=True)
            else:
                os.killpg(record['pid'], signal.SIGTERM)
            return f'{name}: stop requested.'

    def stop_processing(self):
        return '\n'.join(self.stop_service(name) for name in ['producer', 'raw', 'trends', 'analytics'])

    def status(self):
        rows = []
        for name in self.commands():
            record = self.read_state(name)
            alive = self.owned_alive(record)
            rows.append({'Process': name, 'Managed process alive': alive, 'Last state': record.get('status', 'Not launched here'), 'Started': record.get('started_at', ''), 'Exit code': record.get('exit_code')})
        return rows

    def log_tail(self, name, limit=120):
        self.state_path(name)
        path = self.logs / (name + '.log')
        if not path.exists():
            return 'No log from this launcher yet.'
        with path.open('rb') as file:
            file.seek(max(0, path.stat().st_size - 32000))
            return '\n'.join(file.read().decode('utf-8', errors='replace').splitlines()[-limit:])

    def infrastructure(self):
        if not shutil.which('docker'):
            raise RuntimeError('Docker CLI is not installed. Start Kafka and MongoDB using your normal local setup.')
        subprocess.run(['docker', 'compose', 'up', '-d', 'kafka', 'kafka-init'], cwd=ROOT, check=True)
        from pymongo import MongoClient
        from pymongo.errors import PyMongoError
        uri = require_env('MONGODB_URI')
        try:
            with MongoClient(uri, serverSelectionTimeoutMS=1500) as client:
                client.admin.command('ping')
        except PyMongoError:
            if uri not in {'mongodb://localhost:27017', 'mongodb://127.0.0.1:27017'}:
                raise RuntimeError('The configured external MongoDB is unavailable; the launcher will not replace it with a local database.')
            subprocess.run(['docker', 'compose', '--profile', 'local-db', 'up', '-d', 'mongo'], cwd=ROOT, check=True)
        deadline = time.monotonic() + 90
        while True:
            try:
                self.readiness()
                return
            except RuntimeError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)


def supervise(name, token, once=False):
    manager = Manager()
    # The parent publishes ownership before this worker updates its state.
    deadline = time.monotonic() + 10
    record = manager.read_state(name)
    while record.get('token') != token:
        if time.monotonic() > deadline:
            raise RuntimeError('Launcher ownership record was not created')
        time.sleep(.05)
        record = manager.read_state(name)
    stopping = False
    def stopped(*_):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGTERM, stopped)
    signal.signal(signal.SIGINT, stopped)
    environment = dict(os.environ)
    environment['ANALYTICS_TRIGGER_FILE'] = require_env('ANALYTICS_TRIGGER_FILE')
    child = None
    try:
        command = manager.commands(watch=not once)[name]
        child = subprocess.Popen(command, cwd=ROOT, env=environment, stdin=subprocess.DEVNULL)
        record.update(status='running', child_pid=child.pid)
        atomic_json(manager.state_path(name), record)
        code = child.wait()
        record.update(status='stopped' if stopping or code == 0 else 'failed', exit_code=code, ended_at=stamp())
    except Exception as error:
        record.update(status='failed', error=type(error).__name__, ended_at=stamp())
        raise
    finally:
        atomic_json(manager.state_path(name), record)


def health_check(manager):
    from bson import json_util
    from pymongo.errors import PyMongoError
    from frontend.repository import get_repository

    result = {'read_only': True, 'managed_processes': manager.status()}
    ready = True
    try:
        manager.readiness()
        result['services'] = 'MongoDB ping and Kafka TCP succeeded; inspect stream progress for topic/protocol health.'
    except RuntimeError as error:
        ready = False
        result['services'] = str(error)
    try:
        repo = get_repository()
        repo.ping()
        result['pipeline'] = repo.pipeline_status()
        result['market_totals'] = repo.live_market()['totals']
        result['quality'] = repo.quality()
    except PyMongoError:
        ready = False
        result['database'] = 'MongoDB check failed. Verify the configured URI and database.'
    print(json_util.dumps(result, indent=2))
    return 0 if ready else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['start', 'stop', 'status', 'health', 'analytics', '_supervise'])
    parser.add_argument('service', nargs='?')
    parser.add_argument('token', nargs='?')
    parser.add_argument('--infrastructure', action='store_true')
    parser.add_argument('--no-ui', action='store_true')
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    manager = Manager()
    try:
        if args.action == '_supervise':
            supervise(args.service, args.token, args.once)
        elif args.action == 'start':
            if args.infrastructure:
                manager.infrastructure()
            print(manager.start_processing())
            if not args.no_ui:
                print(manager.start_service('ui'))
                print(manager.start_service('console'))
                addr = require_env('STREAMLIT_SERVER_ADDRESS')
                port = require_env('STREAMLIT_SERVER_PORT')
                console_port = os.getenv('STREAMLIT_CONSOLE_PORT', '').strip() or str(int(port) + 1)
                print(f"Open User Workspace: http://{addr}:{port}")
                print(f"Open Data Console:   http://{addr}:{console_port}")
        elif args.action == 'stop':
            print(manager.stop_processing())
            if not args.no_ui:
                print(manager.stop_service('ui'))
                print(manager.stop_service('console'))
        elif args.action == 'analytics':
            print(manager.start_service('analytics', watch=not args.once))
        elif args.action == 'health':
            raise SystemExit(health_check(manager))
        else:
            print(json.dumps(manager.status(), indent=2))
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)


if __name__ == '__main__':
    main()
