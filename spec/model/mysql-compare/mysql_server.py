"""比較用の MySQL コンテナの起動と、SQL の実行。"""

import os
import subprocess
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# 同時に 2 つを動かすときは、環境変数で名前を分ける
CONTAINER = os.environ.get("MYSQL_COMPARE_CONTAINER", "minesql-spec-compare")
# data/ は git に入らない
CONF = f"{HERE}/data/{CONTAINER}"
IMAGE = "mysql:8.4.7"
DATADIR = "/var/lib/mysql"
END = "@@end@@"

# 比較と関係のないページの読み書きを減らす設定と、内部の値を読むための設定
BASE_CONF = {
    "skip-log-bin": None,
    "mysqlx": "0",
    "event_scheduler": "OFF",
    "innodb_stats_auto_recalc": "OFF",
    "innodb_monitor_enable": "all",
    # 既定の大きさだと、LRU リストを読む SELECT の一時テーブルがディスクに移り、その書き込みでバッファプールの中身が変わる
    "tmp_table_size": "512M",
    "max_heap_table_size": "512M",
    "innodb_buffer_pool_load_at_startup": "OFF",
    "cte_max_recursion_depth": "10000000",
    "performance-schema-instrument": "wait/synch/sxlock/innodb/%=ON",
    "performance_schema_events_waits_history_long_size": "100000",
    "loose-performance_schema_max_rwlock_instances": "100000",
}


def docker(*args, check=True, binary=False, user=None):
    cmd = ["docker", *args]
    out = subprocess.run(cmd, capture_output=True, timeout=300)
    if check and out.returncode != 0:
        raise RuntimeError(f"{cmd}: {out.stderr.decode()}")
    return out.stdout if binary else out.stdout.decode()


def shell(script, check=True):
    """mysqld と同じ利用者でコンテナの中のコマンドを実行する。"""
    return docker("exec", "-u", "mysql", CONTAINER, "bash", "-c", script, check=check)


class Session:
    def __init__(self):
        self.proc = subprocess.Popen(
            ["docker", "exec", "-i", CONTAINER, "mysql", "-uroot", "-N", "-B", "--unbuffered", "--force"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def send(self, sql):
        self.proc.stdin.write(f"{sql};\nselect '{END}';\n".encode())
        self.proc.stdin.flush()

    def receive(self, allow_error=False):
        rows = []
        while True:
            line = self.proc.stdout.readline()
            if not line:
                raise ConnectionError(f"mysql client exited: {rows[-3:]}")
            text = line.decode(errors="replace").rstrip("\n")
            if text == END:
                return rows
            if text.startswith("ERROR ") and not allow_error:
                self.receive(allow_error=True)
                raise RuntimeError(text)
            rows.append(text.split("\t"))

    def q(self, sql, allow_error=False):
        self.send(sql)
        return self.receive(allow_error)

    def one(self, sql):
        return self.q(sql)[0][0]

    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=30)


def create_container():
    os.makedirs(CONF, exist_ok=True)
    docker("run", "-d", "--name", CONTAINER, "-e", "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
           "-v", f"{CONF}:/etc/mysql/conf.d", IMAGE)
    # 初期化が終わる前に再起動するとデータディレクトリが不完全になる
    wait_ready(tcp=True)


def remove_container():
    docker("rm", "-f", "-v", CONTAINER)


def write_conf(conf):
    merged = {**BASE_CONF, **conf}
    lines = ["[mysqld]"] + [k if v is None else f"{k}={v}" for k, v in merged.items() if v != "-"]
    with open(f"{CONF}/compare.cnf", "w") as f:
        f.write("\n".join(lines) + "\n")


def wait_ready(tcp=False, timeout=120):
    host = ["-h127.0.0.1"] if tcp else []
    limit = time.time() + timeout
    while time.time() < limit:
        out = subprocess.run(["docker", "exec", CONTAINER, "mysql", *host, "-uroot", "-N", "-e", "select 1"],
                             capture_output=True)
        if out.returncode == 0:
            return
        time.sleep(0.3)
    raise TimeoutError(docker("logs", "--tail", "20", CONTAINER))


def restart(**conf):
    """設定を書き換えて MySQL を起動し直し、接続を 1 つ返す。"""
    write_conf({k: str(v) for k, v in conf.items()})
    docker("stop", "-t", "120", CONTAINER)
    docker("start", CONTAINER)
    wait_ready(tcp=True)
    return Session()


def status(s, name):
    return int(s.one(f"select variable_value from performance_schema.global_status where variable_name='{name}'"))


def metrics(s, *names):
    listed = ",".join(f"'{n}'" for n in names)
    return {n: int(c) for n, c in s.q(
        f"select name, count from information_schema.innodb_metrics where name in ({listed})")}


def wait_until(cond, timeout=60, interval=0.2, what=""):
    limit = time.time() + timeout
    while time.time() < limit:
        if cond():
            return
        time.sleep(interval)
    raise TimeoutError(what)
