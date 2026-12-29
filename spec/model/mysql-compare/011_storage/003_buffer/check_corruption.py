"""壊れたページを読んだときの動きと、二重書き込みファイルの写しからの修復を比べる。"""

import re
import time

import mysql_server as m
import pool as p
from check_write_order import LIST_FILE, dblwr_pages
from report import add

FILE = f"{m.DATADIR}/cmp/broken.ibd"
JUNK = "head -c 4096 /dev/zero | tr '\\0' 'X'"


def break_page(no):
    """ページの中ほどの 4096 バイトだけを書き換え、途中で止まった書き込みと同じ形にする。"""
    m.shell(f"{JUNK} | dd of={FILE} bs=4096 seek={no * 4 + 2} conv=notrunc status=none")


def page(no):
    return m.docker("exec", m.CONTAINER, "bash", "-c", f"tail -c +{no * p.PAGE + 1} {FILE} | head -c {p.PAGE}", binary=True)


def log_since(started):
    return m.docker("logs", "--since", str(int(started)), m.CONTAINER) + m.subprocess.run(
        ["docker", "logs", "--since", str(int(started)), m.CONTAINER], capture_output=True).stderr.decode(errors="replace")


def running():
    return m.docker("inspect", "-f", "{{.State.Running}}", m.CONTAINER).strip() == "true"


def check_read():
    s = m.restart()
    p.create_table(s, "broken", 300)
    p.wait_clean(s)
    s.close()
    s = m.restart()
    leaf = p.leaves("broken")[50]
    m.shell(f"cp {FILE} {m.DATADIR}/cmp_broken.copy")
    break_page(leaf.page)
    started = time.time()
    try:
        s.send(f"select id, length(v) from cmp.broken where id={leaf.read_id}")
        answer = " ".join("\t".join(r) for r in s.receive(allow_error=True))
    except ConnectionError as e:
        found = re.search(r"ERROR \d+ \(\w+\)[^']*", str(e))
        answer = found.group(0) if found else "応答がないまま接続が切れた"
    time.sleep(2)
    alive, log = running(), log_since(started)
    fatal = next((x for x in log.split("\n") if "Unable to read page" in x), "")
    tries = log.count("Database page corruption on disk")
    if not alive:
        m.docker("start", m.CONTAINER)
        m.wait_ready(tcp=True)
    m.shell(f"cat {m.DATADIR}/cmp_broken.copy > {FILE}")
    s = m.restart()
    back = s.q(f"select length(v) from cmp.broken where id={leaf.read_id}")
    s.close()
    print(f"    元に戻したあとの読み取り: {back}")
    add(["responsibilities.provide-page#cases.3", "responsibilities.provide-page#cases.4", "responsibilities.provide-page#cases.5"],
        "バッファプールにないリーフページの途中の 4096 バイトをデータファイルの中で書き換え、そのページの行を SELECT する",
        "100 回やり直してから、サーバーが止まる (初めの 1 回を足して、破損の記録は 101 回)",
        f"SELECT の結果は「{answer[:120]}」。サーバーは{'動き続けた' if alive else '停止した'}。エラーログには破損の記録が {tries} 回あり、"
        f"停止の直前は「{fatal[fatal.find('Unable'):].split('. ')[0]}」", not alive and tries == 101 and "after 100 attempts" in fatal)


def check_repair():
    s = m.restart(innodb_io_capacity=100, innodb_io_capacity_max=100)
    space = p.space_id(s, "broken")
    leaves = p.leaves("broken")
    s.q(f"update cmp.broken set v=repeat('m', {p.ROW_BYTES}) where id between {leaves[10].first_id} and {leaves[14].read_id}")
    p.wait_clean(s)
    s.q("set global innodb_idle_flush_pct=0")
    time.sleep(2)
    # チェックポイントより後にこのテーブルの redo ログを残し、クラッシュリカバリがデータファイルを開くようにする
    s.q(f"update cmp.broken set v=repeat('n', {p.ROW_BYTES}) where id >= {leaves[40].first_id}")
    copies = {no: raw for _, sp, no, raw in dblwr_pages(LIST_FILE) if sp == space}
    dirty = {b.page for b in p.lru(s) if b.space == space and b.oldest}
    target = next(x for x in leaves if x.page in copies and x.page not in dirty and page(x.page) == copies[x.page])
    good = page(target.page)
    break_page(target.page)
    broken = page(target.page) != good
    started = time.time()
    m.docker("kill", m.CONTAINER)
    s.proc.wait(timeout=30)
    m.docker("start", m.CONTAINER)
    m.wait_ready(tcp=True)
    repaired = page(target.page) == good
    lines = [x for x in log_since(started).split("\n") if "doublewrite" in x.lower() or "dblwr" in x.lower()]
    s = m.Session()
    row = s.q(f"select length(v) from cmp.broken where id={target.read_id}")
    s.close()
    add(["rules.recover-from-copy", "relations.recovery-doublewrite", "rationales.copy-first#because.2"],
        f"書き出しが済んで写しが `{LIST_FILE}` に残るページの途中の 4096 バイトをデータファイルの中で書き換え、`docker kill` で止めて起動し直す",
        "データファイルのページが書き換える前と同じに戻り、行を読める",
        f"書き換えたあとは前と{'違い' if broken else '同じ'}、起動し直したあとは前と{'同じ' if repaired else '違う'}。行の長さ {row[0][0]}"
        + (f"。ログは「{lines[0][lines[0].rfind(']') + 2:][:110]}」" if lines else ""), broken and repaired and row == [[str(p.ROW_BYTES)]])


def run():
    check_read()
    check_repair()
