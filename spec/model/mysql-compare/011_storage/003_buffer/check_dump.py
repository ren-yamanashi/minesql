"""LRU リストのページ ID の書き出しと読み戻しを比べる。"""

import re
import threading
import time
from collections import Counter

import mysql_server as m
import pool as p
from report import add


def ids(name="ib_buffer_pool"):
    return m.shell(f"cat {m.DATADIR}/{name}").split("\n")[:-1]


def state(s, kind):
    return s.one("select variable_value from performance_schema.global_status "
                 f"where variable_name='Innodb_buffer_pool_{kind}_status'")


def request(s, kind, done="completed"):
    before = state(s, kind)
    # 状態の文には秒までの時刻しか入らないので、同じ秒に 2 回要求すると変わったことが分からない
    time.sleep(1.1)
    s.q(f"set global innodb_buffer_pool_{kind}_now=ON")
    m.wait_until(lambda: state(s, kind) != before and done in state(s, kind), 60, what=f"{kind}: {state(s, kind)}")


def head(s):
    return [f"{b.space},{b.page}" for b in p.lru(s)]


def check_dump_now(s):
    # 初めの要求は、要求の処理に使うページをバッファプールに入れて並びを変えるので、1 度捨てる
    head(s)
    request(s, "dump")
    before = head(s)
    request(s, "dump")
    after, lines = head(s), ids()
    n = len(before) * 25 // 100
    add("flows.dump-at-shutdown#steps.write-incomplete",
        "`innodb_buffer_pool_dump_now` で書き出し、前後の `INNODB_BUFFER_PAGE_LRU` の並びと、ファイルの行の並びを比べる",
        f"LRU リストの長さ {len(before)} の 25% の {n} 行で、先頭からの並びと同じ",
        f"{len(lines)} 行。書き出しの前後で並びは{'同じ' if before == after else '違う'}、ファイルと先頭からの並びは{'同じ' if lines == before[:len(lines)] else '違う'}",
        len(lines) == n and lines == before[:n])
    bad = [x for x in lines if not re.fullmatch(r"\d+,\d+", x)]
    add("rules.dump-file#notes.1",
        "書き出したファイルの全行を、数字 + カンマ + 数字の形と比べる", "すべての行がこの形",
        f"{len(lines)} 行のうち違う形は {len(bad)} 行 (e.g. `{lines[0]}`)", not bad and len(lines) > 0)
    request(s, "load")
    add("rules.no-online-dump",
        "`SET GLOBAL innodb_buffer_pool_dump_now = ON` と `innodb_buffer_pool_load_now = ON` を実行し、状態変数で終わりを待つ", "どちらも終わる",
        f"「{state(s, 'dump').split(' at ')[0]}」、「{state(s, 'load').split(' at ')[0]}」", "completed" in state(s, "dump") and "completed" in state(s, "load"))
    s.q("set global innodb_buffer_pool_filename='cmp_pool_ids'")
    request(s, "dump")
    add("rules.dump-file#statement",
        "既定の名前のファイルと、`innodb_buffer_pool_filename` を変えて書き出したファイルがデータディレクトリにあるかを調べる", "どちらもある",
        f"`ib_buffer_pool` {len(lines)} 行、`cmp_pool_ids` {len(ids('cmp_pool_ids'))} 行", len(lines) > 0 and len(ids("cmp_pool_ids")) > 0)
    # 名前を変える先がディレクトリだと、最後の段だけが失敗し、途中のファイルが残る
    m.shell(f"mkdir -p {m.DATADIR}/cmp/dump_dir/x")
    s.q("set global innodb_buffer_pool_filename='cmp/dump_dir'")
    request(s, "dump", "Cannot")
    left = ids("cmp/dump_dir.incomplete")
    add("rules.dump-write-order",
        "書き出し先の名前と同じディレクトリを先に作り、名前を変える段を失敗させて、残るファイルを読む",
        "`.incomplete` の付いたファイルに全行が残る", f"`dump_dir.incomplete` に {len(left)} 行。状態は「{state(s, 'dump').split(':')[0]}」",
        len(left) == len(head(s)) * 25 // 100)
    s.q("set global innodb_buffer_pool_filename='ib_buffer_pool'")


def check_shutdown_and_startup(s, leaves):
    # 埋まっていると、終了の処理の間にページクリーナーが末尾を空けて長さが変わるので、埋めずに終了する
    p.read_ids(s, "big", [x.read_id for x in leaves[8000:9500]])
    before = head(s)
    s.close()
    s = m.restart(innodb_buffer_pool_load_at_startup="ON")
    lines = ids()
    n = len(before) * 25 // 100
    common = len(set(lines) & set(before[:n]))
    add(["rules.dump#then", "responsibilities.dump-restore#text"],
        "LRU リストの並びを控えてから MySQL を終了し、`ib_buffer_pool` を読む。終了の処理もページを読むので、並びの一致は上の書き出しの行で確かめ、ここでは数と重なりを見る",
        f"控えた長さ {len(before)} の 25% の {n} 行 (±1%)、控えた先頭側と 95% 以上が重なる", f"{len(lines)} 行、重なりは {common} 行",
        abs(len(lines) - n) <= n // 100 and common >= n * 95 // 100)
    m.wait_until(lambda: "completed" in state(s, "load"), 60)
    now = set(head(s))
    missing = Counter(x.split(",")[0] for x in lines if x not in now)
    # 一時テーブルスペースは起動のたびに作り直すので、前のページは存在しない
    names = dict(s.q("select space, name from information_schema.innodb_tablespaces"))
    gone = {k: v for k, v in missing.items() if k in names and int(k) < 4243767290}
    space = p.space_id(s, "big")
    in_big = set(lines) & {f"{space},{y.page}" for y in leaves}
    thread = s.one("select count(*) from performance_schema.threads where name='thread/innodb/buf_dump_thread'")
    add(["rules.restore#then", "responsibilities.dump-restore#cases.1", "flows.restore-at-startup#steps.read-page"],
        "`innodb_buffer_pool_load_at_startup` を ON にして起動し、読み戻しが終わったあとに、ファイルの各行のページが LRU リストにあるかを調べる。"
        "`performance_schema.threads` で専用のスレッドを数える", "すべてのページがある。専用のスレッドが 1 つある",
        f"{len(lines)} ページのうち {len(lines) - missing.total()} ページがある (うち `cmp.big` のリーフページは {len(in_big)}、ないページの内訳は {dict(missing) or 'なし'})。`buf_dump_thread` は {thread}",
        not gone and thread == "1")
    s.close()


def check_load(leaves):
    """LRU リストが 512 ブロック未満なら読んだ順に先頭へ入るので、並びから読んだ順が分かる。"""
    s = m.restart(innodb_buffer_pool_size="16M", innodb_read_ahead_threshold=0)
    p.wait_clean(s)
    s.q("update cmp.small set v=repeat('l', 4900) where id=1")
    m.wait_until(lambda: len(p.lru(s)) <= 257, 30)
    time.sleep(3)
    big, small = p.space_id(s, "big"), p.space_id(s, "small")
    want = [(big, x.page) for x in leaves[9000:9080]] + [(small, x.page) for x in p.leaves("small")[200:280]]
    lines = [f"{a},{b}" for a, b in sorted(want, reverse=True)]
    lines.insert(40, "4000000,5")
    m.shell(f"printf '%s\\n' {' '.join(lines)} > {m.DATADIR}/cmp_load_ids")
    s.q("set global innodb_buffer_pool_filename='cmp_load_ids'")
    request(s, "load")
    order = [(b.space, b.page) for b in reversed(p.lru(s)) if (b.space, b.page) in set(want)]
    add(["rules.restore#then", "flows.restore-at-startup#steps.sort"],
        "2 つのテーブルの 160 ページの ID を大きい順に書いたファイルを置き、`innodb_buffer_pool_load_now` で読み戻す。"
        "LRU リストが 512 ブロック未満で、読んだページが先頭に入る状態にして、並びから読んだ順を調べる",
        "160 ページを、テーブルスペース ID、ページ番号の小さい順に読む", f"{len(order)} ページ、小さい順に{'並ぶ' if order == sorted(order) else '並ばない'}",
        len(order) == 160 and order == sorted(want))
    add(["rules.restore#notes.1", "flows.restore-at-startup#steps.is-space-open"], "同じファイルに、存在しないテーブルスペース 4000000 の行を混ぜる",
        "エラーにならず、残りの 160 ページを読む", f"{len(order)} ページを読み、状態は「{state(s, 'load').split(' at ')[0]}」",
        len(order) == 160 and "completed" in state(s, "load"))
    absent = [(big, x.page) for x in leaves[9100:9150]]
    lines = [f"{a},{b}" for a, b in absent] + ["broken"]
    m.shell(f"printf '%s\\n' {' '.join(lines)} > {m.DATADIR}/cmp_broken_ids")
    s.q("set global innodb_buffer_pool_filename='cmp_broken_ids'")
    request(s, "load", "Error parsing")
    read = {(b.space, b.page) for b in p.lru(s)} & set(absent)
    add(["rules.restore#notes.6", "flows.restore-at-startup#steps.is-file-readable"],
        "バッファプールに無い 50 ページの ID の後ろに、ページ ID ではない行を 1 つ書いたファイルを置き、`innodb_buffer_pool_load_now` で読み戻す",
        "1 ページも読まない", f"{len(read)} ページを読み、状態は「{state(s, 'load').split(' ')[0]}」", not read)
    s.close()


def check_pace(leaves):
    """I/O 容量を 100 にして 500 ページを読むと、100 ページごとに 5 回確かめ、1 回目は時刻を控えるだけになる。"""
    s = m.restart(innodb_io_capacity=100, innodb_read_ahead_threshold=0)
    p.wait_clean(s)
    big = p.space_id(s, "big")

    def load(first):
        lines = [f"{big},{x.page}" for x in leaves[first:first + 500]]
        m.shell(f"printf '%s\\n' {' '.join(lines)} > {m.DATADIR}/cmp_pace_ids")
        s.q("set global innodb_buffer_pool_filename='cmp_pace_ids'")
        before = state(s, "load")
        time.sleep(1.1)
        started = time.time()
        s.q("set global innodb_buffer_pool_load_now=ON")
        m.wait_until(lambda: state(s, "load") != before and "completed" in state(s, "load"), 60, 0.02)
        return time.time() - started

    alone = load(9000)
    other, stop = m.Session(), threading.Event()

    def update():
        while not stop.is_set():
            # 値が変わらない更新は、ほかの処理に数えられない
            other.q("update cmp.small set v=if(v like 'a%', repeat('b', 4900), repeat('a', 4900)) where id=2")

    # 100 ページは数ミリ秒で読み終わるので、状態を調べる合間の更新では、確かめる時点までに 1 件も済まないことがある
    updater = threading.Thread(target=update)
    updater.start()
    try:
        busy = load(10000)
    finally:
        stop.set()
        updater.join()
    add("rules.restore-pace",
        "`innodb_io_capacity` を 100 にして、500 ページを `innodb_buffer_pool_load_now` で読み戻す時間を、別の接続で更新を続ける場合と何もしない場合で測る",
        "更新を続けると、100 ページごとの 5 回の確かめのうち 2 回目からの 4 回で 1 秒ずつ待ち、4 秒以上 5 秒未満かかる。何もしなければ 1 秒未満",
        f"更新を続けると {busy:.1f} 秒、何もしなければ {alone:.1f} 秒", 4 <= busy < 5 and alone < 1)
    other.close()
    s.close()


def check_one_page():
    """行ロックの記録はバッファプールのブロックを使うので、行ロックを増やして LRU リストを 100 未満にする。"""
    s = m.restart(innodb_buffer_pool_size="5M", innodb_buffer_pool_dump_pct=1, innodb_read_ahead_threshold=0)
    s.q("set global innodb_buffer_pool_filename='cmp_one_page'")
    lockers, length = [], len(p.lru(s))
    for i in range(400):
        if length < 95:
            break
        if i % 60 == 0:
            lockers.append(m.Session())
            lockers[-1].q("begin")
        first = i % 60 * 1000
        lockers[-1].q(f"select count(v) from cmp.big where id > {first} and id <= {first + 1000} for share")
        length = int(s.one("select database_pages from information_schema.innodb_buffer_pool_stats"))
    request(s, "dump")
    lines = ids("cmp_one_page")
    after = int(s.one("select database_pages from information_schema.innodb_buffer_pool_stats"))
    add(["rules.dump#notes.1", "flows.dump-at-shutdown#steps.count"],
        f"5 MiB のバッファプールで行ロックを増やして LRU リストを短くし、`innodb_buffer_pool_dump_pct` = 1 で書き出す (書き出しのあとの長さは {after})",
        "長さが 100 未満なら 1 行", f"長さ {after} で {len(lines)} 行", after < 100 and len(lines) == 1)
    for x in lockers:
        x.q("rollback")
        x.close()
    s.close()


def run():
    leaves = p.leaves("big", 21000)
    s = m.restart()
    p.read_ids(s, "big", [x.read_id for x in leaves[2000:5000]])
    check_dump_now(s)
    check_shutdown_and_startup(s, leaves)
    check_load(leaves)
    check_pace(leaves)
    check_one_page()
