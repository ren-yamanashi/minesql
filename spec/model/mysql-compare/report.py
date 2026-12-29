"""比べた結果を、モデルの項目ごとに集める。"""

from collections import namedtuple

# item は項目の ID。項目の一部だけを比べたときは、ID の後ろに # と部分の名前を付ける (e.g. rules.lru-scan-action#rows.クリーンなブロック)
Result = namedtuple("Result", "items expected observed matched")

results = []
# 動かし直した項目から、1 回目の観測を引く
retried = {}


def add(items, operation, expected, observed, matched):
    """項目の述べることから決まる値と、MySQL で観測した値を比べた結果を足す。"""
    items = [items] if isinstance(items, str) else items
    results.append(Result(items, expected, observed, matched))
    print(f"[{'一致' if matched else '不一致'}] {' '.join(items)}\n    操作: {operation}\n    決まる値: {expected}\n    観測: {observed}", flush=True)


def twice(compare):
    """compare の結果に不一致があれば、1 回だけ動かし直し、2 回目の結果を採る。"""
    start = len(results)
    compare()
    missed = [r for r in results[start:] if not r.matched]
    if not missed:
        return
    print("-- 不一致があったので動かし直す", flush=True)
    retried.update({" ".join(r.items): r.observed for r in missed})
    del results[start:]
    compare()


def mismatches():
    return [r for r in results if not r.matched]


def compared():
    """比べた項目の ID を、部分の名前を除いて返す。"""
    return sorted({item.split("#")[0] for r in results for item in r.items})
