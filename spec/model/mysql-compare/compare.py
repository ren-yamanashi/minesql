"""モデルの項目が述べることを、動いている MySQL と比べる。

python3 mysql-compare/compare.py 011_storage/003_buffer             すべて比べ、どれも一致したら記録する
python3 mysql-compare/compare.py 011_storage/003_buffer lru dump    名前を挙げたものだけを比べ、記録しない
"""

import glob
import hashlib
import importlib
import json
import os
import subprocess
import sys
import time

import mysql_server as m
import report

HERE = os.path.dirname(os.path.abspath(__file__))
PACKAGE = os.path.dirname(HERE)


def go(*args):
    return subprocess.run(["go", *args], cwd=PACKAGE, check=True, capture_output=True, text=True).stdout


def scripts_digest(directory):
    digest = hashlib.sha256()
    for path in sorted(glob.glob(f"{HERE}/*.py") + glob.glob(f"{directory}/*.py")):
        with open(path, "rb") as f:
            digest.update(f.read())
    return digest.hexdigest()


def compare(directory, names):
    sys.path.insert(0, directory)
    m.create_container()
    try:
        importlib.import_module("pool").prepare()
        for name in names:
            print(f"== {name}", flush=True)
            started = time.time()
            importlib.import_module(f"check_{name}").run()
            print(f"-- {name}: {time.time() - started:.1f} 秒", flush=True)
    finally:
        m.remove_container()


def record(module, directory, digests):
    items = {item: digests[item] for item in report.compared()}
    with open(f"{directory}/compared.json", "w") as f:
        json.dump({"image": m.IMAGE, "items": items, "retried": report.retried}, f, ensure_ascii=False, indent=2)
        f.write("\n")
    go("run", "./cmd/spec-model", "compare", "set", f"models/{module}")


def main():
    module, *chosen = sys.argv[1:]
    directory = f"{HERE}/{module}"
    names = sorted(os.path.basename(path)[len("check_"):-len(".py")] for path in glob.glob(f"{directory}/check_*.py"))
    digests, scripts = json.loads(go("run", "./cmd/spec-model", "compare", "digests", f"models/{module}")), scripts_digest(directory)
    compare(directory, chosen or names)
    missed = report.mismatches()
    print(f"一致 {len(report.results) - len(missed)}、不一致 {len(missed)}、動かし直した比較 {len(report.retried)}")
    for r in missed:
        print(f"不一致: {' '.join(r.items)}\n    決まる値: {r.expected}\n    観測: {r.observed}")
    if missed:
        sys.exit(1)
    if chosen:
        return
    if scripts != scripts_digest(directory):
        sys.exit("比べている間にスクリプトが変わったので、記録しない")
    record(module, directory, digests)


if __name__ == "__main__":
    main()
