"""TLA+ の記述を TLC で検査する。

python3 tla/check.py    どの .cfg も、.cfg が述べるとおりの結果になることを確かめる

.cfg の 1 行目が `\\* Expect: <TLC の出す文>` なら、その違反が見つかることを確かめる (規則を外すと性質が破れることを示す)。無ければ、違反が無いことを確かめる。
"""

import hashlib
import os
import re
import subprocess
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
# 公開の後に差し替えられても気づけるように、ハッシュとダイジェストで固定する
JAR_URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
JAR_SHA256 = "660e7b331afbf57249801377f8352d12d953c838bf94e1dedd6b4c42bc6766c8"
JAVA = "eclipse-temurin@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b"
# data/ は git に入らない
JAR = HERE / "data" / "tla2tools.jar"
NO_ERROR = "Model checking completed. No error has been found."


def is_expected_jar():
    return JAR.exists() and hashlib.sha256(JAR.read_bytes()).hexdigest() == JAR_SHA256


def fetch_jar():
    if is_expected_jar():
        return
    JAR.parent.mkdir(exist_ok=True)
    urllib.request.urlretrieve(JAR_URL, JAR)
    if not is_expected_jar():
        sys.exit(f"{JAR_URL} does not have the expected SHA-256")


def check(cfg):
    first = cfg.read_text().splitlines()[0]
    expected = first.removeprefix("\\* Expect: ") if first.startswith("\\* Expect: ") else NO_ERROR
    module = cfg.stem.split("-")[0]
    done = subprocess.run(
        ["docker", "run", "--rm", "--network", "none", "-v", f"{JAR.parent}:/jar:ro", "-v", f"{cfg.parent}:/spec:ro", "-w", "/spec", JAVA,
         "java", "-XX:+UseParallelGC", "-cp", "/jar/tla2tools.jar", "tlc2.TLC", "-deadlock", "-metadir", "/tmp/tlc", "-config", cfg.name, module],
        capture_output=True, text=True)
    states = re.findall(r"[\d,]+ states generated, [\d,]+ distinct states found", done.stdout)
    return cfg, expected, expected in done.stdout, states[-1:], done.stdout + done.stderr


def main():
    cfgs = sorted(HERE.glob("**/*.cfg"))
    if not cfgs:
        sys.exit("no .cfg was found")
    fetch_jar()
    with ThreadPoolExecutor(os.cpu_count() // 2 or 1) as pool:
        results = list(pool.map(check, cfgs))
    for cfg, expected, matched, states, log in results:
        print(f"{'ok' if matched else 'FAILED'}: {os.path.relpath(cfg, HERE)}: {expected} {' '.join(states)}")
        if not matched:
            print(log)
    sys.exit(not all(matched for _, _, matched, _, _ in results))


if __name__ == "__main__":
    main()
