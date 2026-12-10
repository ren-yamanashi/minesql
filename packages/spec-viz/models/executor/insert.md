---
from:
  - 010_executor/executor.md#INSERT
  - 010_executor/executor.md#実行計画とイテレータ
outside:
  D: storage
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    V["SQL コマンドの実行が<br/>VALUES の 1 組を取る"] --> L["カラムの並びの左から順に<br/>式を評価して、<br/>行バッファのカラムに書く"]
    L --> M{"カラムの並びにないカラムのうち、<br/>AUTO_INCREMENT でない<br/>ものがあるか"}
    M -- "はい" --> ER1["既定値を持たないので、<br/>ステートメントを止める<br/>(ER_NO_DEFAULT_FOR_FIELD)"]
    M -- "いいえ" --> A{"AUTO_INCREMENT のカラムに<br/>次の値が要るか<br/>(カラムの並びにない、<br/>または 0 を指定した)"}
    A -- "はい" --> N["ストレージエンジンに<br/>次の値を求めて書く"]
    A -- "いいえ" --> W
    N --> W["行をストレージエンジンに書く"]
    W --> D{"ストレージエンジンが<br/>重複キーのエラーを返したか"}
    D -- "はい" --> ER2["クライアントへエラーを返す"]
    D -- "いいえ" --> NX{"次の組があるか"}
    NX -- "はい" --> V
    NX -- "いいえ" --> R["書いた行数を影響行数にする"]
```
