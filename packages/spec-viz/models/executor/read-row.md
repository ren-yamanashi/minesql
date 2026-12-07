---
from:
  - 010_executor/executor.md#実行計画とイテレータ
  - 010_executor/executor.md#イテレータのツリーと 1 行ずつの読み取り
---

```mermaid
sequenceDiagram
    participant C as SQL コマンドの実行
    participant F as フィルタ (d > 0)
    participant R as 等値検索 (a = 1)
    participant G as ストレージエンジン
    participant P as デリゲート
    C->>F: 初期化する
    F->>R: 初期化する
    loop 終わりかエラーまで
        C->>F: 読む
        loop 条件が真の行を読むまで
            F->>R: 読む
            R->>G: 境界の操作で検索する
            G-->>R: t の行バッファを埋める
            R-->>F: 行を読めた
            F->>F: d > 0 を評価する
        end
        F-->>C: 行を読めた
        C->>P: t の行バッファの値で select list の式を評価した 1 行を送る
    end
    R-->>F: 終わり
    F-->>C: 終わり
    C->>P: 結果の終わりを送る
```
