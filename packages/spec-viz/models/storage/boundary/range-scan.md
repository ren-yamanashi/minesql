---
from:
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブル
  - 011_storage/001_boundary/storage_boundary.md#担うこと
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブルへの操作
at: エグゼキュータは、キーで探す操作と
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant G as ストレージエンジン
    opt インデックスの条件を使う
        S->>G: インデックスの条件を渡す (インデックスと条件)
    end
    S->>G: 使うインデックスを決める (インデックス)
    S->>G: キーで探す (キーか、その前方のカラム、探し方)
    G-->>S: 見つけた行
    loop 範囲の終わりまで
        S->>G: 次の行を読む (または前の行を読む)
        alt インデックスの条件か、行を受け取るバッファを渡した
            G->>G: 行のキーを範囲の終わりのキーと比べる
            G-->>S: 範囲の中なら行、範囲の終わりを越えた行で読むのを止めて終わり
        else どちらも渡していない
            G-->>S: 行
            S->>S: 行のキーを範囲の終わりのキーと比べる
        end
    end
```
