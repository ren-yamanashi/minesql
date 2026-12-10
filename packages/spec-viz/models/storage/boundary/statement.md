---
from:
  - 011_storage/001_boundary/storage_boundary.md#ステートメントの実行
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブル
  - 011_storage/001_boundary/storage_boundary.md#担うこと
replaces: 011_storage/001_boundary/storage_boundary.md#ステートメントの実行
---

```mermaid
sequenceDiagram
    participant S as 内部セッション
    participant P as プリペア
    participant E as エグゼキュータ
    participant G as ストレージエンジン
    loop ステートメントごと
        P->>G: テーブルを開く (定義を渡す)
        alt 内部形式を保持していない
            G->>G: 定義から内部形式を組み立てる
        else 前に組み立てた内部形式を保持している
            G->>G: 保持していた内部形式を使う
        end
        G-->>P: 開いたテーブル
        S->>G: ステートメントの始まりを知らせる (トランザクションに結びつける)
        E->>G: 走査・検索する / 行を書く
        G-->>E: 行 (サーバーの行形式)
        S->>G: ステートメントの終わりを知らせる
        S->>G: テーブルを閉じる
        G->>G: 開いたテーブルを解放する
        G->>G: 内部形式は次に開くときのために保持する
        Note over S,G: トランザクションの外なら、内部セッションがここでコミットを指示する
    end
```
