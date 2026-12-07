---
from:
  - 011_storage/007_lock/lock.md#ロック読み取りと更新・削除の探索
  - 011_storage/007_lock/lock.md#ステートメントごとに取るロック
at: READ COMMITTED では、どのレコードにも
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant E as ストレージエンジン
    S->>E: レコードを読む (取る行ロックのモードを渡す)
    alt UPDATE がクラスタ化インデックスを走査し、ほかのトランザクションがそのレコードをロックしている
        Note over S,E: UPDATE がクラスタ化インデックスを走査し、ほかのトランザクションがそのレコードをロックしているとき
        E-->>S: そのレコードの最後にコミットされた版 (ロックを待たない)
        alt 版が WHERE に合う
            S->>E: 版が WHERE に合えば、同じレコードを、ロックを取って読み直す
        else 合わない
            S->>E: 版が WHERE に合わなければ、ロックを待たずに次のレコードを読む
        end
    else それ以外
        Note over S,E: それ以外のとき
        E->>E: レコードロックを取る
        E-->>S: レコード
        opt サーバーが WHERE に合わないと判定した
            S->>E: WHERE に合わないと判定したら、そのレコードの行ロックの解放を求める
            E->>E: そのレコードに新しく取った行ロックを解放する
        end
    end
```
