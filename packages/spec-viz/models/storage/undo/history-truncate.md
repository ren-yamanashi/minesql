---
from:
  - 011_storage/006_undo/undo_log.md#パージ
  - 011_storage/006_undo/undo_log.md#パージ 2
---

```mermaid
sequenceDiagram
    participant S as ストレージエンジン
    participant H as R1 の History List
    participant C as undo ログ C のページ
    Note over S,C: 位置は (トランザクション番号 20、undo ログレコードの番号 3)。History List は古い順に A (番号 12)、B (15)、C (20)、D (25)
    S->>H: A は番号 12 が位置より小さいので外す。状態がパージを待つで、ページの最後のヘッダーなので segment ごと解放する
    S->>H: B は番号 15 が位置より小さいので外す。状態が取っておくなので、外すだけにする
    S->>C: C は番号 20 が位置と等しいので、ページを先頭から空ける。先頭ページ (レコードの番号 0、1) は最初のレコードの位置をログの末尾まで進める
    S->>C: 2 枚目 (レコードの番号 2) は番号 3 より小さいレコードだけを持つので解放する
    S->>C: 3 枚目 (レコードの番号 3、4) は番号 3 を持つので空けない
    S->>H: D は番号 25 が位置より大きいので止める
```
