---
from:
  - 011_storage/006_undo/undo_log.md#パージ
  - 011_storage/006_undo/undo_log.md#パージ 2
---

```mermaid
sequenceDiagram
    participant T as コミット
    participant R1 as R1 の History List
    participant R2 as R2 の History List
    participant Q as 優先度付きの列
    participant P as コーディネーター
    Note over T,P: どの番号も、パージ用の Read View の下限より小さいとする
    T->>R1: 番号 10 の更新 undo ログを入れる
    T->>Q: R1 を順位 10 で入れる
    T->>R2: 番号 11 の更新 undo ログを入れる
    T->>Q: R2 を順位 11 で入れる
    T->>R1: 番号 12 の更新 undo ログを入れる (R1 は読む undo ログを持つので、列には入れない)
    P->>Q: 列の先頭の R1 (順位 10) を取り出す
    P->>R1: 最も古い番号 10 の undo ログを読む
    P->>Q: R1 を、次に古い番号 12 の順位で列に戻す
    P->>Q: 列の先頭の R2 (順位 11) を取り出す
    P->>R2: 番号 11 の undo ログを読む (次の undo ログがないので、R2 を列に戻さない)
    P->>Q: 列の先頭の R1 (順位 12) を取り出す
    P->>R1: 番号 12 の undo ログを読む (次の undo ログがないので、R1 を列に戻さない)
```
