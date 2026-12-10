---
from:
  - 011_storage/001_boundary/storage_boundary.md#トランザクション
  - 011_storage/001_boundary/storage_boundary.md#担うこと
at: Consistent Read (ロックを取らない読み取り)
outside:
  R: external
---

```mermaid
flowchart LR
    R["サーバーが読み取りを要求する"] --> Q{"FOR UPDATE / FOR SHARE か、更新・削除の対象の探索か"}
    Q -->|"はい: ロック読み取り (共有か排他かはサーバーが要求する)"| L["読んだレコードに行ロックを取る"]
    Q -->|"いいえ: Consistent Read (ロックを取らない読み取り)"| V["Read View に従って行の版を選ぶ"]
```
