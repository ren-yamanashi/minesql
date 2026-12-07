---
from:
  - 011_storage/006_undo/undo_log.md#Read View
---

```yaml
ranges:
  axis: "レコードのトランザクション ID (Read View: 見えない下限 105、必ず見える上限 100、一覧 [100, 103])"
  length: 5
  rows:
    - name: トランザクション ID
      spans:
        - { from: 0, to: 1, name: "99", text: 上限より小さいので見える }
        - { from: 1, to: 2, name: "100", text: 一覧にあるので見えない }
        - { from: 2, to: 3, name: "101", text: 下限より小さく、一覧にないので見える }
        - { from: 3, to: 4, name: "103", text: 一覧にあるので見えない }
        - { from: 4, to: 5, name: "105", text: 下限以上なので見えない }
    - name: 上限と下限
      spans:
        - { from: 0, to: 1, name: 上限 100, text: より小さければ見える }
        - { from: 4, to: 5, name: 下限 105, text: 以上なら見えない }
    - name: 一覧
      spans:
        - { from: 1, to: 2, name: 一覧の 100 }
        - { from: 3, to: 4, name: 一覧の 103 }
```
