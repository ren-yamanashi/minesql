---
from:
  - 011_storage/006_undo/undo_log.md#History List
  - 011_storage/006_undo/undo_log.md#undo ログ
  - 011_storage/006_undo/undo_log.md#MySQL の設計の要点
---

```yaml
band:
  unit: item
  rows:
    - name: History List (ファイル上の双方向リスト)
      chain: true
      cells:
        - { name: base node, size: 1, kind: segment }
        - { name: 最も新しい更新 undo ログ, size: 2, kind: log }
        - { name: 次に新しい更新 undo ログ, size: 2, kind: log }
        - { name: …, size: 1, kind: log, pale: true, dashed: true }
        - { name: 最も古い更新 undo ログ, size: 2, kind: log }
  kinds:
    segment:
      name: ロールバックセグメントのヘッダー
    log:
      name: undo ログヘッダーの node
  brackets:
    - { from: 最も新しい更新 undo ログ, side: above, style: label, label: コミットで先頭に入れる }
    - { from: 最も古い更新 undo ログ, side: above, style: label, label: パージは古い側から読む }
```
