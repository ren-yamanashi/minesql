---
from:
  - 011_storage/006_undo/undo_log.md#undo テーブルスペースの切り捨て
  - 011_storage/006_undo/undo_log.md#MySQL の設計の要点
states:
  active: 印なし
  marked: 印あり (新しいトランザクションに割り当てない)
  truncating: 切り捨ての開始を専用のファイルに記録した
---

```mermaid
stateDiagram-v2
    [*] --> active
    active --> marked: History List から外すときに、上限を超えた
    marked --> truncating: 中の undo ログがすべてパージされる
    truncating --> truncating: 起動時に開始の記録だけが残っていれば、切り捨てをやり直す
    truncating --> active: 古いファイルを消し、新しいテーブルスペース ID でファイルを作り直し、切り捨ての終わりを記録して印を外す
```
