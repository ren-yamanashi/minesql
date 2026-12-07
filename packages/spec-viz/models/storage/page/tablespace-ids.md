---
from:
  - 011_storage/002_page/tablespace_page.md#テーブルスペース
---

```yaml
ranges:
  axis: テーブルスペース ID (4 バイト)
  length: 32
  rows:
    - name: 新しいテーブルスペース
      spans:
        - { from: 0, to: 7 }
    - name: 一時テーブルスペース
      spans:
        - { from: 7, to: 11, name: 400000 個 }
    - name: undo テーブルスペース
      spans:
        - { from: 11, to: 25, name: 127 × 400000 個, text: "0xFFFFFFF0 − 127 × 400000 から 0xFFFFFFEF まで" }
    - name: redo ログと特別な ID
      spans:
        - { from: 25, to: 32, name: 0xFFFFFFF0 以上 }
    - name: "0xFFFFFFFD: 一時テーブルスペース"
      apart: true
      spans:
        - { at: 30 }
    - name: "0xFFFFFFFE: ディクショナリ用の共有テーブルスペース"
      spans:
        - { at: 31 }
    - name: "0xFFFFFFFF: 無効"
      spans:
        - { at: 32 }
  brackets:
    - over: 400000 個
      label: 一時テーブルスペースの ID の範囲は予約だけを残し、使わない
    - over: 127 × 400000 個
      label: undo テーブルスペースは、番号 (1〜127) ごとに 400000 個の ID を持つ
```
