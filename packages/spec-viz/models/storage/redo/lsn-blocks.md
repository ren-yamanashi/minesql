---
from:
  - 011_storage/005_redo/redo_log.md#LSN
  - 011_storage/005_redo/redo_log.md#構成要素
  - 011_storage/005_redo/redo_log.md#redo ログファイル
---

```yaml
ranges:
  axis: LSN (8192 から 8832 まで)
  length: 640
  rows:
    - name: ログブロック (512 バイト)
      spans:
        - { from: 0, to: 512, name: 先頭の LSN が 8192 のログブロック, text: ブロック番号 17、エポック番号 1 }
        - { from: 512, to: 640, name: 次のログブロック, text: 先頭の LSN は 8704 }
    - name: ログブロックのヘッダー (12 バイト) とチェックサム (4 バイト)
      spans:
        - { from: 0, to: 12 }
        - { from: 508, to: 524 }
    - name: 600 バイトの mini-transaction
      apart: true
      spans:
        - { from: 12, to: 508, name: 496 バイト, text: 開始 LSN 8204 から }
        - { from: 524, to: 628, name: 104 バイト, text: 終了 LSN 8820 まで }
  brackets:
    - over: 先頭の LSN が 8192 のログブロック
      label: 最初のファイルが受け持つ範囲は、LSN 8192 (= 16 × 512) から始まる
    - over: 496 バイト
      label: 600 バイトのうち、496 バイトは LSN 8192 のログブロックに入る
    - over: 104 バイト
      label: 残りの 104 バイトは次のログブロックに入る
```
