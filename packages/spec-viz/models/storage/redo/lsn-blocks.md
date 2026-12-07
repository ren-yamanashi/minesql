---
from:
  - 011_storage/005_redo/redo_log.md#LSN
  - 011_storage/005_redo/redo_log.md#構成要素
  - 011_storage/005_redo/redo_log.md#redo ログファイル
---

```yaml
ranges:
  axis: LSN (8192 から 8832 まで。並びの順だけを描き、長さの比は描かない)
  length: 120
  rows:
    - name: 最初のファイル
      spans:
        - { from: 0, to: 120, name: 最初のファイルが受け持つ範囲, text: LSN 8192 から }
    - name: ログブロック (512 バイト)
      spans:
        - { from: 0, to: 70, name: 先頭の LSN が 8192 のログブロック, text: ブロック番号 17、エポック番号 1 }
        - { from: 70, to: 120, name: 次のログブロック, text: 先頭の LSN は 8704 }
    - name: ログブロックのヘッダーとチェックサム
      spans:
        - { from: 0, to: 16, name: ヘッダー, text: 12 バイト }
        - { from: 52, to: 70, name: チェックサム, text: 4 バイト }
        - { from: 70, to: 86, name: 次のヘッダー, text: 12 バイト }
    - name: 600 バイトの mini-transaction
      apart: true
      spans:
        - { from: 16, to: 52, name: 496 バイト, text: 開始 LSN 8204 から }
        - { from: 86, to: 108, name: 104 バイト, text: 終了 LSN 8820 まで }
  brackets:
    - over: 最初のファイルが受け持つ範囲
      label: 最初のファイルが受け持つ範囲は、LSN 8192 (= 16 × 512) から始まる
    - over: 496 バイト
      label: 600 バイトのうち、496 バイトは LSN 8192 のログブロックに入る
    - over: 104 バイト
      label: 残りの 104 バイトは次のログブロックに入る
```
