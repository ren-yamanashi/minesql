---
from:
  - 010_executor/executor.md#ソートバッファと一時ファイル
  - 010_executor/executor.md#ORDER BY と LIMIT
---

```yaml
ranges:
  axis: 塊が 40 個のときのマージ
  length: 40
  rows:
    - name: マージの前
      spans:
        - { from: 0, to: 40, name: 40 個の塊 }
    - name: 1 回目のマージ (6 個にする)
      spans:
        - { from: 0, to: 7, name: 塊 0〜6 }
        - { from: 7, to: 14, name: 塊 7〜13 }
        - { from: 14, to: 21, name: 塊 14〜20 }
        - { from: 21, to: 28, name: 塊 21〜27 }
        - { from: 28, to: 35, name: 塊 28〜34 }
        - { from: 35, to: 40, name: 塊 35〜39 }
    - name: 最後のマージ (6 ≤ 15)
      spans:
        - { from: 0, to: 40, name: 6 個を 1 回でマージして返す }
  brackets:
    - over: 塊 0〜6
      label: 塊が 15 個を超える間は、7 個ずつを 1 つの塊にマージし直す
    - over: 塊 35〜39
      label: 1 回のマージし直しの最後は、残りが 10 個以下になった時点で、残りを全部 1 つの塊にする
    - over: 6 個を 1 回でマージして返す
      label: 15 個以下になったら、全部を 1 回でマージして返す
```
