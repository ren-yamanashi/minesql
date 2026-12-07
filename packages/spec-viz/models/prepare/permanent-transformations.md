---
from:
  - 008_prepare/prepare.md#プリペアと実行の分離
---

```yaml
band:
  unit: item
  rows:
    - name: "移す前: 恒久的な変換をオプティマイザで行う"
      cells:
        - name: プリペア
        - name: 実行 1
          kind: optimizer
        - name: 実行 2
          kind: optimizer
        - name: 実行 3
          kind: optimizer
    - name: "移した後: 恒久的な変換をプリペアの最後で行う"
      cells:
        - name: プリペア
          kind: prepare
        - name: 実行 1
        - name: 実行 2
        - name: 実行 3
  kinds:
    optimizer:
      name: オプティマイザで恒久的な変換
    prepare:
      name: プリペアの最後で恒久的な変換
  brackets:
    - from: "移す前: 恒久的な変換をオプティマイザで行う > 実行 1"
      to: "移す前: 恒久的な変換をオプティマイザで行う > 実行 3"
      label: 実行ごとにやり直すか戻すかが要る
    - from: "移した後: 恒久的な変換をプリペアの最後で行う > プリペア"
      side: below
      label: 変換も 1 回で済む
```
