---
from:
  - 011_storage/005_redo/redo_log.md#redo ログファイル
---

```yaml
band:
  unit: item
  rows:
    - name: ファイルヘッダー (512 バイトのブロックが 4 つ)
      cells:
        - { name: ブロック 0, size: 1, text: 形式の識別子、ログの UUID、ファイルが受け持つ最初の LSN、作成者、フラグ }
        - { name: ブロック 1, size: 1, kind: checkpoint }
        - { name: ブロック 2, size: 1, text: 暗号化の情報 }
        - { name: ブロック 3, size: 1, kind: checkpoint }
  kinds:
    checkpoint:
      name: チェックポイントの欄 (交互に書く)
```
