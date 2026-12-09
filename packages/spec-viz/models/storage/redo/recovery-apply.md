---
from:
  - 011_storage/010_recovery/recovery.md#redo ログの適用
  - 011_storage/005_redo/redo_log.md#クラッシュリカバリとの接点
---

```mermaid
flowchart TD
    A["2 つのチェックポイントの欄のうち、<br/>新しい方を選ぶ"] --> B["その欄のチェックポイントの LSN から<br/>redo ログを読む"]
    B --> C{"redo ログレコードの開始 LSN が、<br/>ページの Page LSN 以上か"}
    C -- "はい" --> D["そのレコードをページに適用する"]
    C -- "いいえ" --> E["適用しない"]
```
