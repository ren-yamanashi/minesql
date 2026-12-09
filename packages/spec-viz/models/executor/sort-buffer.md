---
from:
  - 010_executor/executor.md#ソートバッファと一時ファイル
  - 010_executor/executor.md#構成要素
---

```mermaid
classDiagram
    class ソートバッファと一時ファイル {
        ソートが溜める行
        収まらないときに塊を書く一時ファイル
        置き場: サーバーの一時ディレクトリ
    }
```
