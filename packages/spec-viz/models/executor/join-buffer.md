---
from:
  - 010_executor/executor.md#結合バッファ
  - 010_executor/executor.md#構成要素
---

```mermaid
classDiagram
    class 結合バッファ {
        <<結合を実行する間だけ存在する>>
        内部表の行
        ハッシュ表
        収まらない行の塊を書く一時ファイル
        置き場: サーバーの一時ディレクトリ
    }
```
