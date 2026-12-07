---
from:
  - 011_storage/002_page/tablespace_page.md#extent と空きの管理
at: fill では、ストレージエンジンが
---

```mermaid
flowchart TD
    A["fill: FREE リストを補う"] --> B{"フリーリミットがファイルの大きさに達しているか"}
    B -- "はい" --> X["ファイルを伸ばす"]
    B -- "いいえ" --> I
    X --> I["フリーリミットから順に extent 記述子を初期化し、フリーリミットを進める (一度に数 extent)"]
    I --> D{"記述子ページを含む extent か"}
    D -- "はい" --> FF["先頭のページを使用中にして、FREE_FRAG リストへ登録する"]
    D -- "いいえ" --> FR["FREE リストへ追加する"]
```
