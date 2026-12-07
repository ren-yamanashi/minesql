---
from:
  - 011_storage/002_page/tablespace_page.md#extent と空きの管理
at: fill では、ストレージエンジンが
---

```mermaid
flowchart TD
    A["fill: FREE リストを<br/>補う"] --> B{"フリーリミットが<br/>ファイルの<br/>大きさに<br/>達しているか"}
    B -- "はい" --> X["ファイルを伸ばす"]
    B -- "いいえ" --> I
    X --> I["フリーリミットから<br/>順に、一度に<br/>数 extent の<br/>extent 記述子を<br/>初期化し、<br/>フリーリミットを<br/>進める"]
    I --> D{"記述子ページを<br/>含む extent か"}
    D -- "はい" --> FF["先頭のページを<br/>使用中にして、<br/>FREE_FRAG<br/>リストへ<br/>登録する"]
    D -- "いいえ" --> FR["FREE リストへ<br/>追加する"]
```
