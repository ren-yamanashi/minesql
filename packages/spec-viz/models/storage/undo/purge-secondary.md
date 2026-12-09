---
from:
  - 011_storage/006_undo/undo_log.md#パージ
  - 011_storage/006_undo/undo_log.md#パージ 2
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    S["クラスタ化<br/>インデックスの<br/>今の版から始める"] --> DM{"この版に<br/>削除マークが<br/>付いているか"}
    DM -- "いいえ" --> EQ{"この版の値から<br/>作ったセカンダリ<br/>インデックスの<br/>レコードが、<br/>消すレコードと<br/>照合順序で<br/>等しいか"}
    EQ -- "はい" --> K["消さない"]
    EQ -- "いいえ" --> V
    DM -- "はい" --> V{"この版の<br/>トランザクション ID<br/>が、パージ用の<br/>Read View から<br/>見えるか"}
    V -- "はい" --> DEL["消す"]
    V -- "いいえ" --> P{"undo ログから<br/>1 つ前の版を<br/>作れるか"}
    P -- "はい" --> NX["1 つ前の版に<br/>進む"]
    NX --> DM
    P -- "いいえ" --> DEL
```
