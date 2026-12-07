---
from:
  - 008_prepare/prepare.md#カラム参照と式
at: select list の項目の結果のカラム名は
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["select list の項目の<br/>結果のカラム名を決める"] --> A{"別名があるか"}
    A -- "はい" --> RA["別名"]
    A -- "いいえ" --> C{"項目がカラム参照か"}
    C -- "はい" --> RC["SQL に書かれたとおりのカラム名<br/>(SELECT t.A FROM t は A)"]
    C -- "いいえ" --> L{"項目が文字列リテラルか"}
    L -- "はい" --> RL["リテラルの中身の文字列<br/>(SELECT 'abc' は abc)"]
    L -- "いいえ" --> RE["SQL に書かれた式の文字列をそのまま使う<br/>(SELECT a  +  1 は a  +  1)"]
```
