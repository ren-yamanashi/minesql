---
from:
  - 011_storage/009_ddl/ddl.md#方式の判定
at: VARCHAR の長さの変更が INPLACE にならない条件は
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["MODIFY COLUMN で VARCHAR の最大のバイト数を変える"] --> A{"最大のバイト数を<br/>縮めるか"}
    A -- "はい" --> C["COPY"]
    A -- "いいえ" --> B{"最大のバイト数が<br/>255 バイト以下から<br/>256 バイト以上に変わるか<br/>(長さを表すバイト数が変わる)"}
    B -- "はい" --> C
    B -- "いいえ" --> I["INPLACE で、定義の長さだけを書き換える"]
```
