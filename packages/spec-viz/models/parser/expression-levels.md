---
from:
  - 005_parser/reference/sql_parser_spec.md#式の規則
---

```mermaid
flowchart LR
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    expr["expr<br/>(論理演算)"] --> bool_pri["bool_pri<br/>(比較)"] --> predicate["predicate<br/>(IN / BETWEEN / LIKE など)"] --> bit_expr["bit_expr<br/>(算術・ビット演算)"] --> simple_expr["simple_expr<br/>(項)"]
```
