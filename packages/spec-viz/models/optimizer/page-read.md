---
from:
  - 009_optimizer/optimizer.md#コストモデル
at: "`P(n) = n × r × 0.25"
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 280}}}%%
    N["読む n ページ"] -->|"割合 r"| M["メモリ上の分: n × r × 0.25"]
    N -->|"割合 1 − r"| D["ディスクの分: n × (1 − r) × 1.0"]
    M --> P["P(n) = n × r × 0.25<br/>+ n × (1 − r) × 1.0"]
    D --> P
```
