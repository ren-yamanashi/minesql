---
from:
  - 001_protocol/reference/message_spec.md#capability ネゴシエーション
  - 001_protocol/communication_flow.md#2. capability ネゴシエーション (任意)
at: "`CapabilitiesSet`: capability の変更を"
---

```mermaid
flowchart TD
    R["CapabilitiesSet<br/>を受け取る"] --> A{"認証前か"}
    A -- "いいえ" --> E["Error"]
    A -- "はい" --> N{"まだ見ていない<br/>capability が<br/>あるか"}
    N -- "はい" --> X{"その名前の<br/>capability が<br/>あるか"}
    X -- "いいえ" --> NX["Error (Capability '<名前>'<br/>doesn't exist)。<br/>すべての変更を破棄する"]
    X -- "はい" --> V{"その capability<br/>の変更が<br/>成功するか"}
    V -- "いいえ" --> VE["Error。<br/>すべての変更を破棄する"]
    V -- "はい" --> N
    N -- "いいえ" --> OK["Ok を返し、<br/>すべての変更を<br/>まとめて適用する"]
```
