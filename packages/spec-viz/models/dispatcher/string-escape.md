---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#ステートメントの組み立て (args の埋め込み)
---

```yaml
links:
  left:
    title: 7 種類のバイト
    items:
      - "0x00"
      - 改行 (0x0A)
      - 復帰 (0x0D)
      - "0x1A"
      - '`\`'
      - "`'`"
      - '`"`'
  right:
    title: \ で始まる 2 バイト
    items:
      - '`\0`'
      - '`\n`'
      - '`\r`'
      - '`\Z`'
      - '`\\`'
      - '`\''`'
      - '`\"`'
  lines:
    - left: "0x00"
      right: '`\0`'
    - left: 改行 (0x0A)
      right: '`\n`'
    - left: 復帰 (0x0D)
      right: '`\r`'
    - left: "0x1A"
      right: '`\Z`'
    - left: '`\`'
      right: '`\\`'
    - left: "`'`"
      right: '`\''`'
    - left: '`"`'
      right: '`\"`'
```
