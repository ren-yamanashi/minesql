---
from:
  - 007_acl/acl.md#初期アカウント
---

```yaml
band:
  unit: char
  rows:
    - name: 初期アカウントのパスワード (12 文字)
      cells:
        - name: 1〜8 文字目
          size: 8
          kind: any
          text: 4 種類を合わせた集合から乱数で選ぶ
        - name: 残り 4 文字
          kind: lower
          text: 小文字がまだなければ小文字から、あれば 4 種類を合わせた集合から選ぶ
        - name: 残り 3 文字
          kind: digit
          text: 数字がまだなければ数字から、あれば 4 種類を合わせた集合から選ぶ
        - name: 残り 2 文字
          kind: symbol
          text: 記号がまだなければ記号から、あれば 4 種類を合わせた集合から選ぶ
        - name: 最後
          kind: upper
          text: 大文字がまだなければ大文字から、あれば 4 種類を合わせた集合から選ぶ
  kinds:
    any:
      name: 4 種類から選ぶ
    lower:
      name: まだなければ小文字
    digit:
      name: まだなければ数字
    symbol:
      name: まだなければ記号
    upper:
      name: まだなければ大文字
  brackets:
    - from: 残り 4 文字
      to: 最後
      side: below
      label: 4 種類の全てを 1 文字以上含むように選び直す
  above:
    - 長さは 12 文字で
    - 小文字
    - 記号
    - 大文字
    - 数字
```
