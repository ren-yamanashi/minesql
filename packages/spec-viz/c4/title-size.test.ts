import { describe, expect, it } from "vite-plus/test";
import { titleSize } from "./title-size.ts";

describe("titleSize", () => {
  it("keeps a title of two short lines at the smallest size", () => {
    expect(titleSize("コネクションハンドラー")).toBe("xsmall");
    expect(titleSize("ACL")).toBe("xsmall");
  });

  it("takes the next size for a title too long for two lines of the smallest", () => {
    expect(titleSize("クライアント (MySQL Shell など)")).toBe("small");
  });

  it("takes the largest size for a title too long for two lines of the others", () => {
    expect(titleSize("SHA256 パスワードキャッシュ (認証の構成要素)")).toBe("medium");
    expect(titleSize("アカウント管理ステートメントと GRANT / REVOKE の SQL コマンドの実行")).toBe("medium");
  });
});
