import { describe, expect, it } from "vite-plus/test";
import { fadedHex, neutralColor } from "./colors.ts";
import { withFadedPartners } from "./part-views.ts";
import type { C4Model } from "./types.ts";

describe("withFadedPartners", () => {
  const model = {
    colors: { m_storage: "#2563eb", m_tx: "#16a34a" },
    elements: [
      { fqn: "s.e", title: "ストレージエンジン", color: "m_storage" },
      { fqn: "s.e.lk", title: "ロック", color: "m_storage" },
      { fqn: "s.e.lk.q", title: "待機キュー", color: "m_storage" },
      { fqn: "s.e.bt", title: "B+Tree", color: "m_storage" },
      { fqn: "s.tx", title: "トランザクション", color: "m_tx" },
      { fqn: "s.ac", title: "アクセス" },
    ],
    relations: [],
    views: [
      {
        id: "storage_9",
        of: "s.e.lk",
        title: "ロック",
        page: "storage",
        direction: "TB",
        tag: "v_storage_9",
        include: [
          { fqn: "s.e" },
          { fqn: "s.e.lk" },
          { fqn: "s.e.lk.q" },
          { fqn: "s.e.bt" },
          { fqn: "s.tx" },
          { fqn: "s.ac" },
        ],
      },
      {
        id: "storage",
        title: "ストレージエンジン",
        direction: "TB",
        tag: "v_storage",
        include: [{ fqn: "s.e.lk" }, { fqn: "s.tx" }],
      },
    ],
  } as unknown as C4Model;

  it("draws faded, in the faded color of each one's own, the elements outside the part a view of a page is scoped to", () => {
    // WHEN
    const result = withFadedPartners(model);

    // THEN
    expect(result.views[0]?.include).toEqual([
      { fqn: "s.e" },
      { fqn: "s.e.lk" },
      { fqn: "s.e.lk.q" },
      { fqn: "s.e.bt", faded: "m_storage_faded" },
      { fqn: "s.tx", faded: "m_tx_faded" },
      { fqn: "s.ac", faded: "faded" },
    ]);
    expect(result.colors).toEqual({
      ...model.colors,
      m_storage_faded: fadedHex("#2563eb"),
      m_tx_faded: fadedHex("#16a34a"),
      faded: fadedHex(neutralColor),
    });
  });

  it("leaves as they are the views that are not scoped to a part of a page", () => {
    // WHEN
    const result = withFadedPartners(model);

    // THEN
    expect(result.views[1]).toBe(model.views[1]);
  });
});
