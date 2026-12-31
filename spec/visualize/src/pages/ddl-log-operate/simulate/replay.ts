import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { KINDS, type LogRecord, type Name, NAMES, recordsOf, replayedOf } from "../server";
import type { Trace } from "./trace";

type Applied = { text: string; note: string; rules?: RuleRef[]; isSkipped?: boolean };

const nameOf = (path = ""): Name => {
  const name = NAMES.find((one) => one === path);
  if (name === undefined) throw new Error(`no table has the name ${path}`);
  return name;
};

function freeTree(trace: Trace, { space, index }: LogRecord): Applied {
  const { files } = trace.server;
  const text = "B+Tree の解放を再生する";
  const isThere = files.some((file) => file.space === space && file.trees.some((tree) => tree.index === index));
  if (!isThere) return { text, note: "ルートのページのインデックス ID が合わない。もう解放してあるので、何もしない" };
  trace.set({
    files: files.map((file) =>
      file.space === space ? { ...file, trees: file.trees.filter((tree) => tree.index !== index) } : file,
    ),
  });
  return {
    text,
    note: `ルートのページのインデックス ID が ${index} で、記録と合う。B+Tree のページをすべて解放する`,
    rules: [{ rule: "replay-free-tree" }],
  };
}

function deleteFile(trace: Trace, { space, oldPath }: LogRecord): Applied {
  const { files, failsNextDelete, phase } = trace.server;
  const text = "ファイルの削除を再生する";
  if (!files.some((file) => file.space === space)) return { text, note: `${oldPath} は無いので、何も変わらない` };
  if (failsNextDelete) {
    trace.set({
      files: files.map((file) => (file.space === space ? { ...file, isLeft: true } : file)),
      failsNextDelete: false,
    });
    return {
      text,
      note: `${oldPath} を消せず、ファイルが残る`,
      // At the startup no statement waits for the replay
      rules: phase === "starting" ? [] : [{ rule: "replay-failure" }],
    };
  }
  trace.set({ files: files.filter((file) => file.space !== space) });
  return { text, note: `${oldPath} を消す` };
}

function renameFile(trace: Trace, { space, newPath = "" }: LogRecord): Applied {
  const { files } = trace.server;
  const text = "ファイルの名前の変更を再生する";
  if (files.some((file) => file.space === space && file.name === newPath))
    return { text, note: `ファイルの名前は ${newPath} のままなので、何も変わらない` };
  trace.set({ files: files.map((file) => (file.space === space ? { ...file, name: newPath } : file)) });
  return { text, note: `ファイルの名前を ${newPath} に戻す` };
}

function deleteMetadata(trace: Trace, { table = 0 }: LogRecord): Applied {
  const { metadata } = trace.server;
  const text = "動的メタデータの控えの削除を再生する";
  if (!metadata.includes(table)) return { text, note: `控えにテーブル ${table} の行は無いので、何も変わらない` };
  trace.set({ metadata: metadata.filter((one) => one !== table) });
  return { text, note: `控えから、テーブル ${table} の行を消す` };
}

function restoreFormat(trace: Trace, { kind, table, newPath }: LogRecord): Applied {
  const { formats, phase } = trace.server;
  const text = `${kind}を再生する`;
  if (phase === "starting")
    return {
      text,
      note: "内部形式はメモリにだけあり、起動した時点で無い。何もしない",
      rules: [{ rule: "replay-format-at-startup" }],
      isSkipped: true,
    };
  if (kind === "内部形式の破棄") {
    trace.set({ formats: formats.filter((one) => one.table !== table) });
    return { text, note: `${newPath} の内部形式を破棄する` };
  }
  const name = nameOf(newPath);
  const isSame = formats.some((one) => one.table === table && one.name === name);
  trace.set({ formats: formats.map((one) => (one.table === table ? { ...one, name } : one)) });
  return {
    text,
    note: isSame ? `内部形式の名前は ${name} のままなので、何も変わらない` : `内部形式の名前を ${name} に戻す`,
  };
}

const APPLY: Record<LogRecord["kind"], (trace: Trace, record: LogRecord) => Applied> = {
  "B+Tree の解放": freeTree,
  ファイルの削除: deleteFile,
  ファイルの名前の変更: renameFile,
  動的メタデータの控えの削除: deleteMetadata,
  内部形式の名前の変更: restoreFormat,
  内部形式の破棄: restoreFormat,
};

/** Carries out what the newest record says, which stays in the log. */
export function applyNewest(trace: Trace): LogRecord {
  const { phase, ddl } = trace.server;
  const log = replayedOf(trace.server);
  const record = log.toSorted((one, other) => other.id - one.id)[0];
  const { rules = [], isSkipped = false, ...applied } = APPLY[record.kind](trace, record);
  const isDrop = ddl?.statement.kind === "drop" && record.kind === "ファイルの削除";
  const contents: RuleRef = { rule: "record-contents", part: `rows.${KINDS.indexOf(record.kind) + 1}` };
  trace.show({
    ...applied,
    note: `記録 ${record.id}: ${applied.note}`,
    path: phase === "starting" ? visits("startup", "replay-ddl") : isDrop ? visits("drop-table", "delete-file") : [],
    rules: [...(log.length > 1 ? [{ rule: "replay-order" }] : []), ...(isSkipped ? [] : [contents]), ...rules],
    focus: {
      records: [record.id],
      files: record.space === undefined ? [] : [record.space],
      formats: record.newPath === undefined || record.table === undefined ? [] : [record.table],
    },
  });
  return record;
}

/** Removes the record that was carried out. */
export function removeRecord(trace: Trace, { id, kind, space }: LogRecord): void {
  const log = trace.server.log.filter((one) => one.id !== id);
  const isFailed =
    kind === "ファイルの削除" && trace.server.files.some((file) => file.space === space && file.isLeft === true);
  trace.set({ log });
  const { thread, phase, other } = trace.server;
  const left = replayedOf(trace.server).length;
  const kept = phase === "starting" ? 0 : recordsOf(trace.server, other.thread).length;
  const rest = [
    left === 0 ? "再生する記録は、もう無い" : `${kept > 0 ? `スレッド ${thread} の` : ""}残る記録は ${left} 件`,
    ...(kept > 0 ? [`スレッド ${other.thread} の記録 ${kept} 件は、DDL ログに残す`] : []),
  ].join("。");
  trace.show({
    text: "別のトランザクションで、再生した記録を消してコミットする",
    note: isFailed ? `再生に失敗した記録も消すので、ファイルの削除をやり直さない。${rest}` : rest,
    rules: [{ rule: "replay-one-by-one" }],
  });
}
