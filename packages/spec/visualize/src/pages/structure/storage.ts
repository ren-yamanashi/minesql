/** Values kept in the browser by diagram id, under one key of localStorage. */
export function createStore<Value>(key: string) {
  const readAll = (): Record<string, Value> => JSON.parse(localStorage.getItem(key) ?? "{}");
  return {
    read: (id: string): Value | undefined => readAll()[id],
    write: (id: string, value: Value | undefined): void => {
      localStorage.setItem(key, JSON.stringify({ ...readAll(), [id]: value }));
    },
  };
}
