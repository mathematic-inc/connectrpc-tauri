export function toAsyncIterable<T>(items: Iterable<T>): AsyncGenerator<T> {
  // An async generator, because Connect's request pipeline calls `throw` on
  // the source to propagate errors and rejects an iterator without one.
  return (async function* () {
    for (const item of items) {
      yield await Promise.resolve(item);
    }
  })();
}
