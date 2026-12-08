export const REFRESH_MS = 60_000;

// Always serve the last completed snapshot, even while another read is running.
export function createRefresh(read, interval = REFRESH_MS, now = Date.now) {
  let pending, cached, lastStart = -Infinity, error;
  return function refresh(start = true) {
    if (start && !pending && now() - lastStart >= interval) {
      lastStart = now();
      pending = Promise.resolve().then(read).then(data => {
        cached = data;
        error = undefined;
      }).catch(e => { error = e; }).finally(() => { pending = undefined; });
    }
    return {cached, pending, error};
  };
}
