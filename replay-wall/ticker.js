/**
 * Runs `run()` every `everyMs`, never two at once (a tick that finds the previous run still going is skipped).
 * stop() waits for the run in progress and returns every result; a run that throws is recorded as { ok: false, error }.
 */
export function startChecks({ everyMs, run }) {
  const results = [];
  let inFlight = null;
  let stopped = false;
  const tick = () => {
    if (stopped || inFlight) return;
    inFlight = (async () => {
      try { results.push(await run()); } catch (err) { results.push({ ok: false, error: err.message }); } finally { inFlight = null; }
    })();
  };
  const timer = setInterval(tick, everyMs);
  return { stop: async () => { stopped = true; clearInterval(timer); await inFlight; return results; } };
}
