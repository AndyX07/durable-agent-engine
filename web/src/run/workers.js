// Each worker keeps one colour everywhere on the page, so a task that moves to
// another worker visibly changes colour. worker-1 … worker-8 get the palette
// in order; any other name hashes to a slot.
const PALETTE = ['#2563eb', '#d97706', '#059669', '#9333ea', '#db2777', '#0891b2', '#65a30d', '#4f46e5'];

export function workerColor(workerId) {
  if (!workerId) return null;
  const numbered = /(\d+)$/.exec(workerId);
  const slot = numbered ? Number(numbered[1]) - 1 : hash(workerId);
  return PALETTE[((slot % PALETTE.length) + PALETTE.length) % PALETTE.length];
}

function hash(text) {
  let value = 0;
  for (const char of text) value = (value * 31 + char.charCodeAt(0)) | 0;
  return value;
}
