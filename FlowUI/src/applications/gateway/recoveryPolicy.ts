export type Mode = 'RECORD' | 'TOPIC';
export type IdSource = 'JSON_POINTER' | 'HEADER' | 'KAFKA_KEY';
export type RecoveryPolicy = {
  deduplication: Mode;
  idSource: IdSource | null;
  idSelector: string | null;
  initialDelayMs: number;
  maxDelayMs: number;
  reviewAfterMs: number;
};
export type Bounds = { minDelayMs: number; maxDelayMs: number; maxReviewAfterMs: number; defaults: RecoveryPolicy };
export type Draft = Omit<RecoveryPolicy, 'initialDelayMs' | 'maxDelayMs' | 'reviewAfterMs'> & {
  initialDelayMs: string; maxDelayMs: string; reviewAfterMs: string;
};

export function toDraft(p: RecoveryPolicy): Draft {
  return { ...p, initialDelayMs: String(p.initialDelayMs), maxDelayMs: String(p.maxDelayMs), reviewAfterMs: String(p.reviewAfterMs) };
}

export function toPolicy(d: Draft, b: Bounds): RecoveryPolicy {
  const numbers = [d.initialDelayMs, d.maxDelayMs, d.reviewAfterMs].map(value => {
    if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value))) throw new Error('Enter whole millisecond values.');
    return Number(value);
  });
  const [initialDelayMs, maxDelayMs, reviewAfterMs] = numbers;
  if (initialDelayMs < b.minDelayMs || initialDelayMs > maxDelayMs || maxDelayMs > b.maxDelayMs ||
      maxDelayMs > reviewAfterMs || reviewAfterMs > b.maxReviewAfterMs)
    throw new Error('Delays must satisfy minimum ≤ initial ≤ maximum ≤ review deadline, within server limits.');
  const idSource = d.deduplication === 'RECORD' ? null : d.idSource;
  const idSelector = idSource === 'HEADER' || idSource === 'JSON_POINTER' ? d.idSelector ?? '' : null;
  if (d.deduplication === 'TOPIC' && !idSource) throw new Error('Choose an identity source.');
  if (idSelector !== null && (!idSelector.trim() || idSelector.length > 512)) throw new Error('Enter a valid identity selector (1–512 characters).');
  if (idSource === 'JSON_POINTER' && (!idSelector?.startsWith('/') || /~(?![01])/.test(idSelector)))
    throw new Error('Enter an RFC 6901 JSON pointer, such as /paymentId.');
  return { deduplication: d.deduplication, idSource, idSelector, initialDelayMs, maxDelayMs, reviewAfterMs };
}

export function resetDraft(current: RecoveryPolicy, defaults: RecoveryPolicy, identityLocked: boolean): Draft {
  return toDraft(identityLocked ? { ...defaults, deduplication: current.deduplication, idSource: current.idSource, idSelector: current.idSelector } : defaults);
}
