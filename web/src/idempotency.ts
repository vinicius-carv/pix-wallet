import { useMemo } from 'react'

/** One Idempotency-Key per submission: retry() reuses it, reset() starts a new submission. */
export function useSubmission() {
  return useMemo(() => {
    let key = crypto.randomUUID()
    return { retry: () => key, reset: () => { key = crypto.randomUUID() } }
  }, [])
}
