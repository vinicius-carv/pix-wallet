import { useState } from 'react'
import { ApiError, type Accepted } from '../api'
import { useSubmission } from '../idempotency'
import { errorText, needsEdit } from '../messages'

/** Runs a money-moving call with one Idempotency-Key per submission; any edit starts a new submission. */
export function useSend(run: (key: string) => Promise<Accepted>) {
  const sub = useSubmission()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState<unknown>(null)
  const [transferId, setTransferId] = useState<string | null>(null)

  async function send() {
    setPending(true)
    setError(null)
    setTransferId(null)
    try {
      const r = await run(sub.retry())
      setTransferId(r.transferId)
      sub.reset()
    } catch (e) {
      setError(e)
    } finally {
      setPending(false)
    }
  }

  return {
    pending, transferId, send,
    error: error ? errorText(error) : null,
    needsEdit: needsEdit(error),
    canRetry: !!error && (!(error instanceof ApiError) || error.status >= 500),
    edited: () => { if (pending) return; sub.reset(); setError(null) },
  }
}
