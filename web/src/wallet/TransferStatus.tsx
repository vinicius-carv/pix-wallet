import { useEffect, useState } from 'react'
import { ApiError, getTransfer, type Transfer } from '../api'
import { codeLabel, errorText, statusLabel } from '../messages'

export function TransferStatus({ transferId, onTerminal }: { transferId: string; onTerminal?: () => void }) {
  const [t, setT] = useState<Transfer | null>(null)
  const [error, setError] = useState<string | null>(null) // 4xx: polling stopped
  const [reconnecting, setReconnecting] = useState(false)

  useEffect(() => {
    let stopped = false
    let failures = 0
    let timer: ReturnType<typeof setTimeout> | undefined
    const rearm = (ms: number) => { if (!stopped) timer = setTimeout(poll, ms) }
    const poll = async () => {
      try {
        const next = await getTransfer(transferId)
        if (stopped) return
        failures = 0
        setReconnecting(false)
        setT(next)
        if (next.terminal) return onTerminal?.()
        rearm(1000)
      } catch (e) {
        if (stopped) return
        if (e instanceof ApiError && e.status < 500) return setError(errorText(e))
        failures++
        setReconnecting(true)
        rearm(Math.min(1000 * 2 ** failures, 10000)) // backoff on network errors and 5xx
      }
    }
    poll()
    return () => { stopped = true; clearTimeout(timer) }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [transferId])

  if (error) return <p role="alert" className="error">{error}</p>
  if (!t?.terminal) {
    return <p>{reconnecting ? 'Reconectando…' : `Acompanhando transferência ${transferId}...`}</p>
  }
  const status = statusLabel(t.status)
  const reason = t.failureReason ? codeLabel(t.failureReason) : null
  return <p>{status}{reason && reason !== status ? ` - ${reason}` : ''}</p>
}
