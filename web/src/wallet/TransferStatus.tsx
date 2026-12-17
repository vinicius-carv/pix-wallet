import { useEffect, useState } from 'react'
import { getTransfer, type Transfer } from '../api'
import { statusLabel } from '../messages'

export function TransferStatus({ transferId, onTerminal }: { transferId: string; onTerminal?: () => void }) {
  const [t, setT] = useState<Transfer | null>(null)

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout>
    const poll = async () => {
      try {
        const next = await getTransfer(transferId)
        if (stopped) return
        setT(next)
        if (next.terminal) return onTerminal?.()
      } catch { /* keep polling */ }
      timer = setTimeout(poll, 1000)
    }
    poll()
    return () => { stopped = true; clearTimeout(timer) }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [transferId])

  return <p>{t?.terminal ? statusLabel(t.status) : `Acompanhando transferência ${transferId}...`}</p>
}
