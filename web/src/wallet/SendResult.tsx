import { RETRY_HINT } from '../messages'
import { TransferStatus } from './TransferStatus'
import type { useSend } from './useSend'

export function SendResult({ s, onTerminal }: { s: ReturnType<typeof useSend>; onTerminal?: () => void }) {
  return (
    <>
      {s.error && <p role="alert" className="error">{s.error}</p>}
      {s.needsEdit && <p>{RETRY_HINT}</p>}
      {s.canRetry && <button type="button" onClick={s.send} disabled={s.pending}>Tentar novamente</button>}
      {s.transferId && <TransferStatus transferId={s.transferId} onTerminal={onTerminal} />}
    </>
  )
}
