import { useState } from 'react'
import { payCharge } from '../api'
import { SendResult } from './SendResult'
import { useSend } from './useSend'

export function PayCodeForm({ payerAccountId, onTerminal }: { payerAccountId: string; onTerminal?: () => void }) {
  const [brCode, setBrCode] = useState('')
  const s = useSend((key) => payCharge(payerAccountId, brCode, key))

  return (
    <form onSubmit={(e) => { e.preventDefault(); s.send() }}>
      <h3>Pagar com copia e cola</h3>
      <label>Código PIX <textarea value={brCode} onChange={(e) => { setBrCode(e.target.value); s.edited() }} /></label>
      <button type="submit" disabled={s.pending}>Pagar</button>
      <SendResult s={s} onTerminal={onTerminal} />
    </form>
  )
}
