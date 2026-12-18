import { useState } from 'react'
import { deposit } from '../api'
import { toCents } from '../money'
import { SendResult } from './SendResult'
import { useSend } from './useSend'

export function DepositForm({ accountId, onTerminal }: { accountId: string; onTerminal?: () => void }) {
  const [amount, setAmount] = useState('')
  const s = useSend((key) => deposit(accountId, toCents(amount), key))

  return (
    <form onSubmit={(e) => { e.preventDefault(); s.send() }}>
      <h3>Depositar (simulado)</h3>
      <label>Valor <input value={amount} onChange={(e) => { setAmount(e.target.value); s.edited() }} /></label>
      <button type="submit" disabled={s.pending}>Depositar</button>
      <SendResult s={s} onTerminal={onTerminal} />
    </form>
  )
}
