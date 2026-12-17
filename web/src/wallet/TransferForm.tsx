import { useState } from 'react'
import { transfer } from '../api'
import { toCents } from '../money'
import { SendResult } from './SendResult'
import { useSend } from './useSend'

export function TransferForm({ payerAccountId, onTerminal }: { payerAccountId: string; onTerminal?: () => void }) {
  const [pixKey, setPixKey] = useState('')
  const [amount, setAmount] = useState('')
  const s = useSend((key) => transfer(payerAccountId, pixKey, toCents(amount), key))

  return (
    <form onSubmit={(e) => { e.preventDefault(); s.send() }}>
      <h3>Transferir por chave</h3>
      <label>Chave PIX <input value={pixKey} onChange={(e) => { setPixKey(e.target.value); s.edited() }} /></label>
      <label>Valor <input value={amount} onChange={(e) => { setAmount(e.target.value); s.edited() }} /></label>
      <button type="submit" disabled={s.pending}>Transferir</button>
      <SendResult s={s} onTerminal={onTerminal} />
    </form>
  )
}
