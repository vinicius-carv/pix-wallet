import { useState } from 'react'
import { createCharge, type Charge } from '../api'
import { useSubmission } from '../idempotency'
import { errorText, needsEdit, RETRY_HINT } from '../messages'
import { toCents } from '../money'

// Empty is omitted; a plain integer is sent as a number; anything else is sent as typed so the backend rejects it.
const typedNumber = (s: string) => {
  const t = s.trim()
  return t === '' ? undefined : /^-?\d+$/.test(t) && Number.isSafeInteger(Number(t)) ? Number(t) : t
}

export function ChargeForm({ merchantAccountId, onCreated }: { merchantAccountId: string; onCreated?: () => void }) {
  const sub = useSubmission()
  const [amount, setAmount] = useState('')
  const [description, setDescription] = useState('')
  const [expiry, setExpiry] = useState('')
  const [charge, setCharge] = useState<Charge | null>(null)
  const [error, setError] = useState<unknown>(null)
  const [pending, setPending] = useState(false)
  const [copied, setCopied] = useState<string | null>(null)

  const edit = (set: (v: string) => void) => (e: React.ChangeEvent<HTMLInputElement>) => { set(e.target.value); sub.reset(); setError(null) }

  async function submit(e: React.FormEvent) {
    e.preventDefault()
    setPending(true)
    setError(null)
    try {
      setCharge(await createCharge(merchantAccountId, toCents(amount), description, typedNumber(expiry), sub.retry()))
      sub.reset()
      onCreated?.()
    } catch (err) {
      setError(err) // submitting again reuses the key until a field is edited
    } finally {
      setPending(false)
    }
  }

  async function copy(text: string) {
    try { await navigator.clipboard.writeText(text); setCopied('Copiado') } catch { setCopied('Não foi possível copiar') }
  }

  return (
    <section>
      <form onSubmit={submit}>
        <h3>Nova cobrança</h3>
        <label>Valor <input value={amount} onChange={edit(setAmount)} /></label>
        <label>Descrição <input value={description} onChange={edit(setDescription)} /></label>
        <label>Validade (minutos) <input value={expiry} onChange={edit(setExpiry)} /></label>
        <button type="submit" disabled={pending}>Criar cobrança</button>
      </form>
      {error != null && <p role="alert" className="error">{errorText(error)}</p>}
      {needsEdit(error) && <p>{RETRY_HINT}</p>}
      {charge && (
        <div>
          <img alt="QR Code" src={`/api/payments/charges/${charge.chargeId}/qr.png`} width={200} height={200} />
          <p>Copia e cola:</p>
          <code>{charge.brCode}</code>
          <button type="button" onClick={() => copy(charge.brCode)}>Copiar</button>
          {copied && <span role="status">{copied}</span>}
        </div>
      )}
    </section>
  )
}
