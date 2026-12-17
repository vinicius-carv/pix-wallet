import { useEffect, useState } from 'react'
import { listCharges, refundCharge, type Charge } from '../api'
import { useSubmission } from '../idempotency'
import { errorText, statusLabel } from '../messages'
import { centsToInput, formatBRL, toCents } from '../money'

function Refund({ charge, onDone }: { charge: Charge; onDone: () => void }) {
  const sub = useSubmission()
  const [amount, setAmount] = useState(centsToInput(charge.refundableCents)) // backend-computed default
  const [error, setError] = useState<string | null>(null)
  const [pending, setPending] = useState(false)

  async function submit(e: React.FormEvent) {
    e.preventDefault()
    setPending(true)
    setError(null)
    try { await refundCharge(charge.chargeId, toCents(amount), sub.retry()); sub.reset(); onDone() } catch (err) { setError(errorText(err)) } finally { setPending(false) }
  }

  return (
    <form onSubmit={submit}>
      <input aria-label="Valor a devolver" value={amount} onChange={(e) => { setAmount(e.target.value); sub.reset(); setError(null) }} />
      <button type="submit" disabled={pending}>Devolver</button>
      {error && <span role="alert" className="error">{error}</span>}
    </form>
  )
}

export function ChargeList({ merchantAccountId, refresh = 0 }: { merchantAccountId: string; refresh?: number }) {
  const [items, setItems] = useState<Charge[] | null>(null)
  const [tick, setTick] = useState(0)
  const [reconnecting, setReconnecting] = useState(false)

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout> | undefined
    const poll = async () => {
      try { const next = await listCharges(merchantAccountId); if (!stopped) { setItems(next); setReconnecting(false) } } catch { if (!stopped) setReconnecting(true) } // keep the last list, try again
      if (!stopped) timer = setTimeout(poll, 2000)
    }
    poll()
    return () => { stopped = true; clearTimeout(timer) }
  }, [merchantAccountId, refresh, tick])

  return (
    <section>
      <h3>Cobranças</h3>
      {reconnecting && <p>Reconectando…</p>}
      {items?.length === 0 && <p>Nenhuma cobrança</p>}
      <ul>
        {items?.map((c) => (
          <li key={c.chargeId}>
            {c.description} - {formatBRL(c.amountCents)} <span className="badge">{statusLabel(c.status)}</span>
            {' '}Devolvido: {formatBRL(c.refundedCents)}
            {c.refundableCents > 0 && <Refund key={c.refundableCents} charge={c} onDone={() => setTick((n) => n + 1)} />}
          </li>
        ))}
      </ul>
    </section>
  )
}
