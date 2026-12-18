import { useEffect, useState } from 'react'
import { listCharges, refundCharge, type Charge } from '../api'
import { useSubmission } from '../idempotency'
import { errorText, needsEdit, RETRY_HINT, statusLabel } from '../messages'
import { centsToInput, formatBRL, toCents } from '../money'

function Refund({ charge, onDone }: { charge: Charge; onDone: () => void }) {
  const sub = useSubmission()
  const [amount, setAmount] = useState(centsToInput(charge.refundableCents)) // backend-computed default
  const [follow, setFollow] = useState(true) // follow the backend default until the user types or an attempt fails
  const [error, setError] = useState<unknown>(null)
  const [pending, setPending] = useState(false)

  useEffect(() => { if (follow && !pending) setAmount(centsToInput(charge.refundableCents)) }, [charge.refundableCents, follow, pending])

  async function submit(e: React.FormEvent) {
    e.preventDefault()
    setPending(true)
    setError(null)
    try {
      await refundCharge(charge.chargeId, toCents(amount), sub.retry())
      sub.reset()
      setFollow(true)
      onDone()
    } catch (err) {
      setFollow(false) // a retry must resend the same amount under the same key
      setError(err)
    } finally {
      setPending(false)
    }
  }

  return (
    <form onSubmit={submit}>
      <input aria-label="Valor a devolver" value={amount} onChange={(e) => { setAmount(e.target.value); setFollow(false); sub.reset(); setError(null) }} />
      <button type="submit" disabled={pending}>Devolver</button>
      {error != null && <span role="alert" className="error">{errorText(error)}</span>}
      {needsEdit(error) && <span> {RETRY_HINT}</span>}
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
            {c.refundableCents > 0 && <Refund key={c.chargeId} charge={c} onDone={() => setTick((n) => n + 1)} />}
          </li>
        ))}
      </ul>
    </section>
  )
}
