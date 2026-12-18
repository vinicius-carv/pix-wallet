import { useEffect, useState } from 'react'
import { listWebhookDeliveries, type WebhookDelivery } from '../api'
import { eventLabel, statusLabel } from '../messages'

export function WebhookDeliveries({ merchantAccountId, refresh = 0 }: { merchantAccountId: string; refresh?: number }) {
  const [items, setItems] = useState<WebhookDelivery[] | null>(null)
  const [reconnecting, setReconnecting] = useState(false)

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout> | undefined
    const poll = async () => {
      try { const next = await listWebhookDeliveries(merchantAccountId); if (!stopped) { setItems(next); setReconnecting(false) } } catch { if (!stopped) setReconnecting(true) }
      if (!stopped) timer = setTimeout(poll, 5000)
    }
    poll()
    return () => { stopped = true; clearTimeout(timer) }
  }, [merchantAccountId, refresh])

  return (
    <section>
      <h3>Entregas do webhook</h3>
      {reconnecting && <p>Reconectando…</p>}
      {items?.length === 0 && <p>Nenhuma entrega</p>}
      <ul>
        {items?.map((d) => (
          <li key={d.deliveryId}>
            {eventLabel(d.eventType)} <span className="badge">{statusLabel(d.status)}</span> Tentativas: {d.attempts}
            {d.lastStatusCode != null && <> HTTP {d.lastStatusCode}</>}
            {d.lastError && <> {d.lastError}</>}
          </li>
        ))}
      </ul>
    </section>
  )
}
