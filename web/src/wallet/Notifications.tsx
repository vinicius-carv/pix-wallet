import { useEffect, useState } from 'react'
import { listNotifications, type Notification } from '../api'
import { codeLabel, notificationLabel } from '../messages'
import { formatBRL } from '../money'

export function Notifications({ accountId }: { accountId: string }) {
  const [items, setItems] = useState<Notification[] | null>(null)
  const [reconnecting, setReconnecting] = useState(false)

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout> | undefined
    const poll = async () => {
      try { const next = await listNotifications(accountId); if (!stopped) { setItems(next); setReconnecting(false) } } catch { if (!stopped) setReconnecting(true) }
      if (!stopped) timer = setTimeout(poll, 5000)
    }
    poll()
    return () => { stopped = true; clearTimeout(timer) }
  }, [accountId])

  return (
    <section>
      <h3>Notificações</h3>
      {reconnecting && <p>Reconectando…</p>}
      {items?.length === 0 && <p>Nenhuma notificação</p>}
      <ul>
        {items?.map((n) => (
          <li key={n.notificationId}>
            {notificationLabel(n.type)} - {formatBRL(n.amountCents)}
            {n.reason && <> ({codeLabel(n.reason)})</>}
          </li>
        ))}
      </ul>
    </section>
  )
}
