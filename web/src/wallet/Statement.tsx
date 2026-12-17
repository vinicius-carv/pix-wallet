import { useEffect, useState } from 'react'
import { listTransfers, type Transfer } from '../api'
import { formatBRL } from '../money'
import { statusLabel } from '../messages'

export function Statement({ accountId, refresh = 0 }: { accountId: string; refresh?: number }) {
  const [items, setItems] = useState<Transfer[]>([])
  const [error, setError] = useState(false)

  const load = (before?: string, append = false) =>
    listTransfers(accountId, before)
      .then((page) => { setError(false); setItems((old) => (append ? [...old, ...page] : page)) })
      .catch(() => setError(true))

  useEffect(() => { load() }, [accountId, refresh]) // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <section>
      <h3>Extrato</h3>
      {error && <p role="alert" className="error">Não foi possível carregar o extrato</p>}
      <ul>
        {items.map((t) => (
          <li key={t.transferId}>
            {t.payerAccountId === accountId ? 'Enviado' : 'Recebido'} {formatBRL(t.amountCents)} - {statusLabel(t.status)}
          </li>
        ))}
      </ul>
      {items.length > 0 && <button onClick={() => load(items[items.length - 1].transferId, true)}>Carregar mais</button>}
    </section>
  )
}
