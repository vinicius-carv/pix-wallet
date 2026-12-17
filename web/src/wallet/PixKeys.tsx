import { useEffect, useState } from 'react'
import { listPixKeys, registerPixKey, type PixKey } from '../api'
import { errorText } from '../messages'

export function PixKeys({ accountId }: { accountId: string }) {
  const [keys, setKeys] = useState<PixKey[]>([])
  const [type, setType] = useState('EMAIL')
  const [value, setValue] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [pending, setPending] = useState(false)

  const load = () => listPixKeys(accountId).then(setKeys).catch((e) => setError(errorText(e)))
  useEffect(() => { load() }, [accountId]) // eslint-disable-line react-hooks/exhaustive-deps

  async function register(e: React.FormEvent) {
    e.preventDefault()
    setPending(true)
    try { await registerPixKey(accountId, type, value); setError(null); setValue(''); load() } catch (err) { setError(errorText(err)) } finally { setPending(false) }
  }

  return (
    <section>
      <h3>Chaves PIX</h3>
      <ul>{keys.map((k) => <li key={k.type + k.value}>{k.type}: {k.value}</li>)}</ul>
      <form onSubmit={register}>
        <select aria-label="Tipo" value={type} onChange={(e) => setType(e.target.value)}>
          {['CPF', 'EMAIL', 'PHONE', 'RANDOM'].map((t) => <option key={t}>{t}</option>)}
        </select>
        <input aria-label="Chave" value={value} onChange={(e) => setValue(e.target.value)} />
        <button type="submit" disabled={pending}>Cadastrar chave</button>
      </form>
      {error && <p role="alert" className="error">{error}</p>}
    </section>
  )
}
