import { useEffect, useState } from 'react'
import { createPerson, listAccounts, type Account } from '../api'
import { errorText } from '../messages'

export function AccountPicker({ onPick }: { onPick: (a: Account) => void }) {
  const [accounts, setAccounts] = useState<Account[]>([])
  const [name, setName] = useState('')
  const [cpf, setCpf] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [pending, setPending] = useState(false)

  useEffect(() => { listAccounts().then(setAccounts).catch((e) => setError(errorText(e))) }, [])

  async function create(e: React.FormEvent) {
    e.preventDefault()
    setPending(true)
    try { onPick(await createPerson(name, cpf)) } catch (err) { setError(errorText(err)); setPending(false) }
  }

  return (
    <div>
      <h2>Entrar como…</h2>
      <ul>
        {accounts.map((a) => (
          <li key={a.accountId}>
            {a.holderName} ({a.type === 'MERCHANT' ? 'Lojista' : 'Pessoa'}) <button onClick={() => onPick(a)}>Entrar</button>
          </li>
        ))}
      </ul>
      <form onSubmit={create}>
        <h3>Criar conta de pessoa</h3>
        <label>Nome <input value={name} onChange={(e) => setName(e.target.value)} /></label>
        <label>CPF <input value={cpf} onChange={(e) => setCpf(e.target.value)} /></label>
        <button type="submit" disabled={pending}>Criar conta</button>
      </form>
      {error && <p role="alert" className="error">{error}</p>}
    </div>
  )
}
