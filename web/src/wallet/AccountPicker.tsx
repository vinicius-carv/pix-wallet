import { useEffect, useState } from 'react'
import { createMerchant, createPerson, listAccounts, type Account } from '../api'
import { errorText } from '../messages'

export function AccountPicker({ onPick }: { onPick: (a: Account) => void }) {
  const [accounts, setAccounts] = useState<Account[]>([])
  const [name, setName] = useState('')
  const [cpf, setCpf] = useState('')
  const [shop, setShop] = useState('')
  const [cnpj, setCnpj] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [pending, setPending] = useState(false)

  useEffect(() => { listAccounts().then(setAccounts).catch((e) => setError(errorText(e))) }, [])

  async function create(e: React.FormEvent, make: () => Promise<Account>) {
    e.preventDefault()
    setPending(true)
    try { onPick(await make()) } catch (err) { setError(errorText(err)); setPending(false) }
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
      <form onSubmit={(e) => create(e, () => createPerson(name, cpf))}>
        <h3>Criar conta de pessoa</h3>
        <label>Nome <input value={name} onChange={(e) => setName(e.target.value)} /></label>
        <label>CPF <input value={cpf} onChange={(e) => setCpf(e.target.value)} /></label>
        <button type="submit" disabled={pending}>Criar conta</button>
      </form>
      <form onSubmit={(e) => create(e, () => createMerchant(shop, cnpj))}>
        <h3>Criar conta de lojista</h3>
        <label>Nome do lojista <input value={shop} onChange={(e) => setShop(e.target.value)} /></label>
        <label>CNPJ <input value={cnpj} onChange={(e) => setCnpj(e.target.value)} /></label>
        <button type="submit" disabled={pending}>Criar lojista</button>
      </form>
      {error && <p role="alert" className="error">{error}</p>}
    </div>
  )
}
