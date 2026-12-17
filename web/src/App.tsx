import { useState } from 'react'
import type { Account } from './api'
import { AccountPicker } from './wallet/AccountPicker'
import { Wallet } from './wallet/Wallet'

type Section = 'wallet' // Task 8 adds 'merchant'

export function App() {
  const [account, setAccount] = useState<Account | null>(null)
  const [section] = useState<Section>('wallet')

  if (!account) return <AccountPicker onPick={setAccount} />
  return (
    <div>
      <header>
        <strong>{account.holderName}</strong>
        <nav><button aria-current={section === 'wallet'}>Carteira</button></nav>
        <button onClick={() => setAccount(null)}>Trocar conta</button>
      </header>
      {section === 'wallet' && <Wallet accountId={account.accountId} />}
    </div>
  )
}
