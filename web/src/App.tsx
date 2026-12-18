import { useState } from 'react'
import type { Account } from './api'
import { Merchant } from './merchant/Merchant'
import { AccountPicker } from './wallet/AccountPicker'
import { Wallet } from './wallet/Wallet'

type Section = 'wallet' | 'merchant'

export function App() {
  const [account, setAccount] = useState<Account | null>(null)
  const [section, setSection] = useState<Section>('wallet')

  if (!account) return <AccountPicker onPick={(a) => { setSection('wallet'); setAccount(a) }} />
  return (
    <div>
      <header>
        <strong>{account.holderName}</strong>
        <nav>
          <button aria-current={section === 'wallet'} onClick={() => setSection('wallet')}>Carteira</button>
          {account.type === 'MERCHANT' && (
            <button aria-current={section === 'merchant'} onClick={() => setSection('merchant')}>Lojista</button>
          )}
        </nav>
        <button onClick={() => setAccount(null)}>Trocar conta</button>
      </header>
      {section === 'wallet' && <Wallet accountId={account.accountId} />}
      {section === 'merchant' && <Merchant accountId={account.accountId} />}
    </div>
  )
}
