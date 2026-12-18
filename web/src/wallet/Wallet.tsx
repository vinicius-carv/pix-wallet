import { useEffect, useState } from 'react'
import { getBalance } from '../api'
import { formatBRL } from '../money'
import { DepositForm } from './DepositForm'
import { Notifications } from './Notifications'
import { PayCodeForm } from './PayCodeForm'
import { PixKeys } from './PixKeys'
import { Statement } from './Statement'
import { TransferForm } from './TransferForm'

export function Wallet({ accountId }: { accountId: string }) {
  const [balance, setBalance] = useState<number | null>(null)
  const [tick, setTick] = useState(0)
  useEffect(() => { getBalance(accountId).then((b) => setBalance(b.balanceCents)).catch(() => setBalance(null)) }, [accountId, tick])
  const refresh = () => setTick((n) => n + 1)

  return (
    <div>
      <h2>Saldo: {balance === null ? '...' : formatBRL(balance)}</h2>
      <DepositForm accountId={accountId} onTerminal={refresh} />
      <PixKeys accountId={accountId} />
      <TransferForm payerAccountId={accountId} onTerminal={refresh} />
      <PayCodeForm payerAccountId={accountId} onTerminal={refresh} />
      <Statement accountId={accountId} refresh={tick} />
      <Notifications accountId={accountId} />
    </div>
  )
}
