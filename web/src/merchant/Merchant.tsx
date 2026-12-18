import { useState } from 'react'
import { ChargeForm } from './ChargeForm'
import { ChargeList } from './ChargeList'

export function Merchant({ accountId }: { accountId: string }) {
  const [tick, setTick] = useState(0)
  return (
    <div>
      <ChargeForm merchantAccountId={accountId} onCreated={() => setTick((n) => n + 1)} />
      <ChargeList merchantAccountId={accountId} refresh={tick} />
    </div>
  )
}
