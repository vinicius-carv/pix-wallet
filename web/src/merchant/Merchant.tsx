import { useState } from 'react'
import { ChargeForm } from './ChargeForm'
import { ChargeList } from './ChargeList'
import { WebhookConfig } from './WebhookConfig'
import { WebhookDeliveries } from './WebhookDeliveries'
import { Notifications } from '../wallet/Notifications'

export function Merchant({ accountId }: { accountId: string }) {
  const [tick, setTick] = useState(0)
  return (
    <div>
      <ChargeForm merchantAccountId={accountId} onCreated={() => setTick((n) => n + 1)} />
      <ChargeList merchantAccountId={accountId} refresh={tick} />
      <WebhookConfig merchantAccountId={accountId} onChanged={() => setTick((n) => n + 1)} />
      <WebhookDeliveries merchantAccountId={accountId} refresh={tick} />
      <Notifications accountId={accountId} />
    </div>
  )
}
