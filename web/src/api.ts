export class ApiError extends Error {
  constructor(public status: number, public code: string, message: string) {
    super(message)
  }
}

export type Account = { accountId: string; holderName: string; type: 'PERSON' | 'MERCHANT' }
export type PixKey = { type: string; value: string }
export type Transfer = {
  transferId: string; kind: string; status: string; terminal: boolean; amountCents: number
  payerAccountId: string; payeeAccountId: string; chargeId: string | null; failureReason: string | null; createdAt: string
}
export type Accepted = { transferId: string; status: string; chargeId?: string }

async function call<T>(base: string, path: string, init: { method?: string; body?: unknown; key?: string } = {}): Promise<T> {
  const headers: Record<string, string> = {}
  if (init.body !== undefined) headers['Content-Type'] = 'application/json'
  if (init.key) headers['Idempotency-Key'] = init.key
  const res = await fetch(`/api/${base}${path}`, {
    method: init.method ?? 'GET',
    headers,
    body: init.body === undefined ? undefined : JSON.stringify(init.body),
  })
  const text = await res.text()
  let data: any = null
  try { data = text ? JSON.parse(text) : null } catch { /* non-JSON body (e.g. proxy HTML) */ }
  if (!res.ok) throw new ApiError(res.status, data?.code ?? `HTTP_${res.status}`, data?.message ?? res.statusText)
  return data as T
}

const post = <T>(base: string, path: string, body: unknown, key?: string) => call<T>(base, path, { method: 'POST', body, key })

export const listAccounts = () => call<Account[]>('accounts', '/accounts')
export const createPerson = (holderName: string, cpf: string) =>
  post<Account>('accounts', '/accounts', { holderName, type: 'PERSON', cpf })
export const listPixKeys = (accountId: string) => call<PixKey[]>('accounts', `/accounts/${accountId}/pix-keys`)
export const registerPixKey = (accountId: string, type: string, value: string) =>
  post<unknown>('accounts', `/accounts/${accountId}/pix-keys`, { type, value })

export const getBalance = (accountId: string) =>
  call<{ balanceCents: number }>('ledger', `/accounts/${accountId}/balance`)

export const deposit = (accountId: string, amountCents: number | null, key: string) =>
  post<Accepted>('payments', '/deposits', { accountId, amountCents }, key)
export const transfer = (payerAccountId: string, pixKey: string, amountCents: number | null, key: string) =>
  post<Accepted>('payments', '/transfers', { payerAccountId, pixKey, amountCents }, key)
export const payCharge = (payerAccountId: string, brCode: string, key: string) =>
  post<Accepted>('payments', '/charge-payments', { payerAccountId, brCode }, key)
export const getTransfer = (id: string) => call<Transfer>('payments', `/transfers/${id}`)
export const listTransfers = (accountId: string, before?: string) =>
  call<Transfer[]>('payments', `/transfers?accountId=${accountId}&limit=20${before ? `&before=${before}` : ''}`)
