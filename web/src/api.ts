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
export type Charge = {
  chargeId: string; merchantAccountId: string; amountCents: number; description: string; status: string
  expiresAt: string; refundedCents: number; refundableCents: number; brCode: string; paidByAccountId: string | null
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

export const listAccounts = () => call<Account[] | null>('accounts', '/accounts').then((r) => r ?? [])
export const createPerson = (holderName: string, cpf: string) =>
  post<Account>('accounts', '/accounts', { holderName, type: 'PERSON', cpf })
export const createMerchant = (holderName: string, cnpj: string) =>
  post<Account>('accounts', '/accounts', { holderName, type: 'MERCHANT', cnpj })
export const listPixKeys = (accountId: string) => call<PixKey[] | null>('accounts', `/accounts/${accountId}/pix-keys`).then((r) => r ?? [])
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
  call<Transfer[] | null>('payments', `/transfers?accountId=${accountId}&limit=20${before ? `&before=${before}` : ''}`).then((r) => r ?? [])

// Numeric fields are sent as typed; text that is not a number goes as null and the backend answers.
export const createCharge = (merchantAccountId: string, amountCents: number | null, description: string, expiresInMinutes: number | null | undefined, key: string) =>
  post<Charge>('payments', '/charges', { merchantAccountId, amountCents, description, expiresInMinutes }, key)
export const listCharges = (merchantAccountId: string) =>
  call<Charge[] | null>('payments', `/charges?merchantAccountId=${merchantAccountId}`).then((r) => r ?? [])
export const refundCharge = (chargeId: string, amountCents: number | null, key: string) =>
  post<Accepted>('payments', `/charges/${chargeId}/refunds`, { amountCents }, key)
