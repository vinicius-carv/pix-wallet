import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { ChargeList } from './ChargeList'
import { headerOf, json, mockFetch } from '../testUtils'

const c = (id: string, status: string, refundableCents: number, refundedCents = 0) => ({
  chargeId: id, merchantAccountId: 'm', amountCents: 1000, description: `d-${id}`, status, expiresAt: 'x',
  refundedCents, refundableCents, brCode: 'x', paidByAccountId: null,
})

afterEach(() => vi.unstubAllGlobals())

describe('ChargeList', () => {
  it('shows pt-BR statuses, Devolver only when refundableCents > 0, prefilled with it', async () => {
    const calls = mockFetch(() => json(200, [c('a', 'PENDING', 0), c('b', 'PAYING', 0), c('c', 'PAID', 750, 250), c('d', 'EXPIRED', 0)]))
    render(<ChargeList merchantAccountId="m" />)
    for (const l of ['Pendente', 'Pagando', 'Paga', 'Expirada']) expect(await screen.findByText(l)).toBeInTheDocument()
    expect(calls[0].url).toBe('/api/payments/charges?merchantAccountId=m')
    expect(screen.getAllByRole('button', { name: 'Devolver' })).toHaveLength(1)
    expect(screen.getByLabelText('Valor a devolver')).toHaveValue('7,50')
  })

  it('treats a null body as an empty list', async () => {
    mockFetch(() => Promise.resolve(new Response('', { status: 200 })))
    render(<ChargeList merchantAccountId="m" />)
    expect(await screen.findByText('Nenhuma cobrança')).toBeInTheDocument()
  })

  it('shows Reconectando when the first load fails', async () => {
    mockFetch(() => Promise.reject(new TypeError('network')))
    render(<ChargeList merchantAccountId="m" />)
    expect(await screen.findByText('Reconectando…')).toBeInTheDocument()
  })

  it('retries a refund with the same key', async () => {
    let n = 0
    const calls = mockFetch((url, init) => {
      if (init?.method !== 'POST') return json(200, [c('c', 'PAID', 750)])
      return n++ === 0 ? Promise.reject(new TypeError('network')) : json(202, { transferId: 't', status: 'POST_REQUESTED' })
    })
    render(<ChargeList merchantAccountId="m" />)
    const btn = await screen.findByRole('button', { name: 'Devolver' })
    await userEvent.click(btn)
    await screen.findByRole('alert')
    await userEvent.click(screen.getByRole('button', { name: 'Devolver' }))
    await vi.waitFor(() => expect(calls.filter((x) => x.init?.method === 'POST')).toHaveLength(2))
    const posts = calls.filter((x) => x.init?.method === 'POST')
    expect(headerOf(posts[1], 'Idempotency-Key')).toBe(headerOf(posts[0], 'Idempotency-Key'))
  })

  it('shows REFUND_EXCEEDS_PAID', async () => {
    mockFetch((_u, init) => (init?.method === 'POST' ? json(422, { code: 'REFUND_EXCEEDS_PAID', message: 'x' }) : json(200, [c('c', 'PAID', 750)])))
    render(<ChargeList merchantAccountId="m" />)
    await userEvent.click(await screen.findByRole('button', { name: 'Devolver' }))
    expect(await screen.findByText('Devolução maior que o valor pago')).toBeInTheDocument()
  })

  it('keeps the same key when a poll lowers refundableCents after a lost response', async () => {
    let polls = 0
    const calls = mockFetch((_u, init) => {
      if (init?.method === 'POST') return calls.filter((x) => x.init?.method === 'POST').length === 1 ? Promise.reject(new TypeError('network')) : json(202, { transferId: 't', status: 'POST_REQUESTED' })
      return json(200, [c('c', 'PAID', polls++ === 0 ? 750 : 500)])
    })
    render(<ChargeList merchantAccountId="m" />)
    await userEvent.click(await screen.findByRole('button', { name: 'Devolver' }))
    await screen.findByRole('alert')
    await vi.waitFor(() => expect(polls).toBeGreaterThan(1), { timeout: 4000 })
    expect(screen.getByLabelText('Valor a devolver')).toHaveValue('7,50')
    await userEvent.click(screen.getByRole('button', { name: 'Devolver' }))
    await vi.waitFor(() => expect(calls.filter((x) => x.init?.method === 'POST')).toHaveLength(2))
    const posts = calls.filter((x) => x.init?.method === 'POST')
    expect(headerOf(posts[1], 'Idempotency-Key')).toBe(headerOf(posts[0], 'Idempotency-Key'))
  })
})
