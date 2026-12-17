import { render, screen } from '@testing-library/react'
import { ChargeList } from './ChargeList'
import { json, mockFetch } from '../testUtils'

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
})
