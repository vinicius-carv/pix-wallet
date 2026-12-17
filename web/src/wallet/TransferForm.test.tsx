import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { TransferForm } from './TransferForm'
import { bodyOf, headerOf, json, mockFetch } from '../testUtils'

const PAYER = '11111111-1111-1111-1111-111111111111'

async function fill(amount: string) {
  const user = userEvent.setup()
  render(<TransferForm payerAccountId={PAYER} />)
  await user.type(screen.getByLabelText('Chave PIX'), 'a@b.com')
  await user.type(screen.getByLabelText('Valor'), amount)
  await user.click(screen.getByRole('button', { name: 'Transferir' }))
  return user
}

afterEach(() => vi.unstubAllGlobals())

describe('TransferForm', () => {
  it('sends the amount in cents with an Idempotency-Key', async () => {
    const calls = mockFetch((url) =>
      url.includes('/transfers/') ? json(200, { transferId: 't1', status: 'COMPLETED', terminal: true }) : json(202, { transferId: 't1', status: 'POST_REQUESTED' }))
    await fill('12,34')
    await screen.findByText('Concluída')
    expect(calls[0].url).toBe('/api/payments/transfers')
    expect(bodyOf(calls[0])).toEqual({ payerAccountId: PAYER, pixKey: 'a@b.com', amountCents: 1234 })
    expect(headerOf(calls[0], 'Idempotency-Key')).toBeTruthy()
  })

  it.each([['0', 0], ['abc', null]])('does not block %s and shows the backend error', async (typed, sent) => {
    const calls = mockFetch(() => json(400, { code: 'INVALID_AMOUNT', message: 'Valor inválido no servidor' }))
    await fill(typed)
    expect(await screen.findByText('Valor inválido no servidor')).toBeInTheDocument()
    expect(bodyOf(calls[0]).amountCents).toBe(sent)
  })

  it('retries a network error with the same key', async () => {
    let n = 0
    const calls = mockFetch(() => (n++ === 0 ? Promise.reject(new TypeError('network')) : json(202, { transferId: 't1', status: 'POST_REQUESTED' })))
    const user = await fill('5')
    await user.click(await screen.findByRole('button', { name: 'Tentar novamente' }))
    await screen.findByText(/Acompanhando/)
    const posts = calls.filter((c) => c.init?.method === "POST")
    expect(posts).toHaveLength(2)
    expect(headerOf(posts[1], "Idempotency-Key")).toBe(headerOf(posts[0], 'Idempotency-Key'))
  })

  it('maps NIGHT_LIMIT_EXCEEDED to pt-BR', async () => {
    mockFetch(() => json(422, { code: 'NIGHT_LIMIT_EXCEEDED', message: 'x' }))
    await fill('5000')
    expect(await screen.findByText('Limite noturno de R$ 1.000,00 atingido')).toBeInTheDocument()
  })
})
