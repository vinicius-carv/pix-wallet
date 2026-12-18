import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { ChargeForm } from './ChargeForm'
import { bodyOf, headerOf, json, mockFetch } from '../testUtils'

const M = '22222222-2222-2222-2222-222222222222'
const charge = { chargeId: 'c1', brCode: '000201BRCODE', status: 'PENDING' }

afterEach(() => vi.unstubAllGlobals())

async function fill(amount: string, expiry: string) {
  const user = userEvent.setup()
  render(<ChargeForm merchantAccountId={M} />)
  await user.type(screen.getByLabelText('Valor'), amount)
  await user.type(screen.getByLabelText('Descrição'), 'Pedido 1')
  if (expiry) await user.type(screen.getByLabelText('Validade (minutos)'), expiry)
  await user.click(screen.getByRole('button', { name: 'Criar cobrança' }))
  return user
}

describe('ChargeForm', () => {
  it('sends values as typed with an Idempotency-Key and shows QR and copia e cola', async () => {
    const calls = mockFetch(() => json(201, charge))
    await fill('12,34', '30')
    expect(await screen.findByText('000201BRCODE')).toBeInTheDocument()
    expect(screen.getByRole('img', { name: 'QR Code' })).toHaveAttribute('src', '/api/payments/charges/c1/qr.png')
    expect(calls[0].url).toBe('/api/payments/charges')
    expect(bodyOf(calls[0])).toEqual({ merchantAccountId: M, amountCents: 1234, description: 'Pedido 1', expiresInMinutes: 30 })
    expect(headerOf(calls[0], 'Idempotency-Key')).toBeTruthy()
  })

  it('does not block anything client-side: shows the backend INVALID_EXPIRY', async () => {
    const calls = mockFetch(() => json(400, { code: 'INVALID_EXPIRY', message: 'Validade inválida no servidor' }))
    await fill('5', '99999')
    expect(await screen.findByText('Validade inválida no servidor')).toBeInTheDocument()
    expect(bodyOf(calls[0]).expiresInMinutes).toBe(99999)
  })

  it('sends untypeable expiry text as typed and shows the 400', async () => {
    const calls = mockFetch(() => json(400, { code: 'INVALID_EXPIRY', message: 'Validade inválida no servidor' }))
    await fill('5', '30 min')
    expect(await screen.findByText('Validade inválida no servidor')).toBeInTheDocument()
    expect(screen.getByText('Edite os dados para tentar novamente')).toBeInTheDocument()
    expect(bodyOf(calls[0]).expiresInMinutes).toBe('30 min')
  })

  it('copies the code', async () => {
    mockFetch(() => json(201, charge))
    const user = await fill('5', '')
    const spy = vi.spyOn(navigator.clipboard, 'writeText').mockResolvedValue()
    await user.click(await screen.findByRole('button', { name: 'Copiar' }))
    expect(spy).toHaveBeenCalledWith('000201BRCODE')
    expect(await screen.findByText('Copiado')).toBeInTheDocument()
  })

  it('reports a clipboard failure', async () => {
    mockFetch(() => json(201, charge))
    const user = await fill('5', '')
    vi.spyOn(navigator.clipboard, 'writeText').mockRejectedValue(new Error('denied'))
    await user.click(await screen.findByRole('button', { name: 'Copiar' }))
    expect(await screen.findByText('Não foi possível copiar')).toBeInTheDocument()
  })
})
