import { render, screen } from '@testing-library/react'
import { Notifications } from './Notifications'
import { json, mockFetch } from '../testUtils'

afterEach(() => vi.unstubAllGlobals())

const n = (id: string, type: string, extra = {}) => ({
  notificationId: id, type, amountCents: 12345, transferId: null, chargeId: null, reason: null, createdAt: '2026-12-18T10:00:00Z', ...extra,
})

describe('Notifications', () => {
  it('shows backend notifications with pt-BR labels and money', async () => {
    const calls = mockFetch(() => json(200, [n('1', 'TRANSFER_RECEIVED'), n('2', 'TRANSFER_FAILED', { reason: 'FRAUD_SUSPECTED' })]))
    render(<Notifications accountId="a" />)
    expect(await screen.findByText(/Transferência recebida/)).toBeInTheDocument()
    expect(screen.getAllByText(/123,45/)).toHaveLength(2)
    expect(screen.getByText(/Recusada pela análise de segurança/)).toBeInTheDocument()
    expect(calls[0].url).toBe('/api/notifications/accounts/a/notifications')
  })

  it('treats a null body as empty', async () => {
    mockFetch(() => Promise.resolve(new Response('', { status: 200 })))
    render(<Notifications accountId="a" />)
    expect(await screen.findByText('Nenhuma notificação')).toBeInTheDocument()
  })
})
