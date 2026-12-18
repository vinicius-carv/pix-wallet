import { act, render, screen } from '@testing-library/react'
import { WebhookDeliveries } from './WebhookDeliveries'
import { json, mockFetch } from '../testUtils'

afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals() })

const d = { deliveryId: 'd1', eventType: 'charge.paid', status: 'DEAD', attempts: 5, lastStatusCode: 500, lastError: null, nextAttemptAt: null, createdAt: 't', deliveredAt: null }

describe('WebhookDeliveries', () => {
  it('shows the pt-BR status and stops polling on unmount', async () => {
    vi.useFakeTimers()
    const calls = mockFetch(() => json(200, [d]))
    const { unmount } = render(<WebhookDeliveries merchantAccountId="m" />)
    await act(() => vi.advanceTimersByTimeAsync(0))
    expect(screen.getByText('Falhou definitivamente')).toBeInTheDocument()
    expect(calls[0].url).toBe('/api/notifications/merchants/m/webhook/deliveries')
    await act(() => vi.advanceTimersByTimeAsync(5000))
    expect(calls).toHaveLength(2)
    unmount()
    await act(() => vi.advanceTimersByTimeAsync(60000))
    expect(calls).toHaveLength(2)
  })
})
