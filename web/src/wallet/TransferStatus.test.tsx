import { act, render, screen } from '@testing-library/react'
import { TransferStatus } from './TransferStatus'
import { json, mockFetch } from '../testUtils'

afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals() })

describe('TransferStatus', () => {
  it('polls until the backend says terminal, whatever the status text', async () => {
    vi.useFakeTimers()
    let n = 0
    const calls = mockFetch(() => {
      n++
      return json(200, { transferId: 't1', status: 'COMPLETED', terminal: n >= 3 })
    })
    const onTerminal = vi.fn()
    render(<TransferStatus transferId="t1" onTerminal={onTerminal} />)
    await act(() => vi.advanceTimersByTimeAsync(0))
    expect(calls).toHaveLength(1)
    await act(() => vi.advanceTimersByTimeAsync(1000))
    expect(calls).toHaveLength(2)
    expect(onTerminal).not.toHaveBeenCalled()
    await act(() => vi.advanceTimersByTimeAsync(1000))
    expect(calls).toHaveLength(3)
    expect(onTerminal).toHaveBeenCalledTimes(1)
    await act(() => vi.advanceTimersByTimeAsync(5000))
    expect(calls).toHaveLength(3)
    expect(screen.getByText('Concluída')).toBeInTheDocument()
  })
})

describe('TransferStatus errors', () => {
  it('does not poll again after unmount when an in-flight request fails', async () => {
    vi.useFakeTimers()
    let fail!: () => void
    const calls = mockFetch(() => new Promise<Response>((_, rej) => { fail = () => rej(new TypeError('network')) }))
    const { unmount } = render(<TransferStatus transferId="t1" />)
    await act(() => vi.advanceTimersByTimeAsync(0))
    unmount()
    fail()
    await act(() => vi.advanceTimersByTimeAsync(60000))
    expect(calls).toHaveLength(1)
  })

  it('stops and shows the error on a 4xx', async () => {
    vi.useFakeTimers()
    const calls = mockFetch(() => json(404, { code: 'TRANSFER_NOT_FOUND', message: 'Transfer not found' }))
    render(<TransferStatus transferId="t1" />)
    await act(() => vi.advanceTimersByTimeAsync(10000))
    expect(calls).toHaveLength(1)
    expect(screen.getByRole('alert')).toHaveTextContent('Transfer not found')
  })

  it('keeps polling with a reconnecting notice on 5xx', async () => {
    vi.useFakeTimers()
    const calls = mockFetch(() => json(503, { code: 'DOWN', message: 'down' }))
    render(<TransferStatus transferId="t1" />)
    await act(() => vi.advanceTimersByTimeAsync(10000))
    expect(calls.length).toBeGreaterThan(1)
    expect(screen.getByText('Reconectando…')).toBeInTheDocument()
  })

  it('shows the raw unknown status and failure reason when terminal', async () => {
    mockFetch(() => json(200, { transferId: 't1', status: 'WEIRD', terminal: true, failureReason: 'INSUFFICIENT_FUNDS' }))
    render(<TransferStatus transferId="t1" />)
    expect(await screen.findByText('WEIRD - Saldo insuficiente')).toBeInTheDocument()
  })
})
