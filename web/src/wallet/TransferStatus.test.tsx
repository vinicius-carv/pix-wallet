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
