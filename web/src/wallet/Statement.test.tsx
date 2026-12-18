import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Statement } from './Statement'
import { json, mockFetch } from '../testUtils'

afterEach(() => vi.unstubAllGlobals())

const t = (id: string) => ({ transferId: id, kind: 'TRANSFER', status: 'COMPLETED', terminal: true, amountCents: 100,
  payerAccountId: 'me', payeeAccountId: 'other', chargeId: null, failureReason: null, createdAt: '2026-01-01T00:00:00Z' })

describe('Statement', () => {
  it('"Carregar mais" requests before=<last id>', async () => {
    const calls = mockFetch((url) => json(200, url.includes('before=') ? [t('c')] : [t('a'), t('b')]))
    render(<Statement accountId="me" />)
    await screen.findAllByText(/R\$/)
    expect(calls[0].url).toBe('/api/payments/transfers?accountId=me&limit=20')
    await userEvent.click(screen.getByRole('button', { name: 'Carregar mais' }))
    await screen.findAllByText(/R\$/)
    expect(calls[1].url).toBe('/api/payments/transfers?accountId=me&limit=20&before=b')
    expect(screen.getAllByRole('listitem')).toHaveLength(3)
  })
})
