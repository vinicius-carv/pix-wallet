import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { WebhookConfig } from './WebhookConfig'
import { bodyOf, json, mockFetch } from '../testUtils'

afterEach(() => vi.unstubAllGlobals())

describe('WebhookConfig', () => {
  it('sends the typed URL unchanged and shows the backend error', async () => {
    const calls = mockFetch((_u, init) =>
      init?.method === 'PUT' ? json(400, { code: 'INVALID_WEBHOOK_URL', message: 'x' }) : json(404, { code: 'WEBHOOK_NOT_CONFIGURED', message: 'x' }))
    render(<WebhookConfig merchantAccountId="m" />)
    await userEvent.type(await screen.findByLabelText('URL do webhook'), 'not a url')
    await userEvent.click(screen.getByRole('button', { name: 'Salvar' }))
    expect(await screen.findByText('URL de webhook inválida')).toBeInTheDocument()
    const put = calls.find((c) => c.init?.method === 'PUT')!
    expect(put.url).toBe('/api/notifications/merchants/m/webhook')
    expect(bodyOf(put)).toEqual({ url: 'not a url' })
  })

  it('shows the secret once after saving; a reload shows only the URL', async () => {
    let saved = false
    mockFetch((_u, init) => {
      if (init?.method === 'PUT') { saved = true; return json(200, { url: 'https://x.test/h', secret: 'whsec_abc', updatedAt: 't' }) }
      return saved ? json(200, { url: 'https://x.test/h', updatedAt: 't' }) : json(404, { code: 'WEBHOOK_NOT_CONFIGURED', message: 'x' })
    })
    const { unmount } = render(<WebhookConfig merchantAccountId="m" />)
    await userEvent.type(await screen.findByLabelText('URL do webhook'), 'https://x.test/h')
    await userEvent.click(screen.getByRole('button', { name: 'Salvar' }))
    expect(await screen.findByText('whsec_abc')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Copiar' })).toBeInTheDocument()
    expect(screen.getByText(/não será exibido novamente/)).toBeInTheDocument()
    unmount()
    render(<WebhookConfig merchantAccountId="m" />)
    expect(await screen.findByDisplayValue('https://x.test/h')).toBeInTheDocument()
    expect(screen.queryByText('whsec_abc')).toBeNull()
  })

  it('shows the error, not an empty configuration, when loading fails with 503', async () => {
    mockFetch(() => json(503, { code: 'ACCOUNTS_UNAVAILABLE', message: 'Accounts unavailable' }))
    render(<WebhookConfig merchantAccountId="m" />)
    expect(await screen.findByText('Accounts unavailable')).toBeInTheDocument()
  })

  it('does not keep merchant A url when switching to merchant B with no webhook', async () => {
    mockFetch((u) => (u.includes('/merchants/a/') ? json(200, { url: 'https://a.test/h', updatedAt: 't' }) : json(404, { code: 'WEBHOOK_NOT_CONFIGURED', message: 'x' })))
    const { rerender } = render(<WebhookConfig merchantAccountId="a" />)
    expect(await screen.findByDisplayValue('https://a.test/h')).toBeInTheDocument()
    rerender(<WebhookConfig merchantAccountId="b" />)
    await vi.waitFor(() => expect(screen.getByLabelText('URL do webhook')).toHaveValue(''))
  })
})
