import { ApiError, getBalance, getTransfer } from './api'
import { mockFetch } from './testUtils'

afterEach(() => vi.unstubAllGlobals())

describe('api', () => {
  it('turns an HTML 502 into ApiError HTTP_502', async () => {
    mockFetch(() => Promise.resolve(new Response('<html>Bad Gateway</html>', { status: 502, statusText: 'Bad Gateway' })))
    await expect(getBalance('a')).rejects.toMatchObject({ status: 502, code: 'HTTP_502', message: 'Bad Gateway' })
    await expect(getBalance('a')).rejects.toBeInstanceOf(ApiError)
  })

  it('does not crash on an empty or non-JSON 2xx', async () => {
    mockFetch(() => Promise.resolve(new Response('ok', { status: 200 })))
    await expect(getTransfer('t')).resolves.toBeNull()
  })
})
