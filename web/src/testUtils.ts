export type Call = { url: string; init?: RequestInit }

export const json = (status: number, body: unknown) =>
  Promise.resolve(new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } }))

export function mockFetch(handler: (url: string, init?: RequestInit) => Promise<Response>) {
  const calls: Call[] = []
  vi.stubGlobal('fetch', vi.fn((url: string, init?: RequestInit) => {
    calls.push({ url, init })
    return handler(url, init)
  }))
  return calls
}

export const headerOf = (c: Call, name: string) => new Headers(c.init?.headers).get(name)
export const bodyOf = (c: Call) => JSON.parse(String(c.init?.body))
