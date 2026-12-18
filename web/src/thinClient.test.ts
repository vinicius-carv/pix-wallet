// Guard for the owner's "dumb front end" rule: no business constants in the shipped sources.
const sources = import.meta.glob(['./**/*.ts', './**/*.tsx', '!./**/*.test.*', '!./testUtils.ts'], { query: '?raw', import: 'default', eager: true }) as Record<string, string>

describe('thin client', () => {
  it('contains no backend business constants', () => {
    const hits = Object.entries(sources).filter(([, s]) => /\b(100_?000|1440|72)\b/.test(s)).map(([f]) => f)
    expect(Object.keys(sources).length).toBeGreaterThan(10)
    expect(hits).toEqual([])
  })
})
