import { formatBRL, toCents } from './money'

describe('toCents', () => {
  it.each([
    ['1.234,56', 123456],
    ['10', 1000],
    ['10,5', 1050],
    ['0', 0],
    ['-1', -100],
  ])('converts %s', (input, cents) => expect(toCents(input)).toBe(cents))

  it('returns null for unparseable text', () => expect(toCents('abc')).toBeNull())
})

describe('formatBRL', () => {
  it('formats cents as BRL', () => expect(formatBRL(123456).replace(/\s/g, ' ')).toBe('R$ 1.234,56'))
})
