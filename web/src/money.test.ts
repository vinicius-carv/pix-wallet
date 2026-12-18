import { centsToInput, formatBRL, toCents } from './money'

describe('toCents', () => {
  it.each([
    ['1.234,56', 123456],
    ['10', 1000],
    ['10,5', 1050],
    ['0', 0],
    ['-1', -100],
    ['1.234', 123400],
    [' 10,50 ', 1050],
  ])('converts %s', (input, cents) => expect(toCents(input)).toBe(cents))

  it.each(['abc', '12.50', '1.5', '10,999', '1,005', '1.23', '9'.repeat(30), ''])('returns null for %s', (s) => expect(toCents(s)).toBeNull())
})

describe('centsToInput', () => {
  it.each([[1500, '15,00'], [123456, '1.234,56'], [5, '0,05'], [100000000, '1.000.000,00']])('formats %i and round-trips', (c, s) => {
    expect(centsToInput(c)).toBe(s)
    expect(toCents(centsToInput(c))).toBe(c)
  })
})

describe('formatBRL', () => {
  it('formats cents as BRL', () => expect(formatBRL(123456).replace(/\s/g, ' ')).toBe('R$ 1.234,56'))
})
