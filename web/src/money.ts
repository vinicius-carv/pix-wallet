const brl = new Intl.NumberFormat('pt-BR', { style: 'currency', currency: 'BRL' })

export const formatBRL = (cents: number) => brl.format(cents / 100)

// Format conversion only: accepts unambiguous pt-BR forms ("12", "12,5", "1.234,56"); anything else is null
// and the backend answers INVALID_AMOUNT. Cents are built from digit strings, never from float math.
const PLAIN = /^(-?)(\d+)(?:,(\d{1,2}))?$/
const GROUPED = /^(-?)(\d{1,3}(?:\.\d{3})+)(?:,(\d{1,2}))?$/

export function toCents(input: string): number | null {
  const m = PLAIN.exec(input.trim()) ?? GROUPED.exec(input.trim())
  if (!m) return null
  const n = Number(m[2].replace(/\./g, '') + (m[3] ?? '').padEnd(2, '0'))
  if (!Number.isSafeInteger(n)) return null
  return n === 0 ? 0 : m[1] ? -n : n
}

// Inverse of toCents: shows a backend amount in an input (1523400 -> "15.234,00"); round-trips through toCents.
export function centsToInput(cents: number): string {
  const abs = Math.abs(cents)
  const whole = String(Math.trunc(abs / 100)).replace(/\B(?=(\d{3})+$)/g, '.')
  return `${cents < 0 ? '-' : ''}${whole},${String(abs % 100).padStart(2, '0')}`
}
