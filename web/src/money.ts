const brl = new Intl.NumberFormat('pt-BR', { style: 'currency', currency: 'BRL' })

export const formatBRL = (cents: number) => brl.format(cents / 100)

// Format conversion only: whatever comes out is sent and the backend accepts or rejects it.
export function toCents(input: string): number | null {
  const s = input.trim().replace(/\./g, '').replace(',', '.')
  if (!/^-?\d+(\.\d+)?$/.test(s)) return null
  return Math.round(Number(s) * 100)
}

// Inverse of toCents: shows a backend amount in an input ("750" -> "7,50").
export const centsToInput = (cents: number) => (cents / 100).toFixed(2).replace('.', ',')
