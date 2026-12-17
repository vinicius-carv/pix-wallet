import { ApiError } from './api'

// Presentation-only labels for backend codes; unknown codes show the backend message.
const CODES: Record<string, string> = {
  INSUFFICIENT_FUNDS: 'Saldo insuficiente',
  REJECTED_FUNDS: 'Saldo insuficiente',
  NIGHT_LIMIT_EXCEEDED: 'Limite noturno de R$ 1.000,00 atingido',
  CHARGE_NOT_PAYABLE: 'Cobrança não está mais disponível para pagamento',
  INVALID_BR_CODE: 'Código PIX inválido',
  PIX_KEY_NOT_FOUND: 'Chave PIX não encontrada',
}

export const codeLabel = (code: string, fallback = code) => CODES[code] ?? fallback

export const errorText = (e: unknown) =>
  e instanceof ApiError ? codeLabel(e.code, e.message) : 'Falha de conexão'

const STATUSES: Record<string, string> = {
  COMPLETED: 'Concluída',
  REJECTED_FUNDS: 'Saldo insuficiente',
  FAILED: 'Falhou',
}

export const statusLabel = (s: string) => STATUSES[s] ?? 'Em processamento'
