import { ApiError } from './api'

// Presentation-only labels for backend codes; unknown codes show the backend message.
const CODES: Record<string, string> = {
  INSUFFICIENT_FUNDS: 'Saldo insuficiente',
  REJECTED_FUNDS: 'Saldo insuficiente',
  CHARGE_NOT_PAYABLE: 'Cobrança não está mais disponível para pagamento',
  INVALID_BR_CODE: 'Código PIX inválido',
  CHARGE_NOT_REFUNDABLE: 'Cobrança não pode ser devolvida',
  REFUND_EXCEEDS_PAID: 'Devolução maior que o valor pago',
  PIX_KEY_NOT_FOUND: 'Chave PIX não encontrada',
}

export const codeLabel = (code: string, fallback = code) => CODES[code] ?? fallback

export const errorText = (e: unknown) =>
  e instanceof ApiError ? codeLabel(e.code, e.message) : 'Falha de conexão'

const STATUSES: Record<string, string> = {
  COMPLETED: 'Concluída',
  REJECTED_FUNDS: 'Saldo insuficiente',
  FAILED: 'Falhou',
  PENDING: 'Pendente',
  PAYING: 'Pagando',
  PAID: 'Paga',
  EXPIRED: 'Expirada',
}

export const RETRY_HINT = 'Edite os dados para tentar novamente'
// A 4xx is stored under the Idempotency-Key and replayed on retry, so only an edit helps.
export const needsEdit = (e: unknown) => e instanceof ApiError && e.status < 500

export const statusLabel = (s: string) => STATUSES[s] ?? s
