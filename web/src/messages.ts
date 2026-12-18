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
  INVALID_WEBHOOK_URL: 'URL de webhook inválida',
  NOT_A_MERCHANT: 'A conta não é de um lojista',
  WEBHOOK_NOT_CONFIGURED: 'Webhook não configurado',
  FRAUD_SUSPECTED: 'Recusada pela análise de segurança',
  FRAUD_TIMEOUT: 'Análise de segurança indisponível, tente novamente',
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
  FRAUD_PENDING: 'Em análise de segurança',
  REJECTED_FRAUD: 'Recusada pela análise de segurança',
  DELIVERED: 'Entregue',
  DEAD: 'Falhou definitivamente',
  DISCARDED: 'Descartada',
}

const NOTIFICATIONS: Record<string, string> = {
  DEPOSIT_RECEIVED: 'Depósito recebido',
  TRANSFER_SENT: 'Transferência enviada',
  TRANSFER_RECEIVED: 'Transferência recebida',
  CHARGE_PAID: 'Cobrança paga',
  CHARGE_RECEIVED: 'Cobrança recebida',
  REFUND_SENT: 'Devolução enviada',
  REFUND_RECEIVED: 'Devolução recebida',
  TRANSFER_FAILED: 'Transferência não concluída',
  CHARGE_EXPIRED: 'Cobrança expirada',
}
export const notificationLabel = (t: string) => NOTIFICATIONS[t] ?? t

const EVENTS: Record<string, string> = {
  'charge.paid': 'Cobrança paga',
  'charge.expired': 'Cobrança expirada',
  'refund.completed': 'Devolução concluída',
  'refund.failed': 'Devolução falhou',
}
export const eventLabel = (t: string) => EVENTS[t] ?? t

export const RETRY_HINT = 'Edite os dados para tentar novamente'
// A 4xx is stored under the Idempotency-Key and replayed on retry, so only an edit helps.
export const needsEdit = (e: unknown) => e instanceof ApiError && e.status < 500

export const statusLabel = (s: string) => STATUSES[s] ?? s
