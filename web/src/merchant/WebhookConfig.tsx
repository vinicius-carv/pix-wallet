import { useEffect, useState } from 'react'
import { ApiError, deleteWebhook, getWebhook, putWebhook } from '../api'
import { errorText } from '../messages'

export function WebhookConfig({ merchantAccountId, onChanged }: { merchantAccountId: string; onChanged?: () => void }) {
  const [url, setUrl] = useState('')
  const [secret, setSecret] = useState<string | null>(null) // component state only, never persisted
  const [error, setError] = useState<unknown>(null)
  const [copied, setCopied] = useState<string | null>(null)

  useEffect(() => {
    let stopped = false
    setSecret(null)
    setError(null)
    setUrl('')
    getWebhook(merchantAccountId).then((w) => { if (!stopped) setUrl(w.url) }).catch((err) => { if (!stopped && !(err instanceof ApiError && err.status === 404)) setError(err) }) // 404 = not configured
    return () => { stopped = true }
  }, [merchantAccountId])

  async function save(e: React.FormEvent) {
    e.preventDefault()
    setError(null)
    setSecret(null)
    setCopied(null)
    try {
      const saved = await putWebhook(merchantAccountId, url)
      setUrl(saved.url)
      setSecret(saved.secret)
      onChanged?.()
    } catch (err) { setError(err) }
  }

  async function remove() {
    setError(null)
    try { await deleteWebhook(merchantAccountId); setUrl(''); setSecret(null); onChanged?.() } catch (err) { setError(err) }
  }

  async function copy(text: string) {
    try { await navigator.clipboard.writeText(text); setCopied('Copiado') } catch { setCopied('Não foi possível copiar') }
  }

  return (
    <section>
      <form onSubmit={save}>
        <h3>Webhook</h3>
        <label>URL do webhook <input value={url} onChange={(e) => { setUrl(e.target.value); setError(null) }} /></label>
        <button type="submit">Salvar</button>
        <button type="button" onClick={remove}>Remover</button>
        {error != null && <span role="alert" className="error">{errorText(error)}</span>}
      </form>
      {secret && (
        <div>
          <p>Segredo: <code>{secret}</code> <button type="button" onClick={() => copy(secret)}>Copiar</button> {copied}</p>
          <p>Guarde este segredo agora: ele não será exibido novamente.</p>
        </div>
      )}
    </section>
  )
}
