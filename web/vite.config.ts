/// <reference types="vitest/config" />
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const proxy = (port: number, prefix: string) => ({
  target: `http://127.0.0.1:${port}`,
  changeOrigin: true,
  rewrite: (p: string) => p.replace(new RegExp(`^${prefix}`), ''),
})

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      '/api/accounts': proxy(8081, '/api/accounts'),
      '/api/payments': proxy(8082, '/api/payments'),
      '/api/ledger': proxy(8083, '/api/ledger'),
      '/api/notifications': proxy(8084, '/api/notifications'),
    },
  },
  test: { environment: 'jsdom', globals: true, setupFiles: ['./src/setup.ts'] },
})
