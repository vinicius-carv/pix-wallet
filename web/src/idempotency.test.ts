import { renderHook } from '@testing-library/react'
import { useSubmission } from './idempotency'

describe('useSubmission', () => {
  it('retry reuses the key, reset makes a new one', () => {
    const { result } = renderHook(() => useSubmission())
    const first = result.current.retry()
    expect(result.current.retry()).toBe(first)
    result.current.reset()
    expect(result.current.retry()).not.toBe(first)
  })
})
