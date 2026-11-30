import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen } from '@testing-library/react'
import { createInstance } from 'i18next'
import { I18nextProvider } from 'react-i18next'
import { afterEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'

import { RelayDiagnostics } from '../relay-diagnostics'

vi.mock('@/lib/api', () => ({ api: { get: vi.fn() } }))
afterEach(() => vi.clearAllMocks())

async function renderDiagnostics(isRoot: boolean) {
  const i18n = createInstance()
  await i18n.init({ lng: 'en', resources: { en: { translation: {} } } })
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  return render(
    <I18nextProvider i18n={i18n}>
      <QueryClientProvider client={queryClient}>
        <RelayDiagnostics
          isRoot={isRoot}
          requestId='request-1'
          attempts={[{ upstream_status: 504, missing_id: 'no_request_id' }]}
        />
      </QueryClientProvider>
    </I18nextProvider>
  )
}

test('administrators see diagnostic metadata without fetching root evidence', async () => {
  await renderDiagnostics(false)
  expect(screen.getByText(/no_request_id/)).toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: 'Load Failure Evidence' })
  ).not.toBeInTheDocument()
  expect(api.get).not.toHaveBeenCalled()
})

test('root evidence is fetched on demand and unavailable evidence can be retried', async () => {
  vi.mocked(api.get).mockRejectedValueOnce(new Error('not found'))
  vi.mocked(api.get).mockResolvedValueOnce({
    data: { response_prefix: 'upstream detail' },
  })
  await renderDiagnostics(true)
  expect(api.get).not.toHaveBeenCalled()
  fireEvent.click(screen.getByRole('button', { name: 'Load Failure Evidence' }))
  expect(await screen.findByText('Evidence Unavailable')).toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
  expect(await screen.findByText(/upstream detail/)).toBeInTheDocument()
  expect(screen.queryByText('Evidence Unavailable')).not.toBeInTheDocument()
})
