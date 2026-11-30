/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'

import type { UsageLog } from '../../data/schema'
import type { LogOtherData } from '../../types'
import { DetailsDialog } from '../dialogs/details-dialog'

const queryClients: QueryClient[] = []

function makeLog(other: LogOtherData): UsageLog {
  return {
    id: 1,
    user_id: 1,
    created_at: 1,
    type: 5,
    content: 'request rejected',
    username: 'user',
    token_name: 'token',
    model_name: 'gpt-test',
    quota: 0,
    prompt_tokens: 0,
    completion_tokens: 0,
    use_time: 0,
    is_stream: false,
    channel: 1,
    channel_name: 'channel',
    token_id: 1,
    group: 'default',
    ip: '',
    other: JSON.stringify(other),
    request_id: 'req-1',
    upstream_request_id: '',
  }
}

function renderDetails(isAdmin: boolean, isRoot = false) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const freshAt = Date.now() + 60_000
  queryClient.setQueryData(['status'], {}, { updatedAt: freshAt })
  queryClients.push(queryClient)

  return render(
    <QueryClientProvider client={queryClient}>
      <DetailsDialog
        log={makeLog({
          admin_info: {
            reject_reason: 'blocked by channel policy',
          },
        })}
        isAdmin={isAdmin}
        isRoot={isRoot}
        open
        onOpenChange={() => undefined}
      />
    </QueryClientProvider>
  )
}

afterEach(() => {
  for (const queryClient of queryClients) {
    queryClient.clear()
  }
  queryClients.length = 0
})

describe('captured relay anomaly payloads', () => {
  test('the details entry point is hidden from ordinary administrators', () => {
    renderDetails(true)
    expect(
      screen.queryByRole('button', { name: 'Captured request and response' })
    ).toBeNull()
  })

  test('loads the selected attempt on demand and displays its body as text', async () => {
    const body = '<strong data-captured-response>provider body</strong>'
    const frame = 'data: <em data-captured-sse>malformed event</em>'
    const get = vi
      .spyOn(api, 'get')
      .mockResolvedValueOnce({
        data: {
          success: true,
          data: {
            items: [
              { id: 42, request_id: 'req-1', attempt: 2, channel_id: 15 },
              { id: 36, request_id: 'req-1', attempt: 1, channel_id: 15 },
            ],
            total: 2,
          },
        },
      })
      .mockResolvedValueOnce({
        data: {
          success: true,
          data: {
            id: 42,
            request_id: 'req-1',
            upstream_request_id: 'provider-req-2',
            payload: {
              client_request: { body: 'client input' },
              upstream_request: { headers: { authorization: ['[REDACTED]'] } },
              upstream_response: { body, body_truncated: true },
              upstream_anomaly_frame: { body: frame },
              client_response: { body: 'gateway error' },
            },
          },
        },
      })
    const user = userEvent.setup()
    renderDetails(true, true)
    expect(
      get.mock.calls.filter(([url]) => url.includes('/anomalies'))
    ).toHaveLength(0)

    const toggle = screen.getByRole('button', {
      name: 'Captured request and response',
    })
    await user.click(toggle)
    const select = await screen.findByRole('combobox', {
      name: 'Select a captured attempt',
    })
    expect(get).toHaveBeenCalledWith(
      '/api/log/anomalies?request_id=req-1&p=1&page_size=20',
      expect.anything()
    )
    expect(get).not.toHaveBeenCalledWith(
      '/api/log/anomalies/42',
      expect.anything()
    )
    await user.click(select)
    await user.click(
      await screen.findByRole('option', { name: 'Attempt 2 · Channel 15' })
    )

    expect(await screen.findByText(body)).toBeVisible()
    expect(document.querySelector('[data-captured-response]')).toBeNull()
    expect(screen.getByText('Failed upstream SSE event')).toBeVisible()
    expect(screen.getByText(frame)).toBeVisible()
    expect(document.querySelector('[data-captured-sse]')).toBeNull()
    expect(screen.getByText('provider-req-2')).toBeVisible()
    expect(screen.getByText('client input')).toBeVisible()
    expect(screen.getByText(/\[REDACTED\]/)).toBeVisible()
    expect(screen.getByText('gateway error')).toBeVisible()
    expect(screen.getByText('Body capture was truncated.')).toBeVisible()
    expect(get).toHaveBeenCalledWith('/api/log/anomalies/42', expect.anything())

    await user.click(toggle)
    expect(screen.queryByText(body)).toBeNull()
    get.mockRestore()
  })
})

describe('usage log reject reason', () => {
  test('shows the nested admin reject reason to admins', () => {
    renderDetails(true)

    expect(screen.getByText('Reject Reason')).toBeInTheDocument()
    expect(screen.getByText('blocked by channel policy')).toBeInTheDocument()
  })

  test('hides the nested admin reject reason from non-admin users', () => {
    renderDetails(false)

    expect(screen.queryByText('Reject Reason')).toBeNull()
    expect(screen.queryByText('blocked by channel policy')).toBeNull()
  })
})
