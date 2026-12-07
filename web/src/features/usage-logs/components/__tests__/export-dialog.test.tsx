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
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from '@tanstack/react-router'
import {
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { toast } from 'sonner'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import { api } from '@/lib/api'
import { ROLE } from '@/lib/roles'
import { STATUS_QUERY_KEY } from '@/lib/status-query'
import { useAuthStore } from '@/stores/auth-store'

import { AnomalyLookupDialog } from '../dialogs/anomaly-lookup-dialog'
import { ExportLogsDialog } from '../dialogs/export-logs-dialog'
import { UsageLogsProvider } from '../usage-logs-provider'

const DAY_MS = 24 * 60 * 60 * 1000
const createObjectURL = vi.fn((_blob: Blob) => 'blob:logs')

beforeEach(() => {
  Object.defineProperty(URL, 'createObjectURL', {
    configurable: true,
    value: createObjectURL,
  })
  Object.defineProperty(URL, 'revokeObjectURL', {
    configurable: true,
    value: vi.fn(),
  })
  vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})
})

afterEach(() => {
  cleanup()
  Reflect.deleteProperty(URL, 'createObjectURL')
  Reflect.deleteProperty(URL, 'revokeObjectURL')
  useAuthStore.getState().auth.reset()
})

function renderExport(options: {
  role: number
  status?: Record<string, unknown>
  search: Record<string, string | number>
}) {
  useAuthStore.setState((state) => ({
    auth: {
      ...state.auth,
      user: { id: 7, username: 'alice', role: options.role },
      accessToken: 'test-token',
      accessExpiresAt: Math.floor(Date.now() / 1000) + 3600,
    },
  }))
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: Infinity } },
  })
  queryClient.setQueryData(STATUS_QUERY_KEY, options.status ?? {})
  const root = createRootRoute()
  const auth = createRoute({ getParentRoute: () => root, id: '_authenticated' })
  const logs = createRoute({
    getParentRoute: () => auth,
    path: '/usage-logs/$section',
    component: () => (
      <UsageLogsProvider>
        <h1>Common Logs</h1>
        <AnomalyLookupDialog
          initialRequestId={String(options.search.requestId ?? '')}
        />
        <ExportLogsDialog />
      </UsageLogsProvider>
    ),
    validateSearch: (search: Record<string, unknown>) => search,
  })
  const query = new URLSearchParams(
    Object.entries(options.search).map(([key, value]) => [key, String(value)])
  )
  const router = createRouter({
    routeTree: root.addChildren([auth.addChildren([logs])]),
    history: createMemoryHistory({
      initialEntries: [`/usage-logs/common?${query}`],
    }),
  })
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
  return router
}

function mockExportResponse(lines: unknown[]) {
  return vi
    .spyOn(globalThis, 'fetch')
    .mockResolvedValue(
      new Response(lines.map((line) => JSON.stringify(line)).join('\n'))
    )
}

const recentRange = () => ({
  startTime: Date.now() - DAY_MS,
  endTime: Date.now(),
})

it('hides Export from users when the administrator turned user export off', async () => {
  renderExport({
    role: ROLE.USER,
    status: { log_export_enabled: false },
    search: recentRange(),
  })

  await screen.findByRole('heading', { name: 'Common Logs' })
  expect(screen.queryByRole('button', { name: 'Export' })).toBeNull()
})

it('keeps Export for administrators when user export is off', async () => {
  renderExport({
    role: ROLE.ADMIN,
    status: { log_export_enabled: false },
    search: recentRange(),
  })

  expect(await screen.findByRole('button', { name: 'Export' })).toBeVisible()
  expect(screen.queryByRole('button', { name: 'Anomaly payloads' })).toBeNull()
})

it('opens a capture by Lanmaas request ID when no normal log or upstream ID exists', async () => {
  const get = vi
    .spyOn(api, 'get')
    .mockResolvedValueOnce({
      data: {
        success: true,
        data: {
          items: [
            {
              id: 33,
              request_id: 'orphan-request',
              attempt: 1,
              channel_id: 15,
            },
          ],
          total: 1,
        },
      },
    })
    .mockResolvedValueOnce({
      data: {
        success: true,
        data: {
          id: 33,
          request_id: 'orphan-request',
          payload: { upstream_response: { body: 'upstream diagnostic' } },
        },
      },
    })
  const user = userEvent.setup()
  renderExport({
    role: ROLE.SUPER_ADMIN,
    search: { requestId: 'orphan-request' },
  })
  await user.click(
    await screen.findByRole('button', { name: 'Anomaly payloads' })
  )
  const dialog = within(screen.getByRole('dialog'))
  expect(dialog.getByLabelText('Request ID')).toHaveValue('orphan-request')
  expect(get).not.toHaveBeenCalled()
  await user.click(dialog.getByRole('button', { name: 'Search' }))
  await user.click(
    await dialog.findByRole('combobox', { name: 'Select a captured attempt' })
  )
  await user.click(
    await screen.findByRole('option', { name: 'Attempt 1 · Channel 15' })
  )
  expect(await dialog.findByText('upstream diagnostic')).toBeVisible()
  expect(get).toHaveBeenCalledWith(
    '/api/log/anomalies?request_id=orphan-request&p=1&page_size=20',
    expect.anything()
  )
  expect(get).toHaveBeenCalledWith('/api/log/anomalies/33', expect.anything())
  get.mockRestore()
})

it('blocks a range longer than the configured limit before any request', async () => {
  const fetchSpy = vi.spyOn(globalThis, 'fetch')
  const user = userEvent.setup()
  renderExport({
    role: ROLE.USER,
    status: { log_max_range_days: 7 },
    search: { startTime: Date.now() - 10 * DAY_MS, endTime: Date.now() },
  })

  await user.click(await screen.findByRole('button', { name: 'Export' }))

  expect(await screen.findByRole('alert')).toHaveTextContent(
    'The time range cannot exceed 7 days'
  )
  expect(
    within(screen.getByRole('dialog')).getByRole('button', { name: 'Export' })
  ).toBeDisabled()
  expect(fetchSpy).not.toHaveBeenCalled()
})

it('downloads the streamed logs of the current filters as CSV', async () => {
  const fetchSpy = mockExportResponse([
    {
      id: 1,
      created_at: 1760000000,
      type: 2,
      content: '',
      token_name: 'prod',
      model_name: 'gpt-4o',
      quota: 0,
      other: '',
      request_id: 'req-2',
    },
    {
      id: 2,
      created_at: 1759990000,
      type: 2,
      content: '',
      token_name: 'prod',
      model_name: 'gpt-4o',
      quota: 0,
      other: '',
      request_id: 'req-1',
    },
    { success: true, message: '', data: { count: 2 } },
  ])
  const success = vi.spyOn(toast, 'success')
  const user = userEvent.setup()
  const range = recentRange()
  renderExport({
    role: ROLE.USER,
    search: {
      ...range,
      model: 'gpt-4o',
      token: 'prod',
      requestId: 'req-2',
      upstreamRequestId: 'upstream-2',
    },
  })

  await user.click(await screen.findByRole('button', { name: 'Export' }))
  const dialog = within(screen.getByRole('dialog'))
  expect(dialog.queryByRole('combobox', { name: 'Export format' })).toBeNull()
  await user.click(dialog.getByRole('button', { name: 'Export' }))

  await waitFor(() => expect(createObjectURL).toHaveBeenCalledTimes(1))
  const [url] = fetchSpy.mock.calls[0]
  const params = new URL(String(url), 'http://localhost').searchParams
  expect(String(url)).toMatch(/^\/api\/log\/self\/export\?/)
  expect(params.get('model_name')).toBe('gpt-4o')
  expect(params.get('token_name')).toBe('prod')
  expect(params.get('request_id')).toBe('req-2')
  expect(params.get('upstream_request_id')).toBe('upstream-2')
  expect(params.get('start_timestamp')).toBe(
    String(Math.floor(range.startTime / 1000))
  )
  expect(params.has('p')).toBe(false)
  expect(params.has('summary_by')).toBe(false)
  const file = createObjectURL.mock.calls[0][0]
  const bytes = new Uint8Array(await file.arrayBuffer())
  expect(bytes.subarray(0, 3)).toEqual(new Uint8Array([0xef, 0xbb, 0xbf]))
  const rows = (await file.text()).trimEnd().split('\r\n')
  expect(rows).toHaveLength(3)
  expect(rows[1]).toContain('"req-2"')
  expect(rows[2]).toContain('"req-1"')
  expect(success).toHaveBeenCalledWith('Exported 2 logs')
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
})

it('exports anomaly metadata across log types for admins', async () => {
  const fetchSpy = mockExportResponse([
    {
      created_at: 1760000000,
      id: 1,
      kind: 'usage',
      attempt: 2,
      model_name: 'glm-5.3-flash',
      channel_id: 12,
      request_id: 'gateway-1',
      upstream_request_id: 'upstream-2',
      upstream_request_id_source: 'response.request_id',
      upstream_request_id_alternates: [
        { id: 'proxy-3', source: 'X-Request-Id' },
      ],
      upstream_status_code: 200,
      client_status_code: 500,
      status_code: 500,
      error_code: 'bad_response_body',
      stream_end_reason: 'handler_stop',
      protocol: 'openai',
      issue_code: 'missing_fields',
      affected_fields: ['prompt_tokens', 'completion_tokens'],
      metrics: {
        http_started_at_ms: 1759999998000,
        http_finished_at_ms: 1760000000000,
        http_duration_ms: 2000,
        http_status_code: 500,
        use_time_seconds: 1,
        first_response_ms: 0,
        prompt_tokens: 12,
        completion_tokens: 0,
        cache_read_tokens: 0,
        quota: 8,
        usage_estimated: false,
      },
    },
    {
      created_at: 1759999999,
      id: 2,
      kind: 'stream',
      request_id: 'legacy',
    },
    { success: true, data: { count: 2 } },
  ])
  const range = recentRange()
  renderExport({
    role: ROLE.ADMIN,
    search: {
      ...range,
      type: '5',
      model: 'glm-5.3-flash',
      channel: '12',
      username: 'alice',
      requestId: 'gateway-1',
      upstreamRequestId: 'upstream-2',
    },
  })

  const user = userEvent.setup()
  await user.click(await screen.findByRole('button', { name: 'Export' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(dialog.getByRole('combobox', { name: 'Export format' }))
  const anomalies = await screen.findByRole('option', {
    name: 'Request anomalies',
  })
  expect(screen.getByRole('option', { name: 'Detailed logs' })).toBeVisible()
  expect(screen.getAllByRole('option')).toHaveLength(2)
  await user.click(anomalies)
  await user.click(dialog.getByRole('button', { name: 'Export' }))

  await waitFor(() => expect(createObjectURL).toHaveBeenCalledTimes(1))
  const url = new URL(String(fetchSpy.mock.calls[0][0]), 'http://localhost')
  expect(url.pathname).toBe('/api/log/anomalies/export')
  expect(Object.fromEntries(url.searchParams)).toEqual({
    model_name: 'glm-5.3-flash',
    channel: '12',
    username: 'alice',
    request_id: 'gateway-1',
    upstream_request_id: 'upstream-2',
    start_timestamp: String(Math.floor(range.startTime / 1000)),
    end_timestamp: String(Math.floor(range.endTime / 1000)),
  })
  const csv = await createObjectURL.mock.calls[0][0].text()
  const rows = csv.trimEnd().split('\r\n')
  expect(rows).toEqual([
    '"Time (UTC)","Model","Channel","Request ID","Upstream Request ID","Upstream Request ID Source","Other Request IDs","Attempt","Type","Status Code","Upstream Status Code","Client Status Code","Gateway Error Code","End Reason","Protocol","Issue code","Affected fields","HTTP Start (UTC)","HTTP End (UTC)","HTTP Duration (ms)","Final HTTP Status Code","Usage Log Duration (s)","First Response (ms)","Input Tokens","Output Tokens","Cache Read","Cache Write","Quota","Usage Estimated"',
    `"${new Date(1760000000 * 1000).toISOString()}","glm-5.3-flash","#12","gateway-1","upstream-2","response.request_id","X-Request-Id=proxy-3","2","usage","500","200","500","bad_response_body","handler_stop","openai","missing_fields","prompt_tokens, completion_tokens","2025-10-09T08:53:18.000Z","2025-10-09T08:53:20.000Z","2000","500","1","0","12","0","0","","8","No"`,
    [
      `"${new Date(1759999999 * 1000).toISOString()}"`,
      '""',
      '""',
      '"legacy"',
      '""',
      '""',
      '""',
      '""',
      '"stream"',
      ...Array.from({ length: 20 }, () => '""'),
    ].join(','),
  ])
})

it('refuses to download a normal log as an anomaly', async () => {
  mockExportResponse([
    { created_at: 1760000000, type: 2, request_id: 'normal', other: '{}' },
    { success: true, data: { count: 1 } },
  ])
  const error = vi.spyOn(toast, 'error')
  renderExport({ role: ROLE.ADMIN, search: recentRange() })

  const user = userEvent.setup()
  await user.click(await screen.findByRole('button', { name: 'Export' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(dialog.getByRole('combobox', { name: 'Export format' }))
  await user.click(
    await screen.findByRole('option', { name: 'Request anomalies' })
  )
  await user.click(dialog.getByRole('button', { name: 'Export' }))

  await waitFor(() =>
    expect(error).toHaveBeenCalledWith('Failed to export logs')
  )
  expect(createObjectURL).not.toHaveBeenCalled()
})

it('limits anomaly export to 31 days and offers the current month preset', async () => {
  const user = userEvent.setup()
  renderExport({
    role: ROLE.ADMIN,
    search: { startTime: Date.now() - 32 * DAY_MS, endTime: Date.now() },
  })

  await user.click(await screen.findByRole('button', { name: 'Export' }))
  const dialog = within(screen.getByRole('dialog'))
  expect(dialog.getByRole('button', { name: 'Export' })).toBeEnabled()
  await user.click(dialog.getByRole('combobox', { name: 'Export format' }))
  await user.click(
    await screen.findByRole('option', { name: 'Request anomalies' })
  )
  expect(dialog.getByRole('alert')).toHaveTextContent(
    'The time range cannot exceed 31 days'
  )
  expect(dialog.getByRole('button', { name: 'Export' })).toBeDisabled()
  await user.click(dialog.getByRole('button', { name: /\d{4}-.* ~ / }))
  expect(await screen.findByRole('button', { name: '7 Days' })).toBeVisible()
  expect(screen.getByRole('button', { name: '30 Days' })).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Current month' }))
  expect(dialog.queryByRole('alert')).toBeNull()
  expect(dialog.getByRole('button', { name: 'Export' })).toBeEnabled()
})

it('reports a server refusal and keeps the dialog open without a download', async () => {
  mockExportResponse([
    {
      success: false,
      message: 'Another log export is running. Try again after it finishes.',
      message_key:
        'Another log export is running. Try again after it finishes.',
    },
  ])
  const error = vi.spyOn(toast, 'error')
  const user = userEvent.setup()
  renderExport({ role: ROLE.ADMIN, search: recentRange() })

  await user.click(await screen.findByRole('button', { name: 'Export' }))
  await user.click(
    within(screen.getByRole('dialog')).getByRole('button', { name: 'Export' })
  )

  await waitFor(() =>
    expect(error).toHaveBeenCalledWith(
      'Another log export is running. Try again after it finishes.'
    )
  )
  expect(createObjectURL).not.toHaveBeenCalled()
  expect(screen.getByRole('dialog')).toBeVisible()
})

it('treats a stream that ends without the success line as a failed export', async () => {
  mockExportResponse([
    {
      id: 1,
      created_at: 1760000000,
      type: 2,
      content: '',
      token_name: 'prod',
      model_name: 'gpt-4o',
      quota: 0,
      other: '',
    },
  ])
  const error = vi.spyOn(toast, 'error')
  const user = userEvent.setup()
  renderExport({ role: ROLE.ADMIN, search: recentRange() })

  await user.click(await screen.findByRole('button', { name: 'Export' }))
  await user.click(
    within(screen.getByRole('dialog')).getByRole('button', { name: 'Export' })
  )

  await waitFor(() =>
    expect(error).toHaveBeenCalledWith('Failed to export logs')
  )
  expect(createObjectURL).not.toHaveBeenCalled()
})
