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
  act,
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { afterEach, expect, test, vi } from 'vitest'

import { SectionPageLayout } from '@/components/layout'
import { api } from '@/lib/api'
import {
  DEFAULT_CURRENCY_CONFIG,
  useSystemConfigStore,
} from '@/stores/system-config-store'

import { ReconciliationTable } from '../components/reconciliation-table'
import type { ReconciliationBillsResponse } from '../types'

const clients: QueryClient[] = []
afterEach(() => {
  cleanup()
  for (const client of clients.splice(0)) client.clear()
  useSystemConfigStore
    .getState()
    .setConfig({ currency: { ...DEFAULT_CURRENCY_CONFIG } })
})

test('pagination changes rows, retains the filtered total, and shows the full result count', async () => {
  const pending: Array<(value: { data: ReconciliationBillsResponse }) => void> =
    []
  vi.spyOn(api, 'get').mockImplementation(
    () => new Promise((resolve) => pending.push(resolve))
  )
  useSystemConfigStore.getState().setConfig({
    currency: { ...DEFAULT_CURRENCY_CONFIG, quotaDisplayType: 'USD' },
  })
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  clients.push(client)
  const filters = {
    startDate: '2026-09-01',
    endDate: '2026-09-30',
    granularity: 'day' as const,
  }
  function Page(props: { userId?: number }) {
    const [page, setPage] = useState(1)
    return (
      <QueryClientProvider client={client}>
        <SectionPageLayout>
          <SectionPageLayout.Content>
            <ReconciliationTable
              key={props.userId ?? 'all'}
              params={{ ...filters, userId: props.userId, page, pageSize: 20 }}
              onPaginationChange={setPage}
            />
          </SectionPageLayout.Content>
        </SectionPageLayout>
      </QueryClientProvider>
    )
  }
  const response = (
    name: string,
    amount: number
  ): { data: ReconciliationBillsResponse } => ({
    data: {
      success: true,
      data: {
        page: 1,
        page_size: 20,
        total: 31,
        total_quota: amount * 500000,
        total_amount_usd: amount,
        items: [
          {
            user_id: 1,
            username: name,
            period: '2026-09-01',
            model_name: 'model-a',
            quota: 500000,
            amount_usd: 1,
          },
        ],
      },
    },
  })
  const resolveNext = async (name: string, amount: number) => {
    await waitFor(() => expect(pending).toHaveLength(1))
    const resolve = pending.shift()
    expect(resolve).toBeDefined()
    await act(async () => resolve?.(response(name, amount)))
  }
  const view = render(<Page />)
  expect(screen.getByText(/Filtered total/)).not.toHaveTextContent('1,234')
  await resolveNext('alice', 1234)
  expect(await screen.findByText('alice')).toBeVisible()
  expect(screen.getByText(/Filtered total/)).toHaveTextContent('1,234.00')
  expect(screen.getByText('31')).toBeVisible()
  await userEvent.click(screen.getByRole('button', { name: 'Go to next page' }))
  await waitFor(() =>
    expect(api.get).toHaveBeenLastCalledWith(
      '/api/reconciliation/bills',
      expect.objectContaining({ params: expect.objectContaining({ p: 2 }) })
    )
  )
  expect(screen.getByText(/Filtered total/)).toHaveTextContent('1,234.00')
  await resolveNext('bob', 1500)
  expect(await screen.findByText('bob')).toBeVisible()
  expect(screen.queryByText('alice')).not.toBeInTheDocument()
  expect(screen.getByText(/Filtered total/)).toHaveTextContent('1,234.00')
  view.rerender(<Page userId={2} />)
  expect(screen.getByText(/Filtered total/)).not.toHaveTextContent('1,234')
  await resolveNext('bob-filtered', 2000)
  expect(await screen.findByText('bob-filtered')).toBeVisible()
  expect(screen.getByText(/Filtered total/)).toHaveTextContent('2,000.00')
})

test('renders request counts and distinguishes unavailable historical usage from zero tokens', async () => {
  const row = {
    period: '2026-09',
    model_name: 'test-model',
    quota: 500000,
    amount_usd: 1,
  }
  const response: ReconciliationBillsResponse = {
    success: true,
    data: {
      page: 1,
      page_size: 20,
      total: 3,
      total_quota: 1500000,
      total_amount_usd: 3,
      items: [
        {
          ...row,
          user_id: 7,
          username: 'alice',
          log_count: 1200,
          token_total: 64000,
        },
        { ...row, user_id: 8, username: 'bob', log_count: 3, token_total: 0 },
        {
          ...row,
          user_id: 9,
          username: 'carol',
          log_count: 2,
          token_total: null,
        },
      ],
    },
  }
  vi.spyOn(api, 'get').mockResolvedValue({ data: response })
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  clients.push(client)
  render(
    <QueryClientProvider client={client}>
      <SectionPageLayout>
        <SectionPageLayout.Content>
          <ReconciliationTable
            params={{
              startDate: '2026-09-01',
              endDate: '2026-09-30',
              granularity: 'month',
              page: 1,
              pageSize: 20,
            }}
            onPaginationChange={() => {}}
          />
        </SectionPageLayout.Content>
      </SectionPageLayout>
    </QueryClientProvider>
  )

  expect(screen.getByRole('columnheader', { name: 'Requests' })).toBeVisible()
  expect(
    screen.getByRole('columnheader', { name: 'Total tokens' })
  ).toBeVisible()
  const alice = within(await screen.findByRole('row', { name: /alice/ }))
  expect(alice.getByRole('cell', { name: '1,200' })).toBeVisible()
  expect(alice.getByRole('cell', { name: '64,000' })).toBeVisible()
  const bob = within(screen.getByRole('row', { name: /bob/ }))
  expect(bob.getByRole('cell', { name: '0' })).toBeVisible()
  const carol = within(screen.getByRole('row', { name: /carol/ }))
  expect(carol.getByRole('cell', { name: 'Not available' })).toBeVisible()
})
