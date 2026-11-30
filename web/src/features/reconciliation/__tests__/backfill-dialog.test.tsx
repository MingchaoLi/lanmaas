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
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { toast } from 'sonner'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'
import { ROLE } from '@/lib/roles'
import { useAuthStore } from '@/stores/auth-store'

import { ReconciliationBackfillDialog } from '../components/reconciliation-backfill-dialog'

const client = new QueryClient()

beforeEach(() => {
  vi.setSystemTime(new Date(2026, 10, 28, 12))
})

afterEach(() => {
  cleanup()
  client.clear()
  useAuthStore.getState().auth.setUser(null)
  vi.useRealTimers()
  vi.restoreAllMocks()
})

function renderBackfill(role: number = ROLE.SUPER_ADMIN) {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'test', role })
  render(
    <QueryClientProvider client={client}>
      <ReconciliationBackfillDialog />
    </QueryClientProvider>
  )
  return userEvent.setup()
}

async function chooseDate(
  user: ReturnType<typeof userEvent.setup>,
  label: 'Start date' | 'End date',
  date: RegExp
) {
  const trigger = screen.getByRole('button', { name: label })
  await user.click(trigger)
  await user.click(await screen.findByRole('button', { name: date }))
  if (trigger.getAttribute('aria-expanded') === 'true') {
    await user.keyboard('{Escape}')
  }
}

const sourceConfirmation = /original usage logs are complete/
const earlierDate = /November 3rd, 2026/
const laterDate = /November 5th, 2026/

test('administrator without Root access does not see the backfill action', () => {
  renderBackfill(ROLE.ADMIN)
  expect(
    screen.queryByRole('button', { name: 'History rebuild' })
  ).not.toBeInTheDocument()
})

test('submits the chosen inclusive dates once after source confirmation', async () => {
  const pending: Array<(value: { data: unknown }) => void> = []
  const post = vi
    .spyOn(api, 'post')
    .mockImplementation(() => new Promise((accept) => pending.push(accept)))
  const success = vi.spyOn(toast, 'success').mockReturnValue('test')
  const user = renderBackfill()
  await user.click(screen.getByRole('button', { name: 'History rebuild' }))
  const dialog = screen.getByRole('dialog', { name: 'History rebuild' })
  expect(dialog).toHaveAccessibleDescription(
    /dashboard and reconciliation Token totals.*Recorded charges stay the same/
  )
  const submit = within(dialog).getByRole('button', { name: 'Submit backfill' })
  expect(submit).toBeDisabled()
  await chooseDate(user, 'Start date', earlierDate)
  await chooseDate(user, 'End date', laterDate)
  expect(submit).toBeDisabled()
  await user.click(screen.getByRole('checkbox', { name: sourceConfirmation }))
  await waitFor(() => expect(submit).toBeEnabled())

  await user.click(submit)
  await waitFor(() => expect(submit).toBeDisabled())
  await user.click(submit)
  expect(post).toHaveBeenCalledExactlyOnceWith(
    '/api/system-task/history-rebuild',
    { start_date: '2026-11-03', end_date: '2026-11-05', source_complete: true }
  )
  expect(pending).toHaveLength(1)
  pending[0]({ data: { success: true, data: { task_id: 'backfill-test' } } })
  await waitFor(() => expect(dialog).not.toBeInTheDocument())
  expect(success).toHaveBeenCalledWith('History rebuild queued', {
    description: 'backfill-test',
  })
})

test('blocks inverted dates until the user corrects the range', async () => {
  const user = renderBackfill()
  await user.click(screen.getByRole('button', { name: 'History rebuild' }))
  await chooseDate(user, 'End date', earlierDate)
  await chooseDate(user, 'Start date', laterDate)
  await user.click(screen.getByRole('checkbox', { name: sourceConfirmation }))
  expect(
    await screen.findByText('Start date must not be later than end date')
  ).toBeVisible()
  const submit = screen.getByRole('button', { name: 'Submit backfill' })
  expect(submit).toBeDisabled()

  await chooseDate(user, 'End date', laterDate)
  await waitFor(() => expect(submit).toBeEnabled())
})

test.for([
  {
    status: 409,
    message: 'A history rebuild is already active',
  },
  {
    status: 200,
    message: 'The selected day has not closed.',
  },
  {
    status: 400,
    message: 'Enable a dedicated history worker before starting a rebuild',
  },
])(
  'shows submission failure and keeps dates editable (HTTP $status)',
  async ({ status, message }) => {
    const post = vi.spyOn(api, 'post')
    if (status === 200) {
      post.mockResolvedValue({ data: { success: false, message } })
    } else {
      post.mockRejectedValue({
        response: {
          status,
          data: { success: false, message, message_key: message },
        },
      })
    }
    const failure = vi.spyOn(toast, 'error').mockReturnValue('test')
    const user = renderBackfill()
    await user.click(screen.getByRole('button', { name: 'History rebuild' }))
    await chooseDate(user, 'Start date', earlierDate)
    await chooseDate(user, 'End date', laterDate)
    await user.click(screen.getByRole('checkbox', { name: sourceConfirmation }))
    const submit = screen.getByRole('button', { name: 'Submit backfill' })
    await waitFor(() => expect(submit).toBeEnabled())
    await user.click(submit)
    await waitFor(() => expect(failure).toHaveBeenCalledWith(message))
    expect(
      screen.getByRole('dialog', { name: 'History rebuild' })
    ).toBeVisible()
    expect(submit).toBeEnabled()
  }
)
