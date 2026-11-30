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

import { useId, useState } from 'react'
import { useTranslation } from 'react-i18next'

import { Dialog } from '@/components/dialog'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'

import { useLogsViewScope } from '../usage-logs-provider'
import { CapturedAnomalyAttempts } from './captured-anomaly-payload'

export function AnomalyLookupDialog({
  initialRequestId = '',
}: {
  initialRequestId?: string
}) {
  const { t } = useTranslation()
  const { isRootView } = useLogsViewScope()
  const fieldId = useId()
  const [open, setOpen] = useState(false)
  const [input, setInput] = useState('')
  const [requestId, setRequestId] = useState('')

  if (!isRootView) return null

  return (
    <Dialog
      open={open}
      onOpenChange={(nextOpen) => {
        setOpen(nextOpen)
        setRequestId('')
        if (nextOpen) setInput(initialRequestId)
      }}
      title={t('Anomaly payloads')}
      description={t('Find captured requests by Lanmaas request ID.')}
      trigger={
        <Button variant='outline' type='button'>
          {t('Anomaly payloads')}
        </Button>
      }
      contentHeight='min(64dvh, 620px)'
    >
      <div className='min-w-0 space-y-4'>
        <form
          className='space-y-2'
          onSubmit={(event) => {
            event.preventDefault()
            setRequestId(input.trim())
          }}
        >
          <Label htmlFor={fieldId}>{t('Request ID')}</Label>
          <div className='flex items-center gap-2'>
            <Input
              id={fieldId}
              required
              className='min-w-0 font-mono'
              value={input}
              onChange={(event) => setInput(event.target.value)}
            />
            <Button type='submit' disabled={!input.trim()}>
              {t('Search')}
            </Button>
          </div>
        </form>
        {open && requestId && (
          <CapturedAnomalyAttempts key={requestId} requestId={requestId} />
        )}
      </div>
    </Dialog>
  )
}
