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

import { useQuery } from '@tanstack/react-query'
import { useId, useState } from 'react'
import { useTranslation } from 'react-i18next'

import { CopyButton } from '@/components/copy-button'
import { Button } from '@/components/ui/button'
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'

import { getAnomalyLogDetail, getAnomalyLogs } from '../../api'
import type { CapturedMessage } from '../../types'
import { DetailRow, DetailSection } from './log-detail-layout'

const pageSize = 20

export function CapturedAnomalyPayload({ requestId }: { requestId: string }) {
  const { t } = useTranslation()
  const contentId = useId()
  const [open, setOpen] = useState(false)

  return (
    <div className='min-w-0 space-y-2'>
      <Button
        type='button'
        variant='outline'
        size='sm'
        aria-controls={contentId}
        aria-expanded={open}
        onClick={() => setOpen(!open)}
      >
        {t('Captured request and response')}
      </Button>
      <div id={contentId} hidden={!open}>
        {open && <CapturedAnomalyAttempts requestId={requestId} />}
      </div>
    </div>
  )
}

export function CapturedAnomalyAttempts({ requestId }: { requestId: string }) {
  const { t } = useTranslation()
  const [page, setPage] = useState(1)
  const [selectedId, setSelectedId] = useState<number | null>(null)
  const attempts = useQuery({
    queryKey: ['anomaly-log-attempts', requestId, page],
    queryFn: ({ signal }) => getAnomalyLogs(requestId, page, pageSize, signal),
    gcTime: 0,
    meta: { errorToast: false },
    retry: false,
    refetchOnWindowFocus: false,
  })

  if (attempts.isPending) {
    return (
      <p role='status' className='text-muted-foreground text-xs'>
        {t('Loading...')}
      </p>
    )
  }
  if (attempts.isError) {
    return <CaptureLoadError retry={() => void attempts.refetch()} />
  }
  const items = attempts.data.items ?? []
  if (items.length === 0 && page === 1) {
    return (
      <p role='status' className='text-muted-foreground text-xs'>
        {t('No captured request or response for this request.')}
      </p>
    )
  }
  const choices = items.map((item) => ({
    value: item.id,
    label: [
      item.attempt ? `${t('Attempt')} ${item.attempt}` : `#${item.id}`,
      item.channel_id ? `${t('Channel')} ${item.channel_id}` : '',
      item.error_code || item.issue_code || item.kind || '',
    ]
      .filter(Boolean)
      .join(' · '),
  }))
  const onPageChange = (nextPage: number) => {
    setSelectedId(null)
    setPage(nextPage)
  }

  return (
    <div className='min-w-0 space-y-2'>
      {items.length > 0 && (
        <Select
          items={choices}
          value={selectedId}
          onValueChange={setSelectedId}
        >
          <SelectTrigger
            className='w-full'
            aria-label={t('Select a captured attempt')}
          >
            <SelectValue placeholder={t('Select a captured attempt')} />
          </SelectTrigger>
          <SelectContent>
            <SelectGroup>
              {choices.map((choice) => (
                <SelectItem key={choice.value} value={choice.value}>
                  {choice.label}
                </SelectItem>
              ))}
            </SelectGroup>
          </SelectContent>
        </Select>
      )}
      {attempts.data.total > pageSize && (
        <div className='flex gap-2'>
          <Button
            type='button'
            size='sm'
            variant='outline'
            disabled={page <= 1}
            onClick={() => onPageChange(page - 1)}
          >
            {t('Previous')}
          </Button>
          <Button
            type='button'
            size='sm'
            variant='outline'
            disabled={page * pageSize >= attempts.data.total}
            onClick={() => onPageChange(page + 1)}
          >
            {t('Next')}
          </Button>
        </div>
      )}
      {selectedId !== null && (
        <CapturedAttemptDetail key={selectedId} id={selectedId} />
      )}
    </div>
  )
}

function CapturedAttemptDetail({ id }: { id: number }) {
  const { t } = useTranslation()
  const detail = useQuery({
    queryKey: ['anomaly-log-payload', id],
    queryFn: ({ signal }) => getAnomalyLogDetail(id, signal),
    gcTime: 0,
    meta: { errorToast: false },
    retry: false,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  })

  if (detail.isPending) {
    return (
      <p role='status' className='text-muted-foreground text-xs'>
        {t('Loading...')}
      </p>
    )
  }
  if (detail.isError) {
    return <CaptureLoadError retry={() => void detail.refetch()} />
  }

  const record = detail.data
  const payload = record.payload
  return (
    <div className='min-w-0 space-y-2'>
      {record.upstream_request_id && (
        <DetailRow
          label={t('Upstream Request ID')}
          value={record.upstream_request_id}
          mono
        />
      )}
      {record.upstream_request_id_source && (
        <DetailRow
          label={t('Upstream Request ID Source')}
          value={record.upstream_request_id_source}
          mono
        />
      )}
      {record.upstream_request_id_alternates &&
        record.upstream_request_id_alternates.length > 0 && (
          <DetailRow
            label={t('Other Request IDs')}
            value={record.upstream_request_id_alternates
              .map((entry) => `${entry.source}=${entry.id}`)
              .join(', ')}
            mono
          />
        )}
      {!!record.upstream_status_code && (
        <DetailRow
          label={t('Upstream Status Code')}
          value={record.upstream_status_code}
          mono
        />
      )}
      {!!record.status_code && (
        <DetailRow label={t('Status Code')} value={record.status_code} mono />
      )}
      {!!record.client_status_code && (
        <DetailRow
          label={t('Client Status Code')}
          value={record.client_status_code}
          mono
        />
      )}
      {record.stream_end_reason && (
        <DetailRow
          label={t('End Reason')}
          value={record.stream_end_reason}
          mono
        />
      )}
      {record.affected_fields && record.affected_fields.length > 0 && (
        <DetailRow
          label={t('Affected fields')}
          value={record.affected_fields.join(', ')}
          mono
        />
      )}
      <CapturedMessageSection
        label={t('Client request')}
        message={payload?.client_request}
      />
      <CapturedMessageSection
        label={t('Upstream request')}
        message={payload?.upstream_request}
      />
      <CapturedMessageSection
        label={t('Upstream response')}
        message={payload?.upstream_response}
      />
      {payload?.upstream_anomaly_frame && (
        <CapturedMessageSection
          label={t('Failed upstream SSE event')}
          message={payload.upstream_anomaly_frame}
        />
      )}
      <CapturedMessageSection
        label={t('Client response')}
        message={payload?.client_response}
        unavailableReason={payload?.client_response_unavailable_reason}
      />
    </div>
  )
}

function CaptureLoadError({ retry }: { retry: () => void }) {
  const { t } = useTranslation()
  return (
    <div className='flex items-center gap-2'>
      <p role='alert' className='text-destructive text-xs'>
        {t('Failed to load captured data')}
      </p>
      <Button type='button' size='sm' variant='outline' onClick={retry}>
        {t('Retry')}
      </Button>
    </div>
  )
}

function CapturedMessageSection({
  label,
  message,
  unavailableReason,
}: {
  label: string
  message?: CapturedMessage | null
  unavailableReason?: string
}) {
  const { t } = useTranslation()
  const headers = message?.headers
  const reason = message?.body_omitted_reason || unavailableReason
  return (
    <DetailSection label={label}>
      {message?.method && (
        <DetailRow label={t('Method')} value={message.method} mono />
      )}
      {message?.path && (
        <DetailRow label={t('Path')} value={message.path} mono />
      )}
      {!!message?.status_code && (
        <DetailRow label={t('Status Code')} value={message.status_code} mono />
      )}
      {headers && Object.keys(headers).length > 0 && (
        <CapturedText
          label={t('Headers')}
          text={JSON.stringify(headers, null, 2)}
        />
      )}
      {message?.body && <CapturedText label={t('Body')} text={message.body} />}
      {message?.body === '' && (
        <DetailRow label={t('Body')} value={t('Empty')} muted />
      )}
      {reason && <DetailRow label={t('Reason')} value={reason} mono />}
      {!message && !reason && (
        <p className='text-muted-foreground text-xs'>{t('Not available')}</p>
      )}
      {(message?.body_truncated ||
        (!reason && message?.body_complete === false)) && (
        <p className='text-muted-foreground text-xs'>
          {message.body_truncated
            ? t('Body capture was truncated.')
            : t('Body capture is incomplete.')}
        </p>
      )}
      {!!message?.body_redacted && (
        <p className='text-muted-foreground text-xs'>
          {t('Body contains masked values.')}
        </p>
      )}
    </DetailSection>
  )
}

function CapturedText({ label, text }: { label: string; text: string }) {
  return (
    <div className='min-w-0 space-y-1'>
      <div className='flex items-center justify-between gap-2'>
        <span className='text-muted-foreground text-xs'>{label}</span>
        <CopyButton value={text} className='size-5' />
      </div>
      <pre
        role='region'
        aria-label={label}
        tabIndex={0}
        className='bg-background max-h-64 min-w-0 overflow-auto rounded border p-2 font-mono text-xs wrap-anywhere whitespace-pre-wrap'
      >
        {text}
      </pre>
    </div>
  )
}
