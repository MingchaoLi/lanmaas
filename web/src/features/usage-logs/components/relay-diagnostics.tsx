import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'

import { CopyButton } from '@/components/copy-button'
import { ErrorState } from '@/components/error-state'
import { Button } from '@/components/ui/button'
import { api } from '@/lib/api'

interface RelayDiagnosticsProps {
  requestId: string
  attempts: Record<string, unknown>[]
  isRoot: boolean
  nodeName?: string
  capture?: string
  omitted?: number
}

export function RelayDiagnostics(props: RelayDiagnosticsProps) {
  const { t } = useTranslation()
  const [requested, setRequested] = useState(false)
  const evidence = useQuery({
    queryKey: ['relay-diagnostics', props.requestId],
    queryFn: async () => {
      const response = await api.get<unknown>(
        `/api/log/diagnostics/${encodeURIComponent(props.requestId)}`
      )
      return response.data
    },
    enabled: requested && props.isRoot,
    retry: false,
    gcTime: 0,
    staleTime: Infinity,
    meta: { errorToast: false },
  })
  const text = JSON.stringify(
    props.isRoot && evidence.data
      ? evidence.data
      : {
          node: props.nodeName,
          capture: props.capture,
          omitted_exchanges: props.omitted,
          attempts: props.attempts,
        },
    null,
    2
  )

  return (
    <div className='min-w-0 space-y-2'>
      <div className='flex items-center gap-2'>
        <CopyButton value={text} />
        {props.isRoot && props.requestId ? (
          <Button
            variant='outline'
            size='sm'
            disabled={evidence.isFetching}
            onClick={() => setRequested(true)}
          >
            {t('Load Failure Evidence')}
          </Button>
        ) : null}
      </div>
      {evidence.isError ? (
        <ErrorState
          title={t('Evidence Unavailable')}
          description={t(
            'Evidence may be disabled, expired, evicted, or stored on another node.'
          )}
          onRetry={() => void evidence.refetch()}
          className='min-h-0'
        />
      ) : null}
      <pre className='bg-muted max-h-96 overflow-auto rounded-md p-3 text-xs break-all whitespace-pre-wrap'>
        {text}
      </pre>
    </div>
  )
}
