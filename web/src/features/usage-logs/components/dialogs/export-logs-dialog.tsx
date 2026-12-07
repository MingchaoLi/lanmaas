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
import { getRouteApi } from '@tanstack/react-router'
import { Loader2 } from 'lucide-react'
import { useId, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import { Dialog } from '@/components/dialog'
import { Button } from '@/components/ui/button'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { useStatus } from '@/hooks/use-status'
import dayjs from '@/lib/dayjs'
import { handleServerError } from '@/lib/handle-server-error'

import { exportAnomalyLogs, exportLogs } from '../../api'
import {
  downloadCsv,
  getAnomalyCsvHeader,
  getAnomalyCsvRow,
  getLogCsvHeader,
  getLogCsvRow,
  toCsvLine,
} from '../../lib/export'
import { buildApiParams, getDefaultTimeRange } from '../../lib/utils'
import { CompactDateTimeRangePicker } from '../compact-date-time-range-picker'
import { useLogsViewScope } from '../usage-logs-provider'

const route = getRouteApi('/_authenticated/usage-logs/$section')
const DAY_MS = 24 * 60 * 60 * 1000
const DEFAULT_MAX_RANGE_DAYS = 365
const ANOMALY_MAX_RANGE_DAYS = 31
type ExportFormat = 'detail' | 'anomalies'

/**
 * Export button for the common logs page. It asks for the time range, then
 * downloads the logs of the current view with the page's other filters as a
 * CSV file. Administrators in the all-users view export every user's logs.
 */
export function ExportLogsDialog() {
  const { t } = useTranslation()
  const searchParams = route.useSearch()
  const { canManageScope, isAdminView } = useLogsViewScope()
  const { status } = useStatus()
  const formatId = useId()
  const [open, setOpen] = useState(false)
  const [range, setRange] = useState<{ start?: Date; end?: Date }>({})
  const [selectedFormat, setSelectedFormat] = useState<ExportFormat>('detail')
  const [exportedCount, setExportedCount] = useState<number | null>(null)
  const abortRef = useRef<AbortController | null>(null)

  if (!canManageScope && status?.log_export_enabled === false) return null

  const exportingAnomalies = isAdminView && selectedFormat === 'anomalies'
  const maxDays = exportingAnomalies
    ? ANOMALY_MAX_RANGE_DAYS
    : status?.log_max_range_days || DEFAULT_MAX_RANGE_DAYS
  const startMs = range.start?.getTime()
  const endMs = range.end?.getTime()
  let rangeError: string | null = null
  if (startMs !== undefined && endMs !== undefined) {
    if (endMs < startMs) {
      rangeError = t('End time must be after start time')
    } else if (Math.min(endMs, Date.now()) - startMs > maxDays * DAY_MS) {
      rangeError = t('The time range cannot exceed {{days}} days', {
        days: maxDays,
      })
    }
  }
  const exporting = exportedCount !== null
  const canExport =
    startMs !== undefined && endMs !== undefined && !rangeError && !exporting
  const formats: { value: ExportFormat; label: string }[] = [
    { value: 'detail', label: t('Detailed logs') },
    { value: 'anomalies', label: t('Request anomalies') },
  ]

  const progressMessage = (count: number) =>
    exportingAnomalies
      ? t('Exported rows ({{count}})', { count })
      : t('Exported {{count}} logs', { count })

  const handleOpenChange = (nextOpen: boolean) => {
    if (nextOpen) {
      setSelectedFormat('detail')
      const defaults = getDefaultTimeRange()
      setRange({
        start: searchParams.startTime
          ? new Date(searchParams.startTime)
          : defaults.start,
        end: searchParams.endTime
          ? new Date(searchParams.endTime)
          : defaults.end,
      })
    } else {
      abortRef.current?.abort()
    }
    setOpen(nextOpen)
  }

  const handleExport = async () => {
    if (!range.start || !range.end) return
    const controller = new AbortController()
    abortRef.current = controller
    const header = exportingAnomalies
      ? getAnomalyCsvHeader(t)
      : getLogCsvHeader(isAdminView, t)
    const filename = exportingAnomalies ? 'request-anomalies' : 'usage-logs'
    const lines = [toCsvLine(header)]
    const appendRow = (cells: string[]) => {
      lines.push(toCsvLine(cells))
      if ((lines.length - 1) % 500 === 0) setExportedCount(lines.length - 1)
    }
    setExportedCount(0)
    try {
      const { type, ...filters } = buildApiParams({
        page: 1,
        pageSize: 1,
        searchParams,
        isAdmin: isAdminView,
      })
      const params = {
        ...filters,
        p: undefined,
        page_size: undefined,
        start_timestamp: Math.floor(range.start.getTime() / 1000),
        end_timestamp: Math.floor(range.end.getTime() / 1000),
      }
      const count = exportingAnomalies
        ? await exportAnomalyLogs(params, {
            signal: controller.signal,
            onLog: (log) => {
              const cells = getAnomalyCsvRow(log, t)
              if (!cells) throw new Error(t('Failed to export logs'))
              appendRow(cells)
            },
          })
        : await exportLogs({ ...params, type }, isAdminView, {
            signal: controller.signal,
            onLog: (log) => appendRow(getLogCsvRow(log, isAdminView, t)),
          })
      downloadCsv(
        `${filename}-${dayjs(range.start).format('YYYYMMDD')}-${dayjs(range.end).format('YYYYMMDD')}.csv`,
        lines
      )
      toast.success(progressMessage(count))
      setOpen(false)
    } catch (error) {
      controller.abort()
      handleServerError(error, t('Failed to export logs'))
    } finally {
      abortRef.current = null
      setExportedCount(null)
    }
  }

  return (
    <Dialog
      open={open}
      onOpenChange={handleOpenChange}
      trigger={
        <Button type='button' variant='outline'>
          {t('Export')}
        </Button>
      }
      title={t('Export logs')}
      description={
        exportingAnomalies
          ? t(
              'Choose a time range of up to {{days}} days. This export includes anomaly metadata collected after the upgrade. Other filters still apply.',
              { days: maxDays }
            )
          : t(
              'Choose a time range of up to {{days}} days. The other filters on this page also apply.',
              { days: maxDays }
            )
      }
      contentClassName='sm:max-w-md'
      footer={
        <>
          <Button
            type='button'
            variant='outline'
            onClick={() => handleOpenChange(false)}
          >
            {t('Cancel')}
          </Button>
          <Button
            type='button'
            onClick={handleExport}
            disabled={!canExport}
            aria-busy={exporting}
          >
            {exporting && <Loader2 className='animate-spin' />}
            {t('Export')}
          </Button>
        </>
      }
    >
      <div className='space-y-2'>
        {isAdminView && (
          <div className='space-y-2'>
            <Label htmlFor={formatId}>{t('Export format')}</Label>
            <Select
              items={formats}
              value={selectedFormat}
              onValueChange={(value) => value && setSelectedFormat(value)}
              disabled={exporting}
            >
              <SelectTrigger id={formatId} className='w-full'>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectGroup>
                  {formats.map((item) => (
                    <SelectItem key={item.value} value={item.value}>
                      {item.label}
                    </SelectItem>
                  ))}
                </SelectGroup>
              </SelectContent>
            </Select>
          </div>
        )}
        <CompactDateTimeRangePicker
          start={range.start}
          end={range.end}
          onChange={setRange}
        />
        {rangeError && (
          <p role='alert' className='text-destructive text-sm'>
            {rangeError}
          </p>
        )}
        {exporting && (
          <p aria-live='polite' className='text-muted-foreground text-sm'>
            {progressMessage(exportedCount)}
          </p>
        )}
      </div>
    </Dialog>
  )
}
