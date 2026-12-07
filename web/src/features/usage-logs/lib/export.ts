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
import { formatLogQuota, formatTimestampToDate } from '@/lib/format'

import type { UsageLog } from '../data/schema'
import type { AnomalyLogRecord } from '../types'
import { logTokenName, parseLogOther, renderLogContent } from './format'
import {
  getLogTypeConfig,
  isDisplayableLogType,
  isTimingLogType,
} from './utils'

type Translate = (key: string, options?: Record<string, unknown>) => string

function formatLogChannel(log: UsageLog): string {
  if (!log.channel) return ''
  return log.channel_name
    ? `#${log.channel} ${log.channel_name}`
    : `#${log.channel}`
}

/**
 * Column titles of the exported log file. User and channel columns are only
 * in the administrator view, matching the log table.
 */
export function getLogCsvHeader(isAdmin: boolean, t: Translate): string[] {
  return [
    t('Time'),
    t('Type'),
    ...(isAdmin ? [t('User')] : []),
    t('Token'),
    t('Group'),
    t('Model'),
    ...(isAdmin ? [t('Channel')] : []),
    t('Stream'),
    t('Input Tokens'),
    t('Output Tokens'),
    t('Cache Read'),
    t('Cache Write'),
    t('Cost'),
    t('Duration'),
    t('IP'),
    t('Request ID'),
    ...(isAdmin ? [t('Upstream Request ID')] : []),
    t('Details'),
  ]
}

/** One log as the cells under getLogCsvHeader, shown as in the log table. */
export function getLogCsvRow(
  log: UsageLog,
  isAdmin: boolean,
  t: Translate
): string[] {
  const other = parseLogOther(log.other ?? '')
  const usage = isDisplayableLogType(log.type)
  const cacheWrite =
    (other?.cache_creation_tokens_5m ?? 0) +
      (other?.cache_creation_tokens_1h ?? 0) ||
    other?.cache_creation_tokens ||
    0
  return [
    formatTimestampToDate(log.created_at),
    t(getLogTypeConfig(log.type).label),
    ...(isAdmin ? [log.username ?? ''] : []),
    logTokenName(log, t),
    log.group ?? '',
    log.model_name ?? '',
    ...(isAdmin ? [formatLogChannel(log)] : []),
    usage ? t(log.is_stream ? 'Yes' : 'No') : '',
    usage ? String(log.prompt_tokens ?? 0) : '',
    usage ? String(log.completion_tokens ?? 0) : '',
    usage ? String(other?.cache_tokens ?? 0) : '',
    usage ? String(cacheWrite) : '',
    usage ? formatLogQuota(log.quota ?? 0) : '',
    isTimingLogType(log.type) ? `${log.use_time ?? 0}s` : '',
    log.ip ?? '',
    log.request_id ?? '',
    ...(isAdmin ? [log.upstream_request_id ?? ''] : []),
    renderLogContent(other, t) ?? log.content ?? '',
  ]
}

export function getAnomalyCsvHeader(t: Translate): string[] {
  return [
    t('Time (UTC)'),
    t('Model'),
    t('Channel'),
    t('Request ID'),
    t('Upstream Request ID'),
    t('Upstream Request ID Source'),
    t('Other Request IDs'),
    t('Attempt'),
    t('Type'),
    t('Status Code'),
    t('Upstream Status Code'),
    t('Client Status Code'),
    t('Gateway Error Code'),
    t('End Reason'),
    t('Protocol'),
    t('Issue code'),
    t('Affected fields'),
    t('HTTP Start (UTC)'),
    t('HTTP End (UTC)'),
    t('HTTP Duration (ms)'),
    t('Final HTTP Status Code'),
    t('Usage Log Duration (s)'),
    t('First Response (ms)'),
    t('Input Tokens'),
    t('Output Tokens'),
    t('Cache Read'),
    t('Cache Write'),
    t('Quota'),
    t('Usage Estimated'),
  ]
}

function utcTimestamp(milliseconds: number | undefined): string {
  const date = new Date(milliseconds ?? Number.NaN)
  return Number.isFinite(date.getTime()) ? date.toISOString() : ''
}

export function getAnomalyCsvRow(
  log: AnomalyLogRecord,
  t: Translate
): string[] | null {
  if (!Number.isSafeInteger(log.id) || !log.request_id || !log.kind) {
    return null
  }
  const metrics = log.metrics
  return [
    utcTimestamp(log.created_at * 1000),
    log.model_name ?? '',
    log.channel_id ? `#${log.channel_id}` : '',
    log.request_id ?? '',
    log.upstream_request_id ?? '',
    log.upstream_request_id_source ?? '',
    log.upstream_request_id_alternates
      ?.map((entry) => `${entry.source}=${entry.id}`)
      .join(', ') ?? '',
    log.attempt ? String(log.attempt) : '',
    log.kind ?? '',
    log.status_code ? String(log.status_code) : '',
    log.upstream_status_code ? String(log.upstream_status_code) : '',
    log.client_status_code ? String(log.client_status_code) : '',
    log.error_code ?? '',
    log.stream_end_reason ?? '',
    log.protocol ?? '',
    log.issue_code ?? '',
    log.affected_fields?.join(', ') ?? '',
    utcTimestamp(metrics?.http_started_at_ms),
    utcTimestamp(metrics?.http_finished_at_ms),
    String(metrics?.http_duration_ms ?? ''),
    String(metrics?.http_status_code ?? ''),
    String(metrics?.use_time_seconds ?? ''),
    String(metrics?.first_response_ms ?? ''),
    String(metrics?.prompt_tokens ?? ''),
    String(metrics?.completion_tokens ?? ''),
    String(metrics?.cache_read_tokens ?? ''),
    String(metrics?.cache_write_tokens ?? ''),
    String(metrics?.quota ?? ''),
    metrics?.usage_estimated == null
      ? ''
      : t(metrics.usage_estimated ? 'Yes' : 'No'),
  ]
}

/**
 * A CSV line with every cell quoted. Text a spreadsheet would run as a
 * formula gets a leading apostrophe, since logs carry user-entered names.
 */
export function toCsvLine(cells: string[]): string {
  const quoted = cells.map((cell) => {
    const text =
      /^[=+\-@\t\r]/.test(cell) && !/^-?\d+(\.\d+)?$/.test(cell)
        ? `'${cell}`
        : cell
    return `"${text.replaceAll('"', '""')}"`
  })
  return `${quoted.join(',')}\r\n`
}

/** Save CSV lines as a UTF-8 file that spreadsheet apps open correctly. */
export function downloadCsv(filename: string, lines: string[]): void {
  const blob = new Blob(['\uFEFF', ...lines], {
    type: 'text/csv;charset=utf-8',
  })
  const url = URL.createObjectURL(blob)
  const anchor = document.createElement('a')
  anchor.href = url
  anchor.download = filename
  anchor.click()
  URL.revokeObjectURL(url)
}
