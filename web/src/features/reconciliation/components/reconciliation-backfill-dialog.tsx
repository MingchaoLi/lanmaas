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
import { zodResolver } from '@hookform/resolvers/zod'
import { useMutation } from '@tanstack/react-query'
import { useId, useState } from 'react'
import { Controller, useForm } from 'react-hook-form'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import { DatePicker } from '@/components/date-picker'
import { Dialog } from '@/components/dialog'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import {
  Field,
  FieldError,
  FieldGroup,
  FieldLabel,
  FieldSet,
} from '@/components/ui/field'
import { Spinner } from '@/components/ui/spinner'
import dayjs from '@/lib/dayjs'
import { handleServerError } from '@/lib/handle-server-error'
import { ROLE } from '@/lib/roles'
import { getServerErrorStatus } from '@/lib/server-error-message'
import { useAuthStore } from '@/stores/auth-store'

import { submitHistoryRebuild } from '../api'
import {
  reconciliationBackfillSchema,
  type ReconciliationBackfillValues,
} from '../lib/backfill'

export function ReconciliationBackfillDialog() {
  const isRoot = useAuthStore(
    (state) => state.auth.user?.role === ROLE.SUPER_ADMIN
  )
  if (!isRoot) return null
  return <BackfillForm />
}

function BackfillForm() {
  const { t } = useTranslation()
  const formId = useId()
  const [open, setOpen] = useState(false)
  const form = useForm<ReconciliationBackfillValues>({
    resolver: zodResolver(reconciliationBackfillSchema),
    mode: 'onChange',
    defaultValues: { startDate: '', endDate: '', sourceComplete: false },
  })
  const submit = useMutation({
    mutationFn: submitHistoryRebuild,
    meta: { errorToast: false },
    retry: false,
    onSuccess: (response) => {
      setOpen(false)
      toast.success(t('History rebuild queued'), {
        description: response.data?.task_id,
      })
    },
    onError: (error) => {
      if (getServerErrorStatus(error) === 409) {
        handleServerError(error, undefined, {
          title: t('A history rebuild is already active'),
        })
        return
      }
      handleServerError(error, t('Failed to submit history rebuild'))
    },
  })

  return (
    <Dialog
      open={open}
      onOpenChange={(nextOpen) => {
        if (submit.isPending) return
        if (nextOpen) form.reset()
        setOpen(nextOpen)
      }}
      title={t('History rebuild')}
      description={t(
        'A dedicated node recalculates dashboard and reconciliation Token totals for all users and models over the selected dates in one task. Recorded charges stay the same.'
      )}
      trigger={<Button variant='outline'>{t('History rebuild')}</Button>}
      contentClassName='sm:max-w-xl'
      showCloseButton={!submit.isPending}
      footer={
        <>
          <Button
            variant='outline'
            onClick={() => setOpen(false)}
            disabled={submit.isPending}
          >
            {t('Cancel')}
          </Button>
          <Button
            form={formId}
            type='submit'
            disabled={!form.formState.isValid || submit.isPending}
          >
            {submit.isPending && <Spinner data-icon='inline-start' />}
            {t('Submit backfill')}
          </Button>
        </>
      }
    >
      <form
        id={formId}
        onSubmit={form.handleSubmit((values) => {
          if (!submit.isPending) submit.mutate(values)
        })}
      >
        <FieldSet disabled={submit.isPending}>
          <FieldGroup className='grid gap-4 sm:grid-cols-2'>
            {(['startDate', 'endDate'] as const).map((name) => (
              <Controller
                key={name}
                name={name}
                control={form.control}
                render={({ field, fieldState }) => (
                  <Field data-invalid={fieldState.invalid}>
                    <FieldLabel htmlFor={`${formId}-${name}`}>
                      {name === 'startDate' ? t('Start date') : t('End date')}
                    </FieldLabel>
                    <DatePicker
                      id={`${formId}-${name}`}
                      invalid={fieldState.invalid}
                      selected={
                        field.value ? dayjs(field.value).toDate() : undefined
                      }
                      onSelect={(date) => {
                        field.onChange(
                          date ? dayjs(date).format('YYYY-MM-DD') : ''
                        )
                        if (name === 'startDate' && form.getValues('endDate')) {
                          void form.trigger('endDate')
                        }
                      }}
                    />
                    {fieldState.error?.message && (
                      <FieldError>{t(fieldState.error.message)}</FieldError>
                    )}
                  </Field>
                )}
              />
            ))}
            <Controller
              name='sourceComplete'
              control={form.control}
              render={({ field }) => (
                <Field orientation='horizontal' className='sm:col-span-2'>
                  <Checkbox
                    id={`${formId}-complete`}
                    checked={field.value}
                    onCheckedChange={field.onChange}
                  />
                  <FieldLabel htmlFor={`${formId}-complete`}>
                    {t(
                      'I confirm that the original usage logs are complete for this date range.'
                    )}
                  </FieldLabel>
                </Field>
              )}
            />
          </FieldGroup>
        </FieldSet>
      </form>
    </Dialog>
  )
}
