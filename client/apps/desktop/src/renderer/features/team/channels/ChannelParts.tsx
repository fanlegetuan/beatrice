/**
 * 渠道界面共用的零件：平台图标、连接状态、连接弹窗、断开确认。员工详情「集成」页签和设置「消息渠道」页共用。
 */
import type { TFunction } from 'i18next';
import * as Dialog from '@radix-ui/react-dialog';
import { Building2, MessageCircle } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { useEffect, useState, type FormEvent } from 'react';
import { useTranslation } from 'react-i18next';

import { WINDOW_NO_DRAG_STYLE } from '@/components/layout/windowDrag';
import { Button } from '@/components/ui/button';
import { useConfirmDialog } from '@/components/ui/confirm-dialog-provider';
import { FormField } from '@/components/ui/form-field';
import { Input } from '@/components/ui/input';
import { toast } from '@/lib/toast';
import { cn } from '@/lib/utils';

import { TeamApiError } from '../api';
import { DialogHeader } from '../issues/DialogHeader';
import { teamQueryClient } from '../query/client';
import { channelConfigOptions, channelKeys } from '../query/pageQueries';
import { STATE } from '../stateColors';
import { channelApi, type ChannelInstallation, type ChannelType, type ChannelTypeConfig, type ConnectionState } from './model';

/** 控制面开没开放渠道；没开放或还没取到时界面上不出现任何渠道入口 */
export function useChannelsConfig() {
  const query = useQuery(channelConfigOptions(), teamQueryClient);
  return { enabled: query.data?.enabled === true, types: query.data?.types ?? [] };
}

export function ChannelMark({ type }: { type: string }) {
  const Icon = type === 'weaver' ? Building2 : MessageCircle;
  return (
    <span aria-hidden className="flex h-9 w-9 shrink-0 items-center justify-center rounded-lg border border-[var(--settings-theme-card-border)] bg-[var(--surface-chip)]">
      <Icon size={16} />
    </span>
  );
}

const STATE_TINT: Record<ConnectionState, string> = {
  connected: STATE.green.tint,
  connecting: STATE.orange.tint,
  error: STATE.red.tint,
  disconnected: STATE.gray.tint,
};

export function ConnectionChip({ connection }: { connection: ChannelInstallation['connection'] }) {
  const { t } = useTranslation('teamChannels');
  return (
    <span title={connection.error || undefined} className={cn('shrink-0 rounded-full px-2 py-0.5 text-12', STATE_TINT[connection.state])}>
      {t(`state.${connection.state}`)}
    </span>
  );
}

/** 一行副标题：钉钉显示 AppKey，泛微显示第一条回调时记下的机器人名字，再加连接时间 */
export function connectionSummary(t: TFunction, inst: ChannelInstallation): string {
  const parts: string[] = [];
  if (inst.config.app_key) {
    parts.push(`${inst.channel_type === 'feishu' ? 'App ID' : 'AppKey'} ${inst.config.app_key}`);
  }
  if (inst.bot_name) parts.push(inst.bot_name);
  parts.push(t('connectedAt', { date: new Date(inst.created_at).toLocaleDateString() }));
  return parts.join(' · ');
}

/** 泛微机器人聊过的群，一行列出（multica fork weaver-tab 的 groups_value） */
export function WeaverGroupsLine({ inst }: { inst: ChannelInstallation }) {
  const { t } = useTranslation('teamChannels');
  if (inst.channel_type !== 'weaver' || inst.groups.length === 0) return null;
  return (
    <div className="mt-0.5 truncate text-12 text-muted-foreground" data-testid="weaver-groups">
      {t('weaverGroups', { groups: inst.groups.map((g) => g.name || g.group_id).join(', ') })}
    </div>
  );
}

export function useDisconnectChannel(spaceId: string) {
  const { t } = useTranslation('teamChannels');
  const { confirm } = useConfirmDialog();
  return async (inst: ChannelInstallation) => {
    const ok = await confirm({
      title: t('disconnectTitle', { platform: t(`platform.${inst.channel_type}`) }),
      description: t('disconnectDesc'),
      confirmText: t('disconnect'),
      confirmVariant: 'destructive',
    });
    if (!ok) return;
    try {
      await channelApi.disconnect(inst.id);
      void teamQueryClient.invalidateQueries({ queryKey: channelKeys.all(spaceId) });
    } catch (error) {
      toast.error(error instanceof TeamApiError ? error.message : t('disconnectFailed'));
    }
  };
}

/** 服务端错误码 → 落在哪个输入框、写什么 */
function errorOf(t: TFunction, error: unknown): { field?: string; message: string } {
  if (!(error instanceof TeamApiError)) return { message: t('connectFailed') };
  const field = (error.data as { field?: string } | undefined)?.field;
  if (error.code === 'team_channel_field_invalid' && field) return { field, message: t('fieldRequired') };
  if (error.code === 'team_channel_app_in_use' && field) return { field, message: t('appInUse') };
  if (error.code === 'team_channel_already_connected') return { message: t('alreadyConnected') };
  if (error.code === 'team_channel_credentials_invalid') return { message: t('credentialsInvalid') };
  return { message: error.message || t('connectFailed') };
}

/** 填平台凭证连接；字段由控制面下发（钉钉 AppKey / AppSecret，泛微 机器人 Token / 回调密钥） */
export function ConnectChannelDialog({ spaceId, employeeId, spec, onClose }: {
  spaceId: string;
  employeeId: string;
  spec: ChannelTypeConfig | null;
  onClose: () => void;
}) {
  const { t } = useTranslation('teamChannels');
  const [values, setValues] = useState<Record<string, string>>({});
  const [error, setError] = useState<{ field?: string; message: string } | null>(null);
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    setValues({});
    setError(null);
  }, [spec?.type]);
  const ready = !!spec && spec.fields.every((f) => (values[f.key] ?? '').trim().length >= f.min_len);
  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!spec || !ready || busy) return;
    setBusy(true);
    setError(null);
    try {
      await channelApi.connect(employeeId, spec.type as ChannelType, Object.fromEntries(
        spec.fields.map((f) => [f.key, (values[f.key] ?? '').trim()])));
      void teamQueryClient.invalidateQueries({ queryKey: channelKeys.all(spaceId) });
      onClose();
    } catch (e) {
      setError(errorOf(t, e));
    } finally {
      setBusy(false);
    }
  };
  const platform = spec ? t(`platform.${spec.type}`) : '';
  return (
    <Dialog.Root open={!!spec} onOpenChange={(next) => !next && !busy && onClose()}>
      <Dialog.Portal>
        <Dialog.Overlay className="modal-scrim fixed inset-0 z-[10000]" style={WINDOW_NO_DRAG_STYLE} />
        <Dialog.Content
          className="modal-panel fixed inset-0 z-[10000] m-auto flex h-fit max-h-[88vh] w-[520px] max-w-[calc(100vw-32px)] flex-col"
          style={WINDOW_NO_DRAG_STYLE}
          aria-describedby={undefined}
        >
          <DialogHeader title={t('connectTitle', { platform })} subtitle={spec ? t(`connectHint.${spec.type}`) : ''} />
          <form className="flex min-h-0 flex-col gap-4 overflow-y-auto px-6 pb-5 pt-2" noValidate onSubmit={(e) => void submit(e)}>
            {spec?.callback_url && (
              <div className="text-12 leading-5 text-[var(--text-secondary)]" data-testid="channel-callback-url">
                {t('callbackUrl')}
                <code className="mt-1 block select-all break-all rounded-md bg-[var(--surface-chip)] px-2 py-1 font-mono text-[var(--text-primary)]">
                  {spec.callback_url}
                </code>
              </div>
            )}
            {spec?.fields.map((f, i) => (
              <FormField key={f.key} label={t(`field.${f.key}`)}
                hint={f.min_len > 1 ? t('minLength', { count: f.min_len }) : undefined}
                error={error?.field === f.key ? error.message : undefined}>
                {(control) => (
                  <Input {...control} autoFocus={i === 0} secret={f.secret} mono value={values[f.key] ?? ''}
                    secretTipContentClassName="z-[10001]"
                    onChange={(v) => { setValues({ ...values, [f.key]: v }); setError(null); }} />
                )}
              </FormField>
            ))}
            {error && !error.field && <p role="alert" className="text-12 text-[var(--error-fg)]">{error.message}</p>}
            <div className="mt-1 flex justify-end gap-2">
              <Dialog.Close asChild>
                <Button variant="secondary" disabled={busy}>{t('cancel')}</Button>
              </Dialog.Close>
              <Button type="submit" variant="cta" loading={busy} disabled={!ready || busy}>{t('connect')}</Button>
            </div>
          </form>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
