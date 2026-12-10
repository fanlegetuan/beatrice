/**
 * 设置·消息渠道（照 Multica 设置 → 消息渠道 → 钉钉 / 泛微）：上面选平台，下面列这个团队空间里连了它的数字员工
 * （只列我看得到的员工）。员工所有者和团队空间 owner / admin 可以直接断开；连接在员工详情「能力 → 集成」里做。
 * 钉钉那一行还有机器人名字（能管的人看得到关联的 Staff ID、缺权限的提示）和近期钉群，团队空间 owner / admin 能「忘记」群。
 * 控制面没开放渠道时整个分区不出现（TeamSettingsSection 按 useChannelsConfig 过滤）。
 */
import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { SETTINGS_CARD_CLASS } from '@/components/settings/settingsRowClasses';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

import { ActorAvatar, useActorFace } from '../../avatar/ActorAvatar';
import {
  ChannelMark,
  ConnectionChip,
  connectionSummary,
  useChannelsConfig,
  useDisconnectChannel,
  WeaverGroupsLine,
} from '../../channels/ChannelParts';
import { DingTalkBotGroups, DingTalkConnectionLabel } from '../../channels/DingTalkParts';
import { CHANNEL_TYPES, type ChannelInstallation, type ChannelType } from '../../channels/model';
import { useTeamSpaceId } from '../../nav';
import { teamQueryClient } from '../../query/client';
import { spaceChannelsOptions } from '../../query/pageQueries';
import { useSpace } from '../../spaces/useSpace';
import { canManageSpace } from '../../templates/model';
import { SettingsSection, SettingsTab } from './SettingsLayout';

const NONE: ChannelInstallation[] = [];

export function ChannelsSettings() {
  const { t } = useTranslation('teamChannels');
  const spaceId = useTeamSpaceId();
  const { enabled, types } = useChannelsConfig();
  const installs = useQuery(spaceChannelsOptions(spaceId, enabled), teamQueryClient).data ?? NONE;
  const visibleTypes: readonly ChannelType[] = types.length > 0 ? types.map((item) => item.type) : CHANNEL_TYPES;
  const [selectedType, setSelectedType] = useState<ChannelType | null>(null);
  const type: ChannelType =
    selectedType && visibleTypes.includes(selectedType) ? selectedType : (visibleTypes[0] ?? 'dingtalk');
  const disconnect = useDisconnectChannel(spaceId);
  const { space } = useSpace(spaceId);
  const rows = installs.filter((i) => i.channel_type === type);

  return (
    <SettingsTab description={t('settingsIntro')}>
      <div role="tablist" className="flex gap-1">
        {visibleTypes.map((id) => (
          <button key={id} type="button" role="tab" aria-selected={type === id} onClick={() => setSelectedType(id)}
            className={cn(
              'flex h-8 items-center gap-2 rounded-md px-3 text-13 transition-colors',
              type === id
                ? 'bg-[var(--settings-menu-bg-selected)] font-medium text-[var(--text-primary)]'
                : 'text-[var(--text-secondary)] hover:bg-[var(--settings-menu-bg-hover)] hover:text-[var(--text-primary)]',
            )}>
            {t(`platform.${id}`)}
            <span className="text-12 text-[var(--text-tertiary)]">{installs.filter((i) => i.channel_type === id).length}</span>
          </button>
        ))}
      </div>
      <SettingsSection title={t('connectedEmployees')}>
        {rows.length === 0 ? (
          <div className={cn(SETTINGS_CARD_CLASS, 'px-4 py-6 text-center text-13 text-[var(--text-secondary)]')}>
            {t('noneConnected', { platform: t(`platform.${type}`) })}
          </div>
        ) : (
          <ul className={cn(SETTINGS_CARD_CLASS, 'divide-y divide-[var(--settings-theme-card-border)]')}>
            {rows.map((inst) => (
              <InstallationRow key={inst.id} spaceId={spaceId} inst={inst} canManageSpace={canManageSpace(space?.role)}
                onDisconnect={() => void disconnect(inst)} />
            ))}
          </ul>
        )}
      </SettingsSection>
    </SettingsTab>
  );
}

function InstallationRow({ spaceId, inst, canManageSpace: spaceAdmin, onDisconnect }: {
  spaceId: string;
  inst: ChannelInstallation;
  canManageSpace: boolean;
  onDisconnect: () => void;
}) {
  const { t } = useTranslation('teamChannels');
  const face = useActorFace('employee', inst.employee_id);
  const dingtalk = inst.channel_type === 'dingtalk';
  return (
    <li className="flex items-start gap-3 px-4 py-3" data-testid="channel-installation">
      <ChannelMark type={inst.channel_type} />
      <div className="min-w-0 flex-1">
        <div className="flex min-w-0 items-center gap-2">
          <ActorAvatar type="employee" id={inst.employee_id} />
          <span className="truncate text-13 font-medium">{face.name}</span>
          <ConnectionChip connection={inst.connection} />
        </div>
        {dingtalk && (
          <div className="mt-1">
            <DingTalkConnectionLabel inst={inst} showLinkedIdentity={inst.can_manage} showPermissionHelp={inst.can_manage} />
          </div>
        )}
        <div className="mt-0.5 truncate text-12 text-muted-foreground">{connectionSummary(t, inst)}</div>
        {dingtalk && <DingTalkBotGroups spaceId={spaceId} inst={inst} canForget={spaceAdmin} showDescription={false} />}
        <WeaverGroupsLine inst={inst} />
      </div>
      {inst.can_manage && (
        <Button size="sm" variant="secondary" compact onClick={onDisconnect}>{t('disconnect')}</Button>
      )}
    </li>
  );
}
