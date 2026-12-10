/**
 * 聊天工具渠道（ADR-0043）：数字员工连钉钉、泛微 E10 的机器人。管理端「聊天工具渠道」按平台打开，
 * `GET /team/v1/channels/config` 只列打开了的平台；一个都没开时 `enabled: false`，「集成」页签和「消息渠道」设置页都不出现。
 */
import { teamApi } from '../api';

export type ChannelType = 'dingtalk' | 'weaver' | 'feishu';
export const CHANNEL_TYPES: readonly ChannelType[] = ['dingtalk', 'weaver', 'feishu'];

export interface ChannelField {
  key: string;
  secret: boolean;
  min_len: number;
}

export interface ChannelTypeConfig {
  type: ChannelType;
  fields: ChannelField[];
  /** 泛微 E10 机器人「自定义回调」要填的地址；钉钉走 Stream 长连接，为空 */
  callback_url: string;
}

export interface ChannelsConfig {
  enabled: boolean;
  types: ChannelTypeConfig[];
}

export type ConnectionState = 'connected' | 'connecting' | 'error' | 'disconnected';

export interface ChannelInstallation {
  id: string;
  space_id: string;
  employee_id: string;
  channel_type: string;
  /** 不保密的配置（钉钉 AppKey）；密钥不回 */
  config: Record<string, string>;
  bot_name: string;
  /** 查不到机器人名字的原因；钉钉缺 qyapi_chat_manage 权限时是 MISSING_CHAT_MANAGE */
  bot_identity_issue: string;
  /** 关联到这个机器人的平台账号 id，只有能管的人拿得到（Multica bound_dingtalk_user_ids） */
  bound_user_ids: string[];
  /** 泛微机器人聊过的群；name 没读到时为空（multica fork 泛微管理页的「群聊」）。其余平台为空 */
  groups: { group_id: string; name: string }[];
  installer_id: string;
  created_at: string;
  connection: { state: ConnectionState; error: string };
  can_manage: boolean;
}

export const MISSING_CHAT_MANAGE = 'missing_qyapi_chat_manage';
export const DINGTALK_CHAT_MANAGE_PERMISSION = 'qyapi_chat_manage';

/** 钉钉机器人所在、有成员 @ 过它的群（Multica 近期钉群） */
export interface ChannelGroup {
  conversation_id: string;
  title: string;
  last_active_at: string | null;
  mention_count: number;
}

export interface ChannelGroupsPage {
  groups: ChannelGroup[];
  /** 超过 90 天没人 @ 过的群有几个，界面折叠起来 */
  inactive_count: number;
  next_offset: number | null;
}

export const channelApi = {
  connect: (employeeId: string, channelType: ChannelType, config: Record<string, string>) =>
    teamApi.post<ChannelInstallation>(`/team/v1/employees/${encodeURIComponent(employeeId)}/channels`, {
      channel_type: channelType,
      config,
    }),
  disconnect: (installationId: string) => teamApi.del(`/team/v1/channels/${encodeURIComponent(installationId)}`),
  forgetGroup: (installationId: string, conversationId: string) =>
    teamApi.del(`/team/v1/channels/${encodeURIComponent(installationId)}/groups/${encodeURIComponent(conversationId)}`),
};
