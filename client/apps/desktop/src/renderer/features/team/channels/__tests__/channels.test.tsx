// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const api = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn(), put: vi.fn(), patch: vi.fn(), del: vi.fn() }));
const confirm = vi.hoisted(() => vi.fn());

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (k: string) => k, i18n: { language: 'zh-CN' } }),
  initReactI18next: { type: '3rdParty', init: () => {} },
}));
vi.mock('../../api', async (orig) => ({ ...(await orig<typeof import('../../api')>()), teamApi: api }));
vi.mock('@/components/ui/confirm-dialog-provider', () => ({ useConfirmDialog: () => ({ confirm }) }));
vi.mock('../../nav', async (orig) => ({ ...(await orig<typeof import('../../nav')>()), useTeamSpaceId: () => 's1' }));
vi.mock('../../spaces/useSpace', () => ({ useSpace: () => ({ space: { role: 'owner' } }) }));
vi.mock('../../avatar/ActorAvatar', () => ({
  ActorAvatar: () => null,
  useActorFace: (_type: string, id: string) => ({ name: ({ e1: '小德', e2: '小韦' } as Record<string, string>)[id] ?? id }),
}));

import { teamQueryClient } from '../../query/client';
import { DingTalkBotGroups, DingTalkConnectionLabel } from '../DingTalkParts';
import { EmployeeChannelsTab } from '../EmployeeChannelsTab';
import { ChannelsSettings } from '../../pages/settings/ChannelsSettings';

const CONFIG = {
  enabled: true,
  types: [
    { type: 'dingtalk', callback_url: '', fields: [{ key: 'app_key', secret: false, min_len: 1 }, { key: 'app_secret', secret: true, min_len: 1 }] },
    { type: 'weaver', callback_url: 'http://cp.test/team/hooks/weaver/callback', fields: [{ key: 'robot_token', secret: true, min_len: 1 }, { key: 'callback_secret', secret: true, min_len: 8 }] },
  ],
};
const DING = {
  id: 'tchi1', space_id: 's1', employee_id: 'e1', channel_type: 'dingtalk', config: { app_key: 'ak-1' }, bot_name: '',
  installer_id: 'u1', created_at: '2026-11-09T00:00:00Z', connection: { state: 'connected', error: '' }, can_manage: true,
  bot_identity_issue: '', bound_user_ids: ['staff-1'], groups: [],
};
const GROUPS = {
  groups: [{ conversation_id: 'cid-g1', title: '研发群', last_active_at: new Date().toISOString(), mention_count: 3 }],
  inactive_count: 1, next_offset: null,
};
const INACTIVE = { groups: [{ conversation_id: 'cid-old', title: '', last_active_at: null, mention_count: 0 }], inactive_count: 1, next_offset: null };

function serve(installs: unknown[]) {
  api.get.mockImplementation((path: string) => Promise.resolve(
    path === '/team/v1/channels/config' ? CONFIG
      : path.includes('/groups?activity=inactive') ? INACTIVE
        : path.endsWith('/groups') ? GROUPS
          : path.endsWith('/channels') ? installs : []));
}

beforeEach(() => teamQueryClient.clear());
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe('员工详情 · 集成', () => {
  it('连上的平台显示状态和断开，没连的平台可以填凭证连接', async () => {
    serve([DING]);
    api.post.mockResolvedValue({ ...DING, id: 'tchi2', channel_type: 'weaver', config: {} });
    render(<EmployeeChannelsTab spaceId="s1" employeeId="e1" canManage archived={false} />);
    const ding = await screen.findByTestId('channel-dingtalk');
    await waitFor(() => expect(ding.textContent).toContain('state.connected'));
    expect(ding.textContent).toContain('AppKey ak-1');
    const weaver = screen.getByTestId('channel-weaver');
    expect(weaver.textContent).toContain('notConnected');
    expect(weaver.textContent).toContain('connectHint.weaver');

    fireEvent.click(screen.getByRole('button', { name: 'connect' }));
    await waitFor(() => expect(document.querySelectorAll('form input')).toHaveLength(2));
    // 泛微：把要填进 E10 机器人的回调地址给出来
    expect(screen.getByTestId('channel-callback-url').textContent).toContain('http://cp.test/team/hooks/weaver/callback');
    const inputs = document.querySelectorAll('form input');
    fireEvent.change(inputs[0], { target: { value: 'rt-1' } });
    fireEvent.change(inputs[1], { target: { value: 'short' } });
    const formButton = [...document.querySelectorAll('form button[type="submit"]')][0] as HTMLButtonElement;
    expect(formButton.disabled).toBe(true); // 回调密钥不足 8 位
    fireEvent.change(inputs[1], { target: { value: 'callback-secret' } });
    expect(formButton.disabled).toBe(false);
    fireEvent.click(formButton);
    await waitFor(() => expect(api.post).toHaveBeenCalledWith('/team/v1/employees/e1/channels', {
      channel_type: 'weaver', config: { robot_token: 'rt-1', callback_secret: 'callback-secret' },
    }));
  });

  it('泛微连接列出机器人聊过的群，没读到名字的显示群 id', async () => {
    serve([{ ...DING, id: 'tchi3', channel_type: 'weaver', config: {}, bot_name: '小E', bound_user_ids: [],
      groups: [{ group_id: '900', name: '研发群' }, { group_id: '901', name: '' }] }]);
    render(<EmployeeChannelsTab spaceId="s1" employeeId="e1" canManage archived={false} />);
    const groups = await screen.findByTestId('weaver-groups');
    expect(groups.textContent).toBe('weaverGroups');
  });

  it('断开要先确认；不能管理时没有连接和断开按钮', async () => {
    serve([DING]);
    confirm.mockResolvedValue(true);
    api.del.mockResolvedValue({});
    render(<EmployeeChannelsTab spaceId="s1" employeeId="e1" canManage archived={false} />);
    await screen.findByText('AppKey ak-1', { exact: false });
    fireEvent.click(screen.getByRole('button', { name: 'disconnect' }));
    await waitFor(() => expect(api.del).toHaveBeenCalledWith('/team/v1/channels/tchi1'));
    expect(confirm).toHaveBeenCalledOnce();

    cleanup();
    teamQueryClient.clear();
    serve([{ ...DING, can_manage: false }]);
    render(<EmployeeChannelsTab spaceId="s1" employeeId="e1" canManage={false} archived={false} />);
    await screen.findByText('AppKey ak-1', { exact: false });
    expect(screen.queryByRole('button', { name: 'disconnect' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'connect' })).toBeNull();
  });
});

describe('钉钉 · 机器人名字和近期钉群', () => {
  it('员工详情里钉钉那一行显示机器人名字和近期钉群，不能忘记群', async () => {
    serve([{ ...DING, bot_name: '小钉' }]);
    render(<EmployeeChannelsTab spaceId="s1" employeeId="e1" canManage archived={false} />);
    const label = await screen.findByTestId('dingtalk-connection-label');
    expect(label.textContent).toBe('dingtalk.botConnected小钉');
    const item = await screen.findByTestId('dingtalk-group-item');
    expect(item.textContent).toContain('研发群');
    expect(item.textContent).toContain('cid-g1');
    expect(screen.getByTestId('dingtalk-group-activity').textContent).toContain('dingtalk.groupMentions');
    expect(screen.queryByRole('button', { name: 'dingtalk.groupForget' })).toBeNull();
    expect(api.get).toHaveBeenCalledWith('/team/v1/channels/tchi1/groups');
  });

  it('查不到名字时写身份暂不可用；缺权限只给能管的人看提示', () => {
    const inst = { ...DING, bot_name: '', bot_identity_issue: 'missing_qyapi_chat_manage' } as never;
    const { rerender } = render(<DingTalkConnectionLabel inst={inst} showLinkedIdentity showPermissionHelp />);
    expect(screen.getByTestId('dingtalk-connection-label').textContent).toContain('dingtalk.botIdentityUnavailable');
    expect(screen.getByRole('button', { name: /qyapi_chat_manage/ })).toBeTruthy();
    rerender(<DingTalkConnectionLabel inst={inst} showLinkedIdentity={false} showPermissionHelp={false} />);
    expect(screen.queryByRole('button', { name: /qyapi_chat_manage/ })).toBeNull();
  });

  it('长期未活跃的群点开才取；团队空间管理员确认后忘记群', async () => {
    serve([]);
    confirm.mockResolvedValue(true);
    api.del.mockResolvedValue({});
    render(<DingTalkBotGroups spaceId="s1" inst={DING as never} canForget />);
    await screen.findByText('研发群');
    expect(api.get).not.toHaveBeenCalledWith(expect.stringContaining('activity=inactive'));
    fireEvent.click(screen.getByRole('button', { name: 'dingtalk.groupsInactive' }));
    await waitFor(() => expect(api.get).toHaveBeenCalledWith('/team/v1/channels/tchi1/groups?activity=inactive&limit=20&offset=0'));
    await screen.findByText('dingtalk.groupUntitled');
    fireEvent.click(screen.getAllByRole('button', { name: 'dingtalk.groupForget' })[0]!);
    await waitFor(() => expect(api.del).toHaveBeenCalledWith('/team/v1/channels/tchi1/groups/cid-g1'));
    expect(confirm).toHaveBeenCalledOnce();
  });
});

describe('员工详情 · 集成 · 连接状态', () => {
  // 断开后列表要真的变空：返回新数组，别原地改，否则 react-query 认作没变、不重画
  function serveLive(list: () => unknown[]) {
    api.get.mockImplementation((path: string) => Promise.resolve(
      path === '/team/v1/channels/config' ? CONFIG : path.endsWith('/groups') ? GROUPS : path.endsWith('/channels') ? list() : []));
  }

  it('泛微连接出错时写在那一行上；断开确认后回到「未连接」', async () => {
    let list: unknown[] = [{ ...DING, id: 'tchi4', channel_type: 'weaver', config: {}, bot_name: '', bound_user_ids: [],
      connection: { state: 'error', error: 'boom' } }];
    serveLive(() => list);
    confirm.mockResolvedValue(true);
    api.del.mockImplementation(async () => { list = []; return {}; });
    render(<EmployeeChannelsTab spaceId="s1" employeeId="e1" canManage archived={false} />);
    const weaver = await screen.findByTestId('channel-weaver');
    await waitFor(() => expect(weaver.textContent).toContain('state.error'));
    expect(weaver.querySelector('[title="boom"]')).not.toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'disconnect' }));
    await waitFor(() => expect(weaver.textContent).toContain('notConnected'));
    expect(confirm).toHaveBeenCalledOnce();
  });

  it('设置「消息渠道」：钉钉页签为空；泛微页签列出连了泛微的员工和连接状态，断开后泛微也空了', async () => {
    let list: unknown[] = [{ ...DING, id: 'tchi5', channel_type: 'weaver', config: {}, bot_name: '',
      bound_user_ids: [], connection: { state: 'connecting', error: '' }, employee_id: 'e2' }];
    serveLive(() => list);
    confirm.mockResolvedValue(true);
    api.del.mockImplementation(async () => { list = []; return {}; });
    render(<ChannelsSettings />);
    await screen.findByText('noneConnected');
    fireEvent.click(screen.getByRole('tab', { name: /platform\.weaver/ }));
    const row = await screen.findByTestId('channel-installation');
    expect(row.textContent).toContain('小韦');
    expect(row.textContent).toContain('state.connecting');
    fireEvent.click(row.querySelector('button')!);
    await waitFor(() => expect(screen.getByText('noneConnected')).toBeTruthy());
    expect(screen.queryByTestId('channel-installation')).toBeNull();
    expect(confirm).toHaveBeenCalledOnce();
  });

  it('只开启飞书时默认选中飞书页签并显示 App ID', async () => {
    const feishuOnlyConfig = {
      enabled: true,
      types: [
        { type: 'feishu', callback_url: '', fields: [{ key: 'app_key', secret: false, min_len: 1 }, { key: 'app_secret', secret: true, min_len: 1 }] },
      ],
    };
    const feishuInstall = {
      ...DING,
      id: 'tchi_fs',
      channel_type: 'feishu',
      config: { app_key: 'cli_1' },
      bot_name: '饭团',
      bound_user_ids: [],
      groups: [],
    };
    api.get.mockImplementation((path: string) => Promise.resolve(
      path === '/team/v1/channels/config' ? feishuOnlyConfig : path.endsWith('/channels') ? [feishuInstall] : []));
    render(<ChannelsSettings />);
    const row = await screen.findByTestId('channel-installation');
    expect(screen.getAllByRole('tab')).toHaveLength(1);
    expect(screen.getByRole('tab', { name: /platform\.feishu/ }).getAttribute('aria-selected')).toBe('true');
    expect(row.textContent).toContain('App ID cli_1');
    expect(row.textContent).toContain('饭团');
  });
});
