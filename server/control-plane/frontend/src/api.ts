export async function rpc<T = any>(
  token: string,
  method: string,
  params: Record<string, unknown> = {}
): Promise<T> {
  const r = await fetch("/rpc", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ method, params }),
  });
  const body = await r.json().catch(() => ({}));
  if (!r.ok) {
    const err = body?.detail?.error || body?.error || r.statusText;
    const code = body?.detail?.code || body?.code || String(r.status);
    throw new Error(`${err} (${code})`);
  }
  if (body.error) throw new Error(body.error);
  return body.result as T;
}

export type EngineKey = "claude" | "codex";

export type EngineUpdateState = {
  generation?: number;
  targets?: Record<string, string>;
  checked_at?: string | null;
  started_at?: string | null;
  nodes?: Record<string, Record<string, EngineUpdateEntry>>;
  [key: string]: unknown;
};

/** 节点随心跳上报的某个引擎的更新进度；时间戳是节点本机时钟的秒。 */
export type EngineUpdateEntry = {
  state?: string;
  stage?: string;
  target_version?: string;
  current_version?: string;
  version?: string;
  error?: string | null;
  error_code?: string | null;
  sha256?: string | null;
  registry?: string | null;
  downloaded_bytes?: number | null;
  total_bytes?: number | null;
  started_at?: number;
  updated_at?: number;
  retry_at?: number;
};

export function checkEngineUpdates(token: string, force = false) {
  return rpc<{ versions: Record<string, string>; checked_at?: string }>(token, "admin_engine_update_check", { force });
}

export function startEngineUpdates(token: string, scope: { engines?: EngineKey[]; nodeIds?: string[] } = {}) {
  return rpc<EngineUpdateState>(token, "admin_engine_update_start", { engines: scope.engines, node_ids: scope.nodeIds });
}

export function getEngineUpdateStatus(token: string) {
  return rpc<EngineUpdateState>(token, "admin_engine_update_status");
}

export function getEngineNodeVersions(token: string) {
  return rpc<{ nodes: Record<string, { claude?: string | null; codex?: string | null; error?: string }> }>(token, "admin_engine_node_versions");
}

export function rollbackEngineUpdates(token: string, engine: EngineKey, nodeId?: string) {
  return rpc<EngineUpdateState>(token, "admin_engine_update_rollback", { engine, node_ids: nodeId ? [nodeId] : undefined });
}


export type NodeStatus = "online" | "offline" | "disabled";

export type NodeResourceSnapshot = {
  cpu_percent?: number | null;
  memory_used_bytes?: number | null;
  memory_total_bytes?: number | null;
  memory_percent?: number | null;
  disk_used_bytes?: number | null;
  disk_total_bytes?: number | null;
  disk_percent?: number | null;
  active_sessions?: number | null;
  process_count?: number | null;
  collected_at?: string | null;
  [key: string]: unknown;
};

export type ControlPlaneNode = {
  id: string;
  name: string;
  public_url?: string | null;
  status: NodeStatus;
  enabled?: boolean;
  version?: string | null;
  server_version?: string | null;
  last_heartbeat_at?: string | null;
  users_count?: number;
  resource?: NodeResourceSnapshot | null;
  created_at?: string | null;
  updated_at?: string | null;
  // 配置下发对账：控制面推的 revision 与节点心跳回报已应用的 revision。
  desired_config_revision?: number | null;
  applied_config_revision?: number | null;
  config_sync_status?: string | null;
  config_sync_error?: string | null;
  config_applied_at?: string | null;
  [key: string]: unknown;
};

export type NodeCredentialResult = {
  node?: ControlPlaneNode;
  node_id?: string;
  credential: string;
  warnings?: string[];
};

/** 节点自注册申请。管理员批准前，这台节点在平台里还不存在。 */

export type ControlPlaneOperator = {
  id: string;
  username: string;
  display_name?: string | null;
  active: boolean;
  /** human = 真人；ai = 数字员工（不能登录，由团队空间成员创建） */
  kind?: "human" | "ai";
  home_node_id?: string | null;
  home_node_name?: string | null;
  unix_user?: string | null;
  unix_uid?: number | null;
  unix_gid?: number | null;
  workspace_count?: number;
  session_count?: number;
  /** 个人目录占用、配额（没开配额为 null）；节点没报上来时为 null */
  disk_used_bytes?: number | null;
  disk_quota_bytes?: number | null;
  disk_quota_percent?: number | null;
  /** 最近一次会话活动（节点心跳里的） */
  last_session_at?: string | null;
  lifecycle?: string;
  model_group_id?: string | null;
  model_group_name?: string | null;
  /** 绑定的域账号；空 = 用本地密码登录 */
  ldap_username?: string | null;
  created_at?: string | null;
  updated_at?: string | null;
  /** kind=ai 才有；null = 档案已随团队空间删除，只剩 Linux 用户和工位待清理 */
  employee?: OperatorEmployee | null;
  /** kind=human 才有：所在团队空间和名下数字员工 */
  team?: OperatorTeam;
};

/** 数字员工的团队侧状态：正常 / 已归档（团队里归档或管理端停用） */
export type EmployeeState = "active" | "archived";

export type OperatorEmployee = {
  name: string;
  space_id: string;
  space_name: string;
  owner_id: string;
  owner_name: string;
  /** 所有者账号仍启用且仍是该空间成员 */
  owner_ok: boolean;
  engine: string;
  model: string;
  access: "private" | "members" | "space";
  state: EmployeeState;
  archived_at?: string | null;
  last_run_at?: string | null;
  /** 排队 / 领取 / 执行中的运行数 */
  active_runs: number;
};

export type OperatorTeam = {
  spaces: Array<{ id: string; name: string; role: "owner" | "admin" | "member"; sole_owner: boolean }>;
  /** 名下未删除的数字员工 */
  employees: Array<{ id: string; name: string; space_id: string; space_name: string }>;
};

export type TeamSpaceSummary = {
  id: string;
  name: string;
  slug: string;
  created_at: string;
  owners: Array<{ user_id: string; name: string; active: boolean }>;
  member_count: number;
  employee_count: number;
  archived_employee_count: number;
  runs_7d: number;
  failed_runs_7d: number;
  tokens_7d: number;
  cost_7d: number;
  /** 没有启用中的 owner */
  no_active_owner: boolean;
  /** 所有者已停用或已不是成员、因而谁也唤醒不了的未归档员工数 */
  stuck_employee_count: number;
};

export type TeamSpaceMember = {
  user_id: string;
  username: string;
  name: string;
  role: "owner" | "admin" | "member";
  active: boolean;
  lifecycle: string;
  joined_at: string;
};

export type TeamSpaceEmployee = {
  id: string;
  username: string;
  name: string;
  owner_id: string;
  owner_name: string;
  owner_ok: boolean;
  access: "private" | "members" | "space";
  engine: string;
  model: string;
  home_node_id: string | null;
  home_node_name: string | null;
  state: EmployeeState;
  archived_at: string | null;
  last_run_at: string | null;
  runs_30d: number;
  active_runs: number;
  created_at: string;
};

export type TeamSpaceDetail = {
  space: TeamSpaceSummary & { description: string };
  members: TeamSpaceMember[];
  employees: TeamSpaceEmployee[];
};

export async function listTeamSpaces(token: string): Promise<TeamSpaceSummary[]> {
  return (await rpc<{ spaces: TeamSpaceSummary[] }>(token, "admin_team_space_list")).spaces || [];
}

export function getTeamSpace(token: string, spaceId: string): Promise<TeamSpaceDetail> {
  return rpc<TeamSpaceDetail>(token, "admin_team_space_get", { space_id: spaceId });
}

/** 设成员角色；不是成员就加进来。站点管理员可以直接指定 owner。 */
export function setTeamMemberRole(token: string, spaceId: string, userId: string, role: "owner" | "admin" | "member") {
  return rpc(token, "admin_team_member_set", { space_id: spaceId, user_id: userId, role });
}

export function deleteTeamSpace(token: string, spaceId: string) {
  return rpc(token, "admin_team_space_delete", { space_id: spaceId });
}

export function transferTeamEmployee(token: string, employeeId: string, ownerId: string) {
  return rpc(token, "admin_team_employee_transfer", { employee_id: employeeId, owner_id: ownerId });
}

export function archiveTeamEmployee(token: string, employeeId: string) {
  return rpc(token, "admin_team_employee_archive", { employee_id: employeeId });
}

export function restoreTeamEmployee(token: string, employeeId: string) {
  return rpc(token, "admin_team_employee_restore", { employee_id: employeeId });
}

export function deleteTeamEmployee(token: string, employeeId: string) {
  return rpc(token, "admin_team_employee_delete", { employee_id: employeeId });
}

export type OperatorMutationResult = {
  operator?: ControlPlaneOperator;
  password?: string;
  initial_password?: string;
  warnings?: string[];
};

function unwrapNodes(result: { nodes: ControlPlaneNode[] } | ControlPlaneNode[]): ControlPlaneNode[] {
  return Array.isArray(result) ? result : result.nodes || [];
}

export async function listNodes(token: string): Promise<ControlPlaneNode[]> {
  return unwrapNodes(await rpc<{ nodes: ControlPlaneNode[] } | ControlPlaneNode[]>(token, "admin_node_list"));
}

export async function getNode(token: string, nodeId: string): Promise<ControlPlaneNode> {
  const result = await rpc<ControlPlaneNode | { node: ControlPlaneNode }>(token, "admin_node_get", {
    node_id: nodeId,
  });
  const wrapped = (result as { node?: ControlPlaneNode }).node;
  return wrapped || (result as ControlPlaneNode);
}

export function updateNode(token: string, nodeId: string, changes: Record<string, unknown>) {
  return rpc<ControlPlaneNode | { node: ControlPlaneNode }>(token, "admin_node_update", {
    node_id: nodeId,
    ...changes,
  });
}

export function deleteNode(token: string, nodeId: string) {
  return rpc<{ deleted: boolean }>(token, "admin_node_delete", { node_id: nodeId });
}


export async function listOperators(token: string): Promise<ControlPlaneOperator[]> {
  const result = await rpc<{ operators: ControlPlaneOperator[] }>(token, "admin_operator_list");
  return result.operators || [];
}

export async function getOperator(token: string, userId: string): Promise<ControlPlaneOperator> {
  const result = await rpc<ControlPlaneOperator | { operator: ControlPlaneOperator }>(
    token,
    "admin_operator_get",
    { user_id: userId }
  );
  return "operator" in result ? result.operator : result;
}

export function createOperator(
  token: string,
  params: { username: string; node_id: string; display_name?: string; ldap_username?: string }
) {
  return rpc<OperatorMutationResult>(token, "admin_operator_create", params);
}

export function updateOperator(
  token: string,
  userId: string,
  changes: { username?: string; display_name?: string }
) {
  return rpc<OperatorMutationResult>(token, "admin_operator_update", { user_id: userId, ...changes });
}

export function assignOperatorNode(token: string, userId: string, nodeId: string) {
  return rpc<OperatorMutationResult>(token, "admin_operator_assign", {
    user_id: userId,
    node_id: nodeId,
  });
}

export type OperatorMigration = {
  id: string;
  user_id: string;
  source_node_id: string;
  target_node_id: string;
  state: "running" | "succeeded" | "failed" | "cancelled" | string;
  phase: string;
  flipped: boolean;
  error?: string | null;
  /** 当前这一轮同步要传 / 已传的字节（含帧头），每轮从 0 开始。 */
  bytes_total?: number | null;
  bytes_done?: number | null;
  files_total?: number | null;
  cancel_requested?: boolean;
  created_at?: string | null;
  updated_at?: string | null;
  finished_at?: string | null;
  [key: string]: unknown;
};

export type MigrationPlan = {
  user_id: string;
  username?: string | null;
  source_node_id: string;
  target_node_id: string;
  blockers: string[];
  warnings: string[];
  [key: string]: unknown;
};

/** 迁移预检：只读，返回 blockers/warnings。 */
export function planOperatorMigration(token: string, userId: string, nodeId: string) {
  return rpc<MigrationPlan>(token, "admin_operator_migration_plan", {
    user_id: userId,
    node_id: nodeId,
  });
}

/** 启动迁移（后台跑）；返回作业行，之后按 id 轮询进度。 */
export function startOperatorMigration(token: string, userId: string, nodeId: string) {
  return rpc<{ migration: OperatorMigration; plan: MigrationPlan }>(
    token,
    "admin_operator_migrate",
    { user_id: userId, node_id: nodeId }
  );
}

export function getOperatorMigrationStatus(
  token: string,
  params: { migrationId?: string; userId?: string }
) {
  return rpc<{ migration: OperatorMigration | null }>(
    token,
    "admin_operator_migration_status",
    params.migrationId ? { migration_id: params.migrationId } : { user_id: params.userId }
  );
}

/** 取消一个还没冻结账号的迁移；目标节点上已传的暂存一并删掉。 */
export function cancelOperatorMigration(token: string, migrationId: string) {
  return rpc<{ migration: OperatorMigration }>(token, "admin_operator_migrate_cancel", { migration_id: migrationId });
}

/** 放弃续传：删掉失败迁移留在目标节点上的暂存。 */
export function discardMigrationStaging(token: string, migrationId: string) {
  return rpc<AdminData>(token, "admin_operator_migrate_discard", { migration_id: migrationId });
}

/** 迁移成功后清源节点数据（给回滚窗口留够再手动收尾）。 */
export function cleanupMigratedSource(
  token: string,
  params: { migrationId?: string; userId?: string; sourceNodeId?: string }
) {
  return rpc<AdminData>(token, "admin_operator_migrate_cleanup_source", {
    migration_id: params.migrationId,
    user_id: params.userId,
    source_node_id: params.sourceNodeId,
  });
}

export type LdapTlsMode = "none" | "starttls" | "ldaps";

export type LdapSettings = {
  enabled: boolean;
  label: string;
  host: string;
  port: number;
  tls: LdapTlsMode;
  bind_dn: string;
  bind_password_configured: boolean;
  search_base: string;
  username_attr: string;
  mail_attr: string;
  filter: string;
};

/** 提交时的 LDAP 设置；bind_password 留空 = 沿用已存的 */
export type LdapSettingsPatch = Omit<LdapSettings, "bind_password_configured"> & { bind_password?: string };

export function getLdapSettings(token: string) {
  return rpc<LdapSettings>(token, "admin_ldap_settings_get");
}

export function setLdapSettings(token: string, settings: LdapSettingsPatch) {
  return rpc<LdapSettings>(token, "admin_ldap_settings_set", settings);
}

/** 用表单当前值（不保存）试连一次 */
export function testLdapSettings(token: string, settings: LdapSettingsPatch) {
  return rpc<{ ok: boolean; user_count: number }>(token, "admin_ldap_settings_test", settings);
}

/** 聊天工具渠道（数字员工接钉钉、泛微、飞书）按平台的开关；打开前要先有对外访问地址 */
export type ChannelSettings = {
  dingtalk: boolean;
  weaver: boolean;
  feishu: boolean;
  public_base_url_configured: boolean;
  weaver_bridge_token_configured: boolean;
  weaver_bridge_token_fingerprint: string | null;
};
export type ChannelSwitches = Pick<ChannelSettings, "dingtalk" | "weaver" | "feishu">;
/** 保存时还可以顺带换泛微桥接令牌 */
export type ChannelSettingsPatch = ChannelSwitches & { weaver_bridge_token?: string };

export function getChannelSettings(token: string) {
  return rpc<ChannelSettings>(token, "admin_channel_settings_get");
}

export function setChannelSettings(token: string, switches: ChannelSettingsPatch) {
  return rpc<ChannelSettings>(token, "admin_channel_settings_set", switches);
}

export type AdminChannelInstallation = {
  id: string;
  space_id: string;
  space_name: string;
  employee_id: string;
  employee_name: string;
  channel_type: string;
  app_id: string;
  config: Record<string, string>;
  bot_name: string;
  bound_user_count: number;
  created_at: string;
  connection: { state: "connected" | "connecting" | "error" | "disconnected"; error: string };
};

export type AdminChannelEmployee = {
  id: string;
  name: string;
  space_id: string;
  space_name: string;
  owner_id: string;
};

export type AdminChannelInstallationsResponse = {
  enabled_types: string[];
  installations: AdminChannelInstallation[];
  employees: AdminChannelEmployee[];
};

export function listAdminChannelInstallations(token: string) {
  return rpc<AdminChannelInstallationsResponse>(token, "admin_channel_installation_list");
}

export function connectAdminChannelInstallation(
  token: string,
  params: { employee_id: string; channel_type: string; config: Record<string, string> }
) {
  return rpc<AdminChannelInstallation>(token, "admin_channel_installation_connect", params);
}

export function disconnectAdminChannelInstallation(token: string, installationId: string) {
  return rpc<{ disconnected: string }>(token, "admin_channel_installation_disconnect", { installation_id: installationId });
}

export type LdapUserBrief = { id: string; username: string; display_name?: string | null; ldap_username?: string | null; lifecycle?: string };

export type LdapDirectoryEntry = {
  ldap_username: string;
  display_name: string;
  mail: string;
  /** AD 的 department 属性，可能为空 */
  department: string;
  /** DN 里的 OU 路径，如「总部/研发部」 */
  ou: string;
  disabled: boolean;
  /** 已绑定的 Beatrice 账号 */
  user: LdapUserBrief | null;
  /** 没绑定时，同名的本地账号（建议匹配） */
  suggested_user: LdapUserBrief | null;
};

export function getLdapDirectory(token: string) {
  return rpc<{ entries: LdapDirectoryEntry[]; unmatched_users: LdapUserBrief[] }>(token, "admin_ldap_directory");
}

export type LdapProvisionResult = {
  ldap_username: string;
  ok: boolean;
  error?: string;
  operator?: ControlPlaneOperator;
  warnings?: string[];
};

/** 给一批域账号开号，每人一个节点；逐条成功 / 失败，一条失败不影响其余 */
export function provisionLdapUsers(
  token: string,
  items: { ldap_username: string; username: string; node_id: string; display_name?: string }[]
) {
  return rpc<{ results: LdapProvisionResult[]; created: number }>(token, "admin_ldap_provision", { items });
}

export type LdapSyncStatus = {
  enabled: boolean;
  interval_sec: number;
  last_run_at?: string;
  ok?: boolean;
  error?: string | null;
  /** 上一轮同步改了谁（账号名） */
  changes?: { suspended: string[]; resumed: string[]; renamed: string[] };
  suspended_by_sync: string[];
  /** 待确认匹配 + 对不上的账号数（侧栏角标） */
  pending: number;
};

export function getLdapSyncStatus(token: string) {
  return rpc<LdapSyncStatus>(token, "admin_ldap_sync_status");
}

export function runLdapSync(token: string) {
  return rpc<LdapSyncStatus>(token, "admin_ldap_sync_run");
}

/** 批量绑定 / 解绑（ldap_username 为 null 即解绑） */
export function bindLdapUsers(token: string, bindings: { user_id: string; ldap_username: string | null }[]) {
  return rpc<{ operators: ControlPlaneOperator[] }>(token, "admin_operator_ldap_bind", { bindings });
}

export function resetOperatorPassword(token: string, userId: string) {
  return rpc<OperatorMutationResult>(token, "admin_operator_reset_password", { user_id: userId });
}

export function setOperatorActive(token: string, userId: string, active: boolean) {
  return rpc<OperatorMutationResult>(token, "admin_operator_set_active", { user_id: userId, active });
}

export function deleteOperator(token: string, userId: string) {
  return rpc<{ deleted: boolean }>(token, "admin_operator_delete", { user_id: userId });
}

export type AdminData = Record<string, any>;

function nodeParams(nodeId: string, params: Record<string, unknown> = {}) {
  return { node_id: nodeId, ...params };
}

function operatorNodeParams(userId: string, params: Record<string, unknown> = {}) {
  return { user_id: userId, ...params };
}

/**
 * Control Plane -> Execution Node 管理 RPC。方法名由 CP 主线程保持同名转发。
 *
 * C5（冻结决策）：``refresh`` 不传（undefined）= 自动刷新，CP 只回心跳快照、
 * 零节点 RPC；``true`` = 手动「立即采集」，直打节点完整 probe。不要默认成 false
 * 再传下去——params 里出现 refresh=false 时 CP 只认「非 true」，语义相同但会把
 * 判据搅浑，缺省就让键整个缺席。
 */
export function getNodeRuntimeSnapshot(token: string, nodeId: string, refresh?: boolean) {
  return rpc<AdminData>(token, "admin_node_runtime_snapshot", nodeParams(nodeId, { refresh: refresh || undefined }));
}

export function getNodePlatformSettings(token: string, nodeId: string, refreshSubscription = false) {
  return rpc<AdminData>(token, "admin_node_settings_get", nodeParams(nodeId, {
    refresh_subscription: refreshSubscription,
  }));
}

export function setNodePlatformSettings(token: string, nodeId: string, patch: Record<string, unknown>) {
  return rpc<AdminData>(token, "admin_node_settings_patch", nodeParams(nodeId, patch));
}

export function syncNodeClaudeAuth(token: string, nodeId: string) {
  return rpc<AdminData>(token, "admin_node_claude_credential_sync", nodeParams(nodeId));
}

export function clearNodeClaudeAuth(token: string, nodeId: string) {
  return rpc<AdminData>(token, "admin_node_claude_credential_clear", nodeParams(nodeId));
}

export function verifyNodeClaudeAuth(token: string, nodeId: string) {
  return rpc<AdminData>(token, "admin_node_claude_credential_verify", nodeParams(nodeId));
}

export function getNodeClaudeAuthStatus(token: string, nodeId: string) {
  return rpc<AdminData>(token, "admin_node_claude_credential_status", nodeParams(nodeId));
}

export function getNodeClaudeUsage(token: string, nodeId: string, force = false) {
  return rpc<AdminData>(token, "admin_node_claude_usage", nodeParams(nodeId, { force }));
}

/** 节点挂载的宿主 Codex 登录（`codex login`）摘要，不含 token。 */
export type CodexSubscriptionMeta = {
  configured: boolean;
  account_id: string | null;
  plan_type: string | null;
  /** epoch 毫秒 */
  expires_at: number | null;
  token_fingerprint: string | null;
  source: string | null;
  host_store: { mounted: boolean; path: string; writable: boolean; reason: string | null };
};

/** mode 的 "claude_subscription" 就是订阅模式（值名历史原因带 claude，两个引擎共用）。 */
export type CodexCredentialStatus = {
  mode: "gateway" | "claude_subscription";
  ready: boolean;
  status: string;
  gateway_base: string | null;
  error?: string | null;
  subscription: CodexSubscriptionMeta;
};

export type CodexUsageWindow = {
  used_percent: number;
  limit_window_seconds: number | null;
  /** epoch 秒 */
  reset_at: number | null;
};

export type CodexUsage =
  | { available: false; reason: string }
  | {
      available: true;
      account: string;
      collected_at: number;
      stale?: boolean;
      rate_limit: {
        limit_reached: boolean;
        /** 5 小时窗 */
        primary_window: CodexUsageWindow | null;
        /** 7 天窗 */
        secondary_window: CodexUsageWindow | null;
      };
      plan_type: string | null;
      credits: { balance: string | number | null; has_credits: boolean | null; unlimited: boolean | null } | null;
    };

export function getNodeCodexAuthStatus(token: string, nodeId: string) {
  return rpc<CodexCredentialStatus>(token, "admin_node_codex_credential_status", nodeParams(nodeId));
}

/** 节点上没有 Codex 登录时 RPC 报错，message 是中文说明。 */
export function syncNodeCodexAuth(token: string, nodeId: string) {
  return rpc<CodexCredentialStatus & { daemons_stopped: number; synced: CodexSubscriptionMeta }>(
    token, "admin_node_codex_credential_sync", nodeParams(nodeId));
}

export function verifyNodeCodexAuth(token: string, nodeId: string) {
  return rpc<CodexCredentialStatus & {
    verify: { ok: boolean; kind: string; detail: string; plan_type?: string | null; usage?: unknown };
  }>(token, "admin_node_codex_credential_verify", nodeParams(nodeId));
}

/** 删除节点挂载的 Codex 登录文件。 */
export function clearNodeCodexAuth(token: string, nodeId: string) {
  return rpc<CodexCredentialStatus & { daemons_stopped: number }>(
    token, "admin_node_codex_credential_clear", nodeParams(nodeId));
}

export function getNodeCodexUsage(token: string, nodeId: string, force: boolean) {
  return rpc<CodexUsage>(token, "admin_node_codex_usage", nodeParams(nodeId, { force }));
}

export function refreshNodeModelCatalog(token: string, nodeId: string) {
  return rpc<AdminData>(token, "admin_node_model_catalog_refresh", nodeParams(nodeId));
}

export function testNodeModelConnection(token: string, nodeId: string, engine: ModelEngine, modelId: string) {
  return rpc<AdminData>(token, "admin_node_model_connection_test", nodeParams(
    nodeId,
    { engine, model_id: modelId }
  ));
}

export function listNodeSessions(token: string, nodeId: string, limit: number, offset: number) {
  return rpc<AdminData>(token, "admin_node_session_list", nodeParams(nodeId, { limit, offset }));
}

/** Control Plane -> 用户归属 Execution Node 管理 RPC。 */
export function getOperatorNodeDetail(token: string, userId: string, refresh = false) {
  return rpc<AdminData>(token, "admin_operator_node_detail", operatorNodeParams(userId, { refresh }));
}

export function listOperatorNodeWorkspaces(token: string, userId: string) {
  return rpc<AdminData>(token, "admin_operator_node_workspace_list", operatorNodeParams(userId));
}

export function createOperatorNodeWorkspace(token: string, userId: string, name: string) {
  return rpc<AdminData>(token, "admin_operator_node_workspace_create", operatorNodeParams(userId, { name }));
}

export function setOperatorNodeWorkspaceQuota(
  token: string,
  userId: string,
  workspaceQuotaBytes: number | null
) {
  return rpc<AdminData>(token, "admin_operator_node_quota_set", operatorNodeParams(userId, {
    workspace_quota_bytes: workspaceQuotaBytes,
  }));
}

/** 每档 5 小时的 token 上限。null = 跟随全局默认值，0 = 不限。 */
export function setOperatorNodeTokenQuota(
  token: string,
  userId: string,
  tokenQuota5h: number | null
) {
  return rpc<AdminData>(token, "admin_operator_node_quota_set", operatorNodeParams(userId, {
    token_quota_5h: tokenQuota5h,
  }));
}

export type TokenQuotaRow = {
  user_id: string;
  username: string;
  lifecycle?: string;
  /** human = 真人，ai = 数字员工 */
  kind: "human" | "ai";
  node_id?: string;
  /** 账号还没下发到执行节点：没有覆盖值，也读不到用量 */
  node_missing?: boolean;
  /** 个人覆盖：null = 跟随默认，0 = 不限，>0 = 自定义 */
  token_quota_5h?: number | null;
  /** 生效上限；null = 不限 */
  token_quota_limit?: number | null;
  token_quota_used: number;
  token_quota_used_percent?: number | null;
  /** 本档重置时刻（epoch 秒）；这一段还没用过、也没有订阅档时为空 */
  token_quota_resets_at?: number | null;
};

export type TokenQuotaList = {
  operators: TokenQuotaRow[];
  errors?: Array<{ node_id: string; node_name?: string; error: string }>;
};

/** 全账号的 5 小时额度与本档用量（跨节点扇出）。 */
export function listTokenQuotas(token: string) {
  return rpc<TokenQuotaList>(token, "admin_token_quota_list");
}

/** 一次「重置本档用量」的记录：清零前用了多少、当时的上限和那一档的窗口。 */
export type TokenQuotaReset = {
  id: string;
  user_id: string;
  username: string;
  node_id: string;
  used_before: number;
  limit: number | null;
  window_start: string | null;
  resets_at: number | null;
  client_ip: string | null;
  created_at: string;
};

/** 清零这些账号本档 5 小时用量（窗口和重置时间不动）；逐个返回成败。 */
export function resetTokenQuotas(token: string, userIds: string[]) {
  return rpc<{ results: Array<{ user_id: string; username?: string; ok: boolean; error?: string }> }>(
    token, "admin_token_quota_reset", { user_ids: userIds },
  );
}

/** 最近 200 条额度重置记录，新的在前；带 userId 只查这个账号的。 */
export function listTokenQuotaResets(token: string, userId?: string) {
  return rpc<{ resets: TokenQuotaReset[] }>(token, "admin_token_quota_resets", userId ? { user_id: userId } : {});
}

export function doctorOperatorNode(token: string, userId: string) {
  return rpc<AdminData>(token, "admin_operator_node_doctor", operatorNodeParams(userId));
}

export function provisionOperatorNode(token: string, userId: string) {
  return rpc<AdminData>(token, "admin_operator_node_provision", operatorNodeParams(userId));
}

export function getOperatorNodeUsage(token: string, userId: string, days: number) {
  return rpc<AdminData>(token, "admin_operator_node_usage", operatorNodeParams(userId, { days }));
}

export function listOperatorNodeSessions(
  token: string,
  userId: string,
  options: { limit?: number; offset?: number; includePlaceholders?: boolean } = {}
) {
  return rpc<AdminData>(
    token,
    "admin_operator_node_session_list",
    operatorNodeParams(userId, {
      limit: options.limit,
      offset: options.offset,
      include_placeholders: options.includePlaceholders || undefined,
    })
  );
}

export function stopOperatorNodeRuntime(token: string, userId: string) {
  return rpc<AdminData>(token, "admin_operator_node_runtime_stop", operatorNodeParams(userId));
}

export function cleanupOperatorNodeData(token: string, userId: string, scopes: string[]) {
  return rpc<AdminData>(token, "admin_operator_node_data_cleanup", operatorNodeParams(userId, { scopes }));
}

/** 「日志」页的归属：这一个面上的取值，都回答「这份日志归谁」。 */
export type LogScopeKind = "all" | "service" | "node" | "operator";

/** 「日志」页归属选择器的候选项（控制面 / 节点 / 账号，同一个面）。 */
export type LogOptions = {
  date: string;
  nodes: { id: string; name: string }[];
  operators: { id: string; username: string; home_node_id: string; home_node_name: string }[];
};

export function getLogOptions(token: string, params: { date: string }) {
  return rpc<LogOptions>(token, "admin_log_options", params);
}

/** 统一「日志」页的查询参数：归属 + 日期（+ 客户端上报编号）。 */
export type LogQuery = {
  /** 归属；空 = 全部归属（各节点进程日志 + 各账号 daemon 与上报）。 */
  scope?: string;
  /** 账号用户名；``scope`` 为 ``operator`` 时用。 */
  operator?: string;
  /** 客户端上报编号（点了编号直接定位）。 */
  code?: string;
};

export type GlobalCatalogModel = {
  id: string;
  display_name?: string | null;
  name?: string | null;
  context_window?: number | null;
  efforts?: string[];
  default_effort?: string | null;
  // 档位是从哪来的：probe=上游实测、reported=网关/官方上报、bundled=codex 自带目录、
  // heuristic=按模型名猜的兜底。管理端据此区分「真值」和「编的」。
  effort_source?: EffortSource | null;
  override?: boolean;
  //: 管理员手工添加的模型（上游目录没报也算可用）；客户端目录里也会有。
  manual?: boolean;
};

export type EffortSource = {
  source: "custom" | "probe" | "reported" | "bundled" | "heuristic";
  confidence?: string | null;
  method?: string | null;
  //: 档位是在哪条通道上做减法判出来的（chat；messages/responses=引擎原生通道）。
  protocol?: string | null;
  //: 该引擎原生通道（Claude→messages、Codex→responses）。
  native_protocol?: string | null;
  //: 引擎原生通道认不认 effort。false 时该引擎经这条网关发送时 effort 可能不生效
  //: （实测 lab 网关 Anthropic 端点即如此）——与档位集合是否可信是两件事。
  native_effort_effective?: boolean | null;
  //: 这次减法用的 per-model 基线（codex 自带目录 / 按模型名），探测只在它上面做减法。
  baseline_efforts?: string[] | null;
  //: 基线来源：bundled（codex 自带目录）| heuristic（按模型名）。
  baseline_source?: string | null;
  //: 上游明确拒绝、已从基线里拿掉的档。
  rejected?: string[] | null;
  //: 通道效力的一句话人话说明（原生通道不生效时给）。
  channel_note?: string | null;
  probed_at?: number | null;
  detail?: string | null;
};

export type GlobalModelOverride = {
  display_name?: string | null;
  context_window?: number | null;
  oneshot?: boolean;
  //: 管理员手工添加的模型；计入目录，因此也出现在分组勾选候选里。
  manual?: boolean;
  //: 管理员自定义档位；空 / null = 不自定义，按上报 / 探测 / 猜测。
  efforts?: string[] | null;
};

//: 两个引擎的标识；模型属性覆盖与分组绑定都按它各存一份。
export type ModelEngine = "claude" | "codex";
export const MODEL_ENGINES: ModelEngine[] = ["claude", "codex"];
//: 各引擎可选的档位，与服务端 CLAUDE_EFFORT_IDS / CODEX_EFFORT_IDS 一致，从低到高。
export const MODEL_EFFORT_IDS: Record<ModelEngine, string[]> = {
  claude: ["low", "medium", "high", "xhigh", "max"],
  codex: ["minimal", "low", "medium", "high", "xhigh", "max", "ultra"],
};
export const MODEL_ENGINE_LABELS: Record<ModelEngine, string> = {
  claude: "Claude",
  codex: "Codex",
};

//: 每个引擎**可选**的推理强度档位（探测结果也按这份集合裁剪）。Codex 有 minimal 与
//: ultra，Claude 没有 —— 共用一个列表会把 Codex 独有的档漏掉，或给 Claude 露出它不认的档。
//: 探测结果可能少于这份全集（上游真不支持某些档），展示以探测值为准。
export const MODEL_EFFORT_OPTIONS: Record<ModelEngine, string[]> = {
  claude: ["low", "medium", "high", "xhigh", "max"],
  codex: ["minimal", "low", "medium", "high", "xhigh", "max", "ultra"],
};
//: 展示名。含探测可能报出的 none（关闭档），它不在可选集里，只在结果里出现时展示。
export const MODEL_EFFORT_LABELS: Record<string, string> = {
  none: "关闭",
  minimal: "最低",
  low: "低",
  medium: "中",
  high: "高",
  xhigh: "超高",
  max: "最高",
  ultra: "Ultra",
};

export type GlobalModelCatalogMeta = {
  ready?: boolean;
  stale?: boolean;
  loading?: boolean;
  pending?: boolean;
  auth_mode?: string | null;
  fetched_at?: string | null;
  expires_at?: string | null;
  node_id?: string | null;
  last_error?: string | null;
  last_error_at?: string | null;
};

export type GlobalModelCatalog = {
  source?: string | null;
  auth_mode?: string | null;
  model_count?: number;
  model_ids?: string[];
  models?: GlobalCatalogModel[];
  error?: string | null;
};

export type ControlSettings = {
  public_base_url?: string | null;
  // auth.engines 是每个引擎各一份的模式；顶层 mode 保留 Claude 那份。
  auth?: {
    mode?: string;
    modes?: string[];
    engines?: Partial<Record<ModelEngine, string>>;
  };
  gateway?: {
    base_url?: string | null;
    api_key?: string | null;
    api_key_configured?: boolean;
    api_key_fingerprint?: string | null;
  };
  //: 辅助模型标记按引擎各一个：{claude: model_id | null, codex: model_id | null}。
  oneshot?: Partial<Record<ModelEngine, string | null>>;
  //: 会话策略是引擎中立的一份：Claude 与 Codex 共用（idle_ms = 闲置多久后回收会话）。
  //: 用 session_policy 而非 sessions，避免与下面的控制连接 TTL 块（sessions）撞名。
  session_policy?: {
    idle_ms?: number;
    scope?: string;
  };
  upload?: { max_bytes?: number; ssh_enabled?: boolean };
  workspace?: {
    quota_enabled?: boolean;
    quota_bytes?: number;
    quota_min_bytes?: number;
    quota_max_bytes?: number;
  };
  token_quota?: {
    quota_5h?: number;
    day_start: string;
    timezone: string;
    quota_max?: number;
  };
  isolation?: { default_mode?: string };
  gitlab?: {
    base_url?: string | null;
    project_path?: string | null;
    token?: string | null;
    token_configured?: boolean;
    token_fingerprint?: string | null;
    configured?: boolean;
  };
  model_overrides?: Record<ModelEngine, Record<string, GlobalModelOverride>>;
  // 档位探测结果，按引擎各一份：{claude: {model_id: {...}}, codex: {...}}。
  effort_probes?: Partial<Record<ModelEngine, Record<string, unknown>>>;
  catalog?: GlobalModelCatalog;
  catalog_meta?: GlobalModelCatalogMeta;
  // Codex 目录与 Claude 那份互不覆盖（CP 按 mode × engine 二维分桶）。
  codex_catalog?: GlobalModelCatalog;
  codex_catalog_meta?: GlobalModelCatalogMeta;
  /** 平台设置下发到各节点的进度 */
  sync?: { nodes?: Array<{ node_id: string; status?: string; error?: string | null; applied_at?: string | null }>; all_applied?: boolean };
  sources?: Record<string, string>;
  changed?: string[];
  note?: string;
  daemons_stopped?: number;
  probe?: { ok?: boolean; error?: string | null; model_count?: number } | null;
  // 只在 admin_global_effort_probe 的响应里出现：本次探测的统计。
  effort_probe?: EffortProbeResult | null;
};

export type ControlSettingsPatch = {
  public_base_url?: string;
  auth_mode?: string;
  //: Codex 的认证模式单独一维；上面 auth_mode 是 Claude 那一份。
  codex_auth_mode?: string;
  gateway_base_url?: string;
  gateway_api_key?: string;
  clear_gateway_api_key?: boolean;
  sessions_idle_ms?: number;
  upload_max_bytes?: number;
  upload_ssh_enabled?: boolean;
  workspace_quota_enabled?: boolean;
  workspace_quota_bytes?: number;
  token_quota_5h?: number;
  token_quota_day_start?: string;
  token_quota_timezone?: string;
  gitlab_base_url?: string;
  gitlab_project_path?: string;
  gitlab_token?: string;
  clear_gitlab_token?: boolean;
};

export type GlobalModelConnectionTest = {
  ok: boolean;
  model_id?: string;
  latency_ms?: number;
  status?: number | string;
  code?: string;
  detail?: string;
};

export type ClientReleaseTopic = {
  id?: string;
  emoji?: string;
  title?: string;
  text?: string;
  contributors?: string[];
};

export type ClientReleaseLocalizedContent = {
  intro?: string;
  topics?: ClientReleaseTopic[];
};

export type ClientRelease = {
  version: string;
  date?: string;
  status?: string;
  assets?: Record<string, unknown>;
  contentByLocale?: Record<string, ClientReleaseLocalizedContent>;
  content_by_locale?: Record<string, ClientReleaseLocalizedContent>;
};

export type ClientReleaseList = {
  current_version?: string;
  items?: ClientRelease[];
};

export function getGlobalControlSettings(token: string, refreshCatalogs = true) {
  return rpc<ControlSettings>(token, "admin_platform_settings_get", { refresh_catalogs: refreshCatalogs });
}

export function updateGlobalControlSettings(token: string, patch: ControlSettingsPatch) {
  return rpc<ControlSettings>(token, "admin_platform_settings_set", patch);
}

export function refreshGlobalModelCatalog(token: string) {
  return rpc<ControlSettings>(token, "admin_global_model_catalog_refresh");
}

export function refreshGlobalCodexModelCatalog(token: string) {
  return rpc<ControlSettings>(token, "admin_global_codex_model_catalog_refresh");
}

export function testGlobalModelConnection(token: string, engine: ModelEngine, modelId: string) {
  return rpc<GlobalModelConnectionTest>(token, "admin_global_model_connection_test", {
    engine,
    model_id: modelId,
  });
}

export type EffortProbeResult = {
  engine: ModelEngine;
  probed: number;
  failed: number;
  results: Record<
    string,
    {
      efforts: string[];
      default_effort?: string | null;
      method?: string | null;
      confidence?: string | null;
      protocol?: string | null;
      native_protocol?: string | null;
      native_effort_effective?: boolean | null;
      baseline_efforts?: string[] | null;
      baseline_source?: string | null;
      rejected?: string[] | null;
      channel_note?: string | null;
      detail?: string | null;
      probed_at?: number | null;
    }
  >;
  failures: Array<Record<string, unknown>>;
};

//: 探测一批模型真实支持的档位（真打上游，产生少量真实 token 消耗）。不传 models
//: 就探该引擎目录里的全部模型。结果落控制面并下发给所有节点。
export function probeGlobalModelEfforts(
  token: string,
  engine: ModelEngine,
  modelIds?: string[]
) {
  return rpc<ControlSettings>(token, "admin_global_effort_probe", {
    engine,
    ...(modelIds && modelIds.length ? { models: modelIds } : {}),
  });
}

//: 清掉某引擎的探测结果，档位回落到网关上报 / codex 自带目录 / 启发式。
export function clearGlobalEffortProbe(token: string, engine: ModelEngine) {
  return rpc<ControlSettings>(token, "admin_global_effort_probe_clear", { engine });
}

export function setGlobalModelOverride(
  token: string,
  engine: ModelEngine,
  modelId: string,
  override: GlobalModelOverride
) {
  return rpc<ControlSettings>(token, "admin_global_model_override_set", {
    engine,
    model_id: modelId,
    ...override,
  });
}

// 辅助模型标记：服务端保证同一时刻每个引擎各有一个模型带这个标记。
export function setGlobalModelOneshot(
  token: string,
  engine: ModelEngine,
  modelId: string,
  oneshot: boolean
) {
  return rpc<ControlSettings>(token, "admin_global_model_override_set", {
    engine,
    model_id: modelId,
    oneshot,
  });
}

export type ModelGroup = {
  id: string;
  name: string;
  description?: string | null;
  //: 按引擎分的绑定：{claude: [model_id], codex: [model_id]}。
  model_ids?: Partial<Record<ModelEngine, string[]>>;
  user_count?: number;
  created_at?: string;
  updated_at?: string;
};

export type ModelGroupOverride = {
  display_name?: string | null;
  context_window?: number | null;
  oneshot?: boolean;
  //: 管理员手工添加的模型（上游目录没报也算可用），计入目录后会出现在分组勾选候选里。
  manual?: boolean;
};

export type ModelGroupList = {
  groups: ModelGroup[];
  //: 每个引擎的模型覆盖（含 manual 标记）；分组勾选只对「手工项」例外。
  overrides?: Partial<Record<ModelEngine, Record<string, ModelGroupOverride>>>;
  // "" = 不设默认分组，没挂组的账号看到全部模型。
  default_group_id?: string;
};

export function listModelGroups(token: string) {
  return rpc<ModelGroupList>(token, "admin_model_group_list");
}

export function createModelGroup(
  token: string,
  body: { name: string; description?: string | null; models?: Partial<Record<ModelEngine, string[]>> },
) {
  return rpc<ModelGroupList>(token, "admin_model_group_create", body);
}

export function updateModelGroup(
  token: string,
  groupId: string,
  body: { name?: string; description?: string | null; models?: Partial<Record<ModelEngine, string[]>> },
) {
  return rpc<ModelGroupList>(token, "admin_model_group_update", { group_id: groupId, ...body });
}

export function deleteModelGroup(token: string, groupId: string) {
  return rpc<ModelGroupList>(token, "admin_model_group_delete", { group_id: groupId });
}

// "" = 不设默认分组，没挂组的账号回到全放行。
export function setDefaultModelGroup(token: string, groupId: string) {
  return rpc<ModelGroupList>(token, "admin_model_group_set_default", { group_id: groupId });
}

// null = 摘掉分组，落到默认分组；没有默认分组就是全放行。
export function setOperatorModelGroup(token: string, userId: string, groupId: string | null) {
  return rpc<{ user: Record<string, unknown>; warnings: string[] }>(
    token,
    "admin_operator_set_model_group",
    { user_id: userId, group_id: groupId },
  );
}

export function deleteGlobalModelOverride(token: string, engine: ModelEngine, modelId: string) {
  return rpc<ControlSettings>(token, "admin_global_model_override_delete", {
    engine,
    model_id: modelId,
  });
}

export function listClientReleases(token: string) {
  return rpc<ClientReleaseList>(token, "admin_client_release_list");
}

export type ClientLogUpload = {
  uploadCode: string;
  day: string;
  bytes: number;
  node_id: string;
  node_name?: string;
  operator?: string;
  receivedAt?: number;
  deviceId?: string;
  appVersion?: string;
  platform?: string;
  arch?: string;
  osVersion?: string;
  uiLanguage?: string;
  reason?: string;
  crashToken?: string;
  crashAtMs?: number;
  userId?: string;
  region?: string;
};

export type ClientLogList = {
  uploads: ClientLogUpload[];
  /** 逐节点失败：一台离线不该让整页打不开，但要如实说出来哪台没查到。 */
  errors: { node_id: string; error: string }[];
};

/** 按编号定位上报记录：日志页的「上传编号」框用（正文走文件下载）。 */
export function listClientLogs(
  token: string,
  params: { code?: string; operator?: string; limit?: number } = {}
) {
  return rpc<ClientLogList>(token, "admin_client_log_list", params);
}

/** 「日志」页的单位是**文件**：某一天有哪些日志文件、各自多大、什么时候更新的。 */
export type LogFileEntry = {
  /** 文件在它所在节点/机器上的相对键，下载时原样回传（服务端按白名单查表）。 */
  rel: string;
  /** 规范文件名：``<归属>-<日期>.<扩展名>``。 */
  name: string;
  /** 分类的**同一侧**：服务角色 / daemon 子系统名 / 客户端上报。 */
  group: string;
  /** 归属：控制面、节点名，或用户名。 */
  owner: string;
  /** 归属的类别：service（进程日志） / daemon / client。 */
  kind: string;
  bytes: number;
  mtimeMs: number;
  node_id: string;
  node_name?: string;
};

export type LogFileList = {
  date: string;
  scope: string;
  operator: string;
  files: LogFileEntry[];
  errors: { node_id: string; node_name?: string; error: string }[];
};

export function listLogFiles(
  token: string,
  params: { date: string; scope?: string; operator?: string }
) {
  return rpc<LogFileList>(token, "admin_log_day_list", params);
}

/** 单个文件的下载地址（带 token 走 fetch 拿 blob，见 LogsPage）。 */
export function logFileDownloadUrl(params: {
  date: string;
  rel: string;
  node_id: string;
  scope?: string;
  operator?: string;
}) {
  const query = new URLSearchParams({ date: params.date, rel: params.rel, node_id: params.node_id });
  if (params.scope) query.set("scope", params.scope);
  if (params.operator) query.set("operator", params.operator);
  return `/admin/logs/file?${query}`;
}

export type NodeImage = { version: string; sha256: string; size: number; uploaded_at: string };
export type NodeUpgradeJob = {
  id: string;
  version: string;
  node_ids: string[];
  status: "queued" | "running" | "succeeded" | "failed";
  created_at: string;
  started_at?: string | null;
  finished_at?: string | null;
  error?: string | null;
  results: Record<string, string>;
};
export type NodeUpgradeOverview = {
  images: NodeImage[];
  jobs: NodeUpgradeJob[];
  upgrader: { configured: boolean; last_seen_at?: string | null };
};

export function getNodeUpgradeOverview(token: string) {
  return rpc<NodeUpgradeOverview>(token, "admin_node_upgrade_overview");
}

export function deleteNodeImage(token: string, version: string) {
  return rpc<NodeUpgradeOverview>(token, "admin_node_image_delete", { version });
}

export function startNodeUpgrade(token: string, version: string, nodeIds: string[]) {
  return rpc<NodeUpgradeJob>(token, "admin_node_upgrade_start", { version, node_ids: nodeIds });
}

export function getNodeUpgradeLog(token: string, jobId: string, offset: number) {
  return rpc<{ job: NodeUpgradeJob; text: string; offset: number }>(token, "admin_node_upgrade_log", { job_id: jobId, offset });
}

// ── 空间清理 ────────────────────────────────────────────────────────────────

export type SpaceItemParams = Record<string, { days?: number }>;
export type SpaceCatalogItem = {
  key: string;
  label: string;
  group: string;
  risk: "low" | "medium";
  default: boolean;
  /** 默认「多少天没改」；null = 这一项不看时间 */
  days: number | null;
  roots: string[];
};
/** orphan / engine_old / log 只出现在节点数据目录里 */
export type SpaceEntryTag = "protected" | "workspace" | "tmp" | "cache" | "regenerable" | "user" | "orphan" | "engine_old" | "log";
/** 不能删的原因；root 是只能展开、不能整个删的容器目录；account 是节点上现有账号的个人目录 */
export type SpaceProtectReason = "root" | "session" | "credential" | "agent_config" | "contains" | "account" | "engine_active" | "node";
export type SpaceEntry = {
  name: string; path: string; type: "dir" | "file" | "link"; bytes: number; mtime: number;
  tag: SpaceEntryTag; protected: boolean; reason: SpaceProtectReason | null;
  /** reason 为 account 时：这个目录属于哪个账号 */
  account_id?: string;
};
export type SpaceScanUser = {
  user_id: string;
  username?: string;
  node_id?: string;
  ok: boolean;
  error?: string;
  items?: Record<string, { bytes: number; count: number; paths: string[] }>;
  top_files?: Array<{ path: string; bytes: number; mtime: number; tag: SpaceEntryTag }>;
};
export type SpaceTarget = { user_id: string; items?: SpaceItemParams; paths?: string[] } | { node_id: string; paths: string[] };
export type SpaceOrderResult = {
  /** 节点数据目录的目标为 null */
  user_id: string | null;
  username: string;
  node_id: string;
  status: "done" | "failed";
  cleaned: string[];
  skipped: Array<{ path: string; reason: string }>;
  failed: string[];
  freed_bytes: number;
  error?: string;
};
export type SpaceOrder = {
  id: string;
  source: "manual" | "browse" | "rule";
  rule_id: string | null;
  status: "running" | "done" | "partial" | "failed" | "cancelled";
  targets: SpaceTarget[];
  results: SpaceOrderResult[];
  freed_bytes: number;
  cancel_requested: boolean;
  error: string | null;
  client_ip: string | null;
  created_at: string;
  finished_at: string | null;
};
export type SpaceRuleTrigger = { kind: "daily"; hour: number } | { kind: "node_disk" | "user_quota"; percent: number };
export type SpaceRule = {
  id: string;
  name: string;
  enabled: boolean;
  trigger: SpaceRuleTrigger;
  scope: { node_ids?: string[]; user_ids?: string[]; kind?: "human" | "ai" };
  exclude_user_ids: string[];
  items: SpaceItemParams;
};

export const spaceApi = {
  catalog: (token: string) => rpc<{ items: SpaceCatalogItem[] }>(token, "admin_space_catalog"),
  scan: (token: string, userIds: string[], items: SpaceItemParams, topFiles = false) =>
    rpc<{ users: SpaceScanUser[] }>(token, "admin_space_scan", { user_ids: userIds, items, top_files: topFiles }),
  list: (token: string, target: { userId: string } | { nodeId: string }, path: string, refresh = false) =>
    rpc<{ path: string; entries: SpaceEntry[] }>(
      token, "admin_space_list", "userId" in target ? { user_id: target.userId, path, refresh } : { node_id: target.nodeId, path, refresh },
    ),
  clean: (token: string, targets: SpaceTarget[]) => rpc<SpaceOrder>(token, "admin_space_clean", { targets }),
  orders: (token: string, limit = 100) => rpc<{ orders: SpaceOrder[] }>(token, "admin_space_orders", { limit }),
  order: (token: string, orderId: string) => rpc<SpaceOrder>(token, "admin_space_order_get", { order_id: orderId }),
  cancel: (token: string, orderId: string) => rpc<SpaceOrder>(token, "admin_space_order_cancel", { order_id: orderId }),
  rules: (token: string) => rpc<{ rules: SpaceRule[]; catalog: SpaceCatalogItem[] }>(token, "admin_space_rules_get"),
  saveRules: (token: string, rules: SpaceRule[]) => rpc<{ rules: SpaceRule[] }>(token, "admin_space_rules_set", { rules }),
  runRule: (token: string, ruleId: string) => rpc<SpaceOrder>(token, "admin_space_rule_run", { rule_id: ruleId }),
};

export type NodeInstallJob = {
  id: string; node_id: string; name: string; host: string; port: number; username: string;
  public_url: string; mode: "install" | "adopt" | "reinstall"; version: string; status: string; step: string;
  fingerprint?: string; error?: string; report?: {system: string; architecture: string; memory_gb: number; disk_free_gb: number; changes: string};
  engines: Partial<Record<EngineKey, boolean>>; subscription_engines?: EngineKey[]; login?: {url?: string; code?: string; instruction: string};
  engine?: EngineKey; events?: {step: string; at: string}[]; cancel_requested: boolean; created_at: string; updated_at: string;
};
export type NodeDeploymentOverview = {
  jobs: NodeInstallJob[]; config: Record<string, string | number>; configured: boolean;
  executor_online: boolean; executor_registered: boolean; image_ready: boolean; version: string;
};
export const getNodeDeployment = (token: string) => rpc<NodeDeploymentOverview>(token, "admin_node_install_overview");
export const startNodeInstall = (token: string, params: Record<string, unknown>) => rpc<NodeInstallJob>(token, "admin_node_install_start", params);
export const nodeInstallAction = (token: string, jobId: string, action: string, params: Record<string, unknown> = {}) => rpc<NodeInstallJob>(token, "admin_node_install_action", {job_id: jobId, action, ...params});
