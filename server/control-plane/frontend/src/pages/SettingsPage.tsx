// 平台设置：概况 / 对外访问 / 认证方式 / LDAP 登录 / 聊天工具渠道 / GitLab 反馈 / 会话与工作区。
// 模型目录在 /models，分组在 /model-groups，额度在 /quotas。客户端设置页同款布局，当前分区写在 ?section=。
// 所有分区共用一份表单：改了哪儿左边导航就亮个点，底部浮条统一「放弃 / 保存」，只提交改过的字段。
import { useCallback, useEffect, useMemo, useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import {
  getChannelSettings,
  getLdapSettings,
  listClientReleases,
  MODEL_ENGINE_LABELS,
  MODEL_ENGINES,
  setChannelSettings,
  setLdapSettings,
  testLdapSettings,
  type ChannelSettings,
  type ChannelSwitches,
  type ClientRelease,
  type ControlSettings,
  type ControlSettingsPatch,
  type LdapSettings,
  type LdapSettingsPatch,
  type ModelEngine,
} from "../api";
import { useAuth } from "../auth";
import ConfirmDialog from "../components/ConfirmDialog";
import { EmptyState, ErrorBar, RelTime, Section, SettingsRow, Stat, Stats, StatusDot, Switch } from "../components/ui";
import { IconBox, IconLayers, IconRefresh, IconSpark } from "../icons";
import { enumLabel } from "../labels";
import { LIMITS } from "../fieldLimits";
import ChannelInstallationsSection from "./settings/ChannelInstallationsSection";
import {
  AUTH_LABELS,
  Note,
  SetLayout,
  engineCatalogView,
  errorMessage,
  notifyErr,
  notifyOk,
  saveSettings,
  savedAuthModes,
  useControlSettings,
  useSection,
} from "./models/common";

const ITEMS = [
  { id: "overview", label: "概况" },
  { id: "access", label: "对外访问" },
  { id: "auth", label: "认证方式" },
  { id: "ldap", label: "LDAP 登录" },
  { id: "channels", label: "聊天工具渠道" },
  { id: "gitlab", label: "GitLab 反馈" },
  { id: "session", label: "会话与工作区" },
] as const;
type SectionId = (typeof ITEMS)[number]["id"];

type FormState = {
  publicUrl: string;
  authMode: string;
  // Codex 的认证模式单独一维：Claude 走订阅、Codex 走网关要能同时成立。
  codexAuthMode: string;
  gatewayUrl: string;
  gatewayKey: string;
  /** 点了「清除」、保存时才真正清掉 */
  clearGatewayKey: boolean;
  sessionIdleMinutes: string;
  uploadMaxMb: string;
  uploadSshEnabled: boolean;
  workspaceQuotaEnabled: boolean;
  workspaceQuotaMb: string;
  gitlabUrl: string;
  gitlabProject: string;
  gitlabToken: string;
  clearGitlabToken: boolean;
  /** LDAP 走自己的接口存，绑定密码留空 = 沿用已存的 */
  ldap: LdapSettingsPatch;
  /** 聊天工具渠道也走自己的接口存 */
  channels: ChannelSwitches;
  /** 泛微 E10 桥接插件的令牌；留空 = 沿用已存的 */
  weaverBridgeToken: string;
};

const LDAP_DEFAULT: LdapSettingsPatch = {
  enabled: false, label: "LDAP Server", host: "", port: 389, tls: "none", bind_dn: "", bind_password: "",
  search_base: "", username_attr: "sAMAccountName", mail_attr: "mail", filter: "",
};

function toLdapForm(ldap: LdapSettings | null): LdapSettingsPatch {
  if (!ldap) return LDAP_DEFAULT;
  const { bind_password_configured: _configured, ...rest } = ldap;
  return { ...LDAP_DEFAULT, ...rest, bind_password: "" };
}

function toForm(settings: ControlSettings | null, ldap: LdapSettings | null = null, channels: ChannelSettings | null = null): FormState {
  const modes = savedAuthModes(settings);
  return {
    publicUrl: settings?.public_base_url || "",
    authMode: modes.claude,
    codexAuthMode: modes.codex,
    gatewayUrl: settings?.gateway?.base_url || "",
    gatewayKey: "",
    clearGatewayKey: false,
    sessionIdleMinutes: String(Math.round((settings?.session_policy?.idle_ms ?? 1_800_000) / 60_000)),
    uploadMaxMb: String(Math.round((settings?.upload?.max_bytes ?? 500 * 1024 * 1024) / 1024 / 1024)),
    uploadSshEnabled: settings?.upload?.ssh_enabled === true,
    workspaceQuotaEnabled: settings?.workspace?.quota_enabled === true,
    workspaceQuotaMb: String(Math.round((settings?.workspace?.quota_bytes ?? 5 * 1024 * 1024 * 1024) / 1024 / 1024)),
    gitlabUrl: settings?.gitlab?.base_url || "",
    gitlabProject: settings?.gitlab?.project_path || "",
    gitlabToken: "",
    clearGitlabToken: false,
    ldap: toLdapForm(ldap),
    channels: { dingtalk: channels?.dingtalk === true, weaver: channels?.weaver === true, feishu: channels?.feishu === true },
    weaverBridgeToken: "",
  };
}

const SECTION_KEYS: Record<Exclude<SectionId, "overview">, (keyof FormState)[]> = {
  access: ["publicUrl", "gatewayUrl", "gatewayKey", "clearGatewayKey"],
  auth: ["authMode", "codexAuthMode"],
  ldap: ["ldap"],
  channels: ["channels", "weaverBridgeToken"],
  gitlab: ["gitlabUrl", "gitlabProject", "gitlabToken", "clearGitlabToken"],
  session: ["sessionIdleMinutes", "uploadMaxMb", "uploadSshEnabled", "workspaceQuotaEnabled", "workspaceQuotaMb"],
};

function positiveNumber(value: string, label: string): number {
  const number = Number(value);
  if (!Number.isFinite(number) || number <= 0) throw new Error(`${label}必须大于 0`);
  return number;
}

/** 密钥输入：不回显原文，已配置时只显示「已配置 · 指纹」；留空保存不覆盖。 */
function SecretInput({
  value,
  configured,
  clearing,
  onChange,
  onClear,
  onUndoClear,
  label,
}: {
  value: string;
  configured: boolean;
  /** 已点清除，等保存 */
  clearing: boolean;
  onChange: (v: string) => void;
  /** 不给 = 这个密钥不能单独清除 */
  onClear?: () => void;
  onUndoClear?: () => void;
  label: string;
}) {
  const [show, setShow] = useState(false);
  if (clearing) {
    return (
      <div className="srow-secret">
        <span className="muted">保存后清除</span>
        <button type="button" className="secondary" onClick={onUndoClear}>撤销</button>
      </div>
    );
  }
  return (
    <div className="srow-secret">
      <input type={show ? "text" : "password"} autoComplete="off" aria-label={label} value={value} onChange={(event) => onChange(event.target.value)} placeholder={configured ? "填写新值以更换" : "未配置"} />
      <button type="button" className="secondary" disabled={!value} onClick={() => setShow((v) => !v)}>{show ? "隐藏" : "显示"}</button>
      {configured && onClear && <button type="button" className="danger" onClick={onClear}>清除</button>}
    </div>
  );
}

const secretDesc = (configured?: boolean, fingerprint?: string | null) => (configured ? `已配置 · 指纹 ${fingerprint || "-"}` : "未配置");

/** 有未保存修改时：关标签页 / 刷新弹浏览器提示；点站内链接弹确认。
 *  ponytail: 路由是 BrowserRouter（没有 useBlocker），命令面板跳转和浏览器后退拦不到；换 data router 后可改用 useBlocker。 */
function useLeaveGuard(dirty: boolean) {
  const navigate = useNavigate();
  const [target, setTarget] = useState<string | null>(null);
  useEffect(() => {
    if (!dirty) return;
    const beforeUnload = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      event.returnValue = "";
    };
    const onClick = (event: MouseEvent) => {
      if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
      const a = (event.target as Element | null)?.closest?.("a[href]") as HTMLAnchorElement | null;
      if (!a || (a.target && a.target !== "_self") || a.origin !== window.location.origin) return;
      if (a.pathname === window.location.pathname && a.search === window.location.search) return;
      event.preventDefault();
      event.stopPropagation();
      setTarget((a.pathname.replace(/^\/admin(?=\/|$)/, "") || "/") + a.search + a.hash);
    };
    window.addEventListener("beforeunload", beforeUnload);
    document.addEventListener("click", onClick, true);
    return () => {
      window.removeEventListener("beforeunload", beforeUnload);
      document.removeEventListener("click", onClick, true);
    };
  }, [dirty]);
  return {
    pending: target !== null,
    stay: () => setTarget(null),
    leave: () => {
      const to = target;
      setTarget(null);
      if (to) navigate(to);
    },
  };
}

export default function SettingsPage() {
  const { token } = useAuth();
  const [section, setSection] = useSection(ITEMS.map((item) => item.id), "overview" as SectionId);
  const { settings, setSettings, loadError, loading, reload } = useControlSettings(token);
  const [form, setForm] = useState<FormState>(() => toForm(null));
  const [busy, setBusy] = useState(false);
  const [confirmClearSecret, setConfirmClearSecret] = useState<"gateway" | "gitlab" | null>(null);
  const [release, setRelease] = useState<ClientRelease | null>(null);
  const [releaseError, setReleaseError] = useState("");
  const [ldap, setLdap] = useState<LdapSettings | null>(null);
  const [ldapError, setLdapError] = useState("");
  const [ldapTest, setLdapTest] = useState<{ busy: boolean; result?: string; tone?: "ok" | "err" }>({ busy: false });

  const [channels, setChannels] = useState<ChannelSettings | null>(null);
  const [channelsError, setChannelsError] = useState("");
  const loadChannels = useCallback(async () => {
    if (!token) return;
    try {
      setChannels(await getChannelSettings(token));
      setChannelsError("");
    } catch (error) {
      setChannelsError(`聊天工具渠道读取失败：admin_channel_settings_get · ${errorMessage(error)}`);
    }
  }, [token]);
  useEffect(() => {
    void loadChannels();
  }, [loadChannels]);

  const loadLdap = useCallback(async () => {
    if (!token) return;
    try {
      setLdap(await getLdapSettings(token));
      setLdapError("");
    } catch (error) {
      setLdapError(`LDAP 设置读取失败：admin_ldap_settings_get · ${errorMessage(error)}`);
    }
  }, [token]);
  useEffect(() => {
    void loadLdap();
  }, [loadLdap]);

  // 设置重新读到 / 保存成功后，表单回到服务端的值。
  useEffect(() => {
    setForm(toForm(settings, ldap, channels));
  }, [settings, ldap, channels]);

  const loadRelease = useCallback(async () => {
    if (!token) return;
    try {
      const result = await listClientReleases(token);
      setRelease(result.items?.find((item) => item.version === result.current_version) || null);
      setReleaseError("");
    } catch (error) {
      setReleaseError(`发版信息读取失败：admin_client_release_list · ${errorMessage(error)}`);
    }
  }, [token]);
  useEffect(() => {
    void loadRelease();
  }, [loadRelease]);

  const saved = useMemo(() => toForm(settings, ldap, channels), [settings, ldap, channels]);
  const setField = <K extends keyof FormState>(key: K, value: FormState[K]) => setForm((current) => ({ ...current, [key]: value }));

  // 密钥字段：只有真输入了新值才算改动，留空不覆盖
  const keyChanged = (key: keyof FormState) => {
    if (key === "gatewayKey") return form.gatewayKey.trim() !== "";
    if (key === "gitlabToken") return form.gitlabToken.trim() !== "";
    if (key === "weaverBridgeToken") return form.weaverBridgeToken.trim() !== "";
    if (key === "ldap") return JSON.stringify(form.ldap) !== JSON.stringify(saved.ldap);
    if (key === "channels") return JSON.stringify(form.channels) !== JSON.stringify(saved.channels);
    return form[key] !== saved[key];
  };
  const sectionDirty = (id: keyof typeof SECTION_KEYS) => SECTION_KEYS[id].some(keyChanged);
  const dirtyMap = { access: sectionDirty("access"), auth: sectionDirty("auth"), ldap: sectionDirty("ldap"), channels: sectionDirty("channels"), gitlab: sectionDirty("gitlab"), session: sectionDirty("session") };
  const setLdapField = <K extends keyof LdapSettingsPatch>(key: K, value: LdapSettingsPatch[K]) =>
    setForm((current) => ({ ...current, ldap: { ...current.ldap, [key]: value } }));
  const dirty = Object.values(dirtyMap).some(Boolean);
  const guard = useLeaveGuard(dirty);

  // 只提交改动过的分区：改对外地址不会连带让网关目录 / 档位探测失效。
  const buildPatch = (): { patch: ControlSettingsPatch; success: string } => {
    const patch: ControlSettingsPatch = {};
    if (form.publicUrl !== saved.publicUrl) patch.public_base_url = form.publicUrl.trim();
    if (form.gatewayUrl !== saved.gatewayUrl) patch.gateway_base_url = form.gatewayUrl.trim();
    if (keyChanged("gatewayKey") && !form.clearGatewayKey) patch.gateway_api_key = form.gatewayKey.trim();
    if (form.clearGatewayKey) patch.clear_gateway_api_key = true;
    if (dirtyMap.auth) {
      patch.auth_mode = form.authMode;
      patch.codex_auth_mode = form.codexAuthMode;
    }
    if (form.gitlabUrl !== saved.gitlabUrl || form.gitlabProject !== saved.gitlabProject) {
      patch.gitlab_base_url = form.gitlabUrl.trim();
      patch.gitlab_project_path = form.gitlabProject.trim();
    }
    if (keyChanged("gitlabToken") && !form.clearGitlabToken) patch.gitlab_token = form.gitlabToken.trim();
    if (form.clearGitlabToken) patch.clear_gitlab_token = true;
    if (dirtyMap.session) {
      patch.sessions_idle_ms = Math.round(positiveNumber(form.sessionIdleMinutes, "会话闲置回收时长") * 60_000);
      patch.upload_max_bytes = Math.round(positiveNumber(form.uploadMaxMb, "上传上限") * 1024 * 1024);
      patch.upload_ssh_enabled = form.uploadSshEnabled;
      patch.workspace_quota_enabled = form.workspaceQuotaEnabled;
      patch.workspace_quota_bytes = Math.round(Number(form.workspaceQuotaMb) * 1024 * 1024);
    }
    return { patch, success: dirtyMap.auth ? "设置已保存。认证方式变了，到「模型目录」刷新对应引擎的目录" : "设置已保存" };
  };

  const save = async () => {
    if (!token || !dirty) return;
    let built: ReturnType<typeof buildPatch>;
    try {
      built = buildPatch();
    } catch (validationError) {
      notifyErr(errorMessage(validationError));
      return;
    }
    setBusy(true);
    if (dirtyMap.ldap) {
      try {
        setLdap(await setLdapSettings(token, form.ldap));
        if (Object.keys(built.patch).length === 0) notifyOk("LDAP 设置已保存");
      } catch (error) {
        notifyErr(`LDAP 设置没保存：${errorMessage(error)}`);
        setBusy(false);
        return;
      }
    }
    // 对外访问地址和渠道开关一起改时，先存地址：打开渠道要求地址已填
    if (Object.keys(built.patch).length > 0) {
      const result = await saveSettings(token, built.patch, built.success);
      if (!result) {
        setBusy(false);
        return;
      }
      setSettings(result);
    }
    if (dirtyMap.channels) {
      try {
        const bridgeToken = form.weaverBridgeToken.trim();
        setChannels(await setChannelSettings(token, { ...form.channels, ...(bridgeToken ? { weaver_bridge_token: bridgeToken } : {}) }));
        if (Object.keys(built.patch).length === 0 && !dirtyMap.ldap) notifyOk("聊天工具渠道已保存");
      } catch (error) {
        notifyErr(`聊天工具渠道没保存：${errorMessage(error)}`);
      }
    }
    setBusy(false);
  };

  const runLdapTest = async () => {
    if (!token) return;
    setLdapTest({ busy: true });
    try {
      const result = await testLdapSettings(token, form.ldap);
      setLdapTest({ busy: false, tone: "ok", result: `连接成功，目录里有 ${result.user_count} 个账号` });
    } catch (error) {
      setLdapTest({ busy: false, tone: "err", result: errorMessage(error) });
    }
  };

  const discard = () => setForm(toForm(settings, ldap, channels));

  const modes = savedAuthModes(settings);
  const authModes = settings?.auth?.modes?.length ? settings.auth.modes : ["gateway", "claude_subscription"];
  // 概况里的目录状态：数据来自 settings.catalog / settings.codex_catalog 及各自的 *_meta
  const catalogMetaOf = (engine: ModelEngine) => (engine === "codex" ? settings?.codex_catalog_meta : settings?.catalog_meta);
  const catalogOf = (engine: ModelEngine) => (engine === "codex" ? settings?.codex_catalog : settings?.catalog);
  const catalogRow = (engine: ModelEngine) => {
    const view = engineCatalogView(settings, engine);
    const meta = catalogMetaOf(engine);
    const source = catalogOf(engine)?.source;
    if (view.mismatch) return <StatusDot tone="warn">需要刷新 · 目录与当前认证模式不一致</StatusDot>;
    if (view.pending || meta?.loading) return <StatusDot tone="warn">正在后台获取</StatusDot>;
    if (!view.hasCatalog) return <StatusDot tone="warn">需要刷新 · 还没有目录</StatusDot>;
    return (
      <StatusDot tone={meta?.stale || meta?.last_error ? "warn" : "ok"}>
        {enumLabel(source, "-")} · {view.models.length} 个{meta?.fetched_at && <> · <RelTime value={meta.fetched_at} /></>}
      </StatusDot>
    );
  };
  const syncNodes = settings?.sync?.nodes || [];
  const syncPending = syncNodes.filter((n) => n.status !== "applied");
  const authChanged = (engine: ModelEngine) => (engine === "codex" ? form.codexAuthMode !== saved.codexAuthMode : form.authMode !== saved.authMode);

  return (
    <SetLayout title="平台设置" items={ITEMS.map((item) => ({ ...item, dirty: item.id !== "overview" && dirtyMap[item.id] }))} section={section} onSection={setSection}>
      {loadError && <ErrorBar onRetry={() => void reload()}>{loadError}</ErrorBar>}

      {section === "overview" && (
        <>
          <Stats>
            <Stat
              icon={<IconSpark />}
              tone={!settings ? undefined : syncPending.length ? "warn" : "ok"}
              label="配置下发"
              value={!settings ? "—" : `${syncNodes.length - syncPending.length}/${syncNodes.length}`}
              unit="台已同步"
              sub={!settings ? undefined : syncPending.length ? `还没拿到：${syncPending.map((n) => n.error ? `${n.node_id}（${n.error}）` : n.node_id).join("、")}` : undefined}
            />
            {MODEL_ENGINES.map((engine) => (
              <Stat
                key={engine}
                icon={<IconLayers />}
                label={`${MODEL_ENGINE_LABELS[engine]} 目录`}
                value={settings ? engineCatalogView(settings, engine).models.length : "—"}
                unit="个模型"
                sub={settings ? enumLabel(modes[engine]) : undefined}
              />
            ))}
            <Stat
              icon={<IconBox />}
              tone={release ? "ok" : undefined}
              label="当前发版"
              value={<span className="mono-v">{release ? `v${release.version}` : "—"}</span>}
              sub={<>{release ? `${release.date || ""} · ` : releaseError ? `${releaseError} · ` : "当前没有已发布版本 · "}<Link className="link" to="/client-releases">管理发版</Link></>}
            />
          </Stats>

          <Section
            title="引擎"
            actions={
              <>
                <Link className="link" to="/models">模型目录</Link>
                <button type="button" className="quiet sm" disabled={loading || dirty} title={dirty ? "有未保存的修改，先保存或放弃" : undefined} onClick={() => { void reload(); void loadRelease(); }}>
                  <IconRefresh />刷新
                </button>
              </>
            }
          >
            {!settings ? (
              <EmptyState loading />
            ) : (
              MODEL_ENGINES.map((engine) => (
                <SettingsRow key={engine} label={`${MODEL_ENGINE_LABELS[engine]}`} desc={<>辅助模型 {settings.oneshot?.[engine] || "自动（目录里最轻量的）"}</>}>
                  <span className="tag">{enumLabel(modes[engine])}</span>
                  {catalogRow(engine)}
                  <button type="button" className="quiet sm" onClick={() => setSection("auth")}>认证方式 →</button>
                </SettingsRow>
              ))
            )}
          </Section>

          {settings && (
            <Section title="连接">
              <SettingsRow label="对外地址">
                <span className="mono">{saved.publicUrl || "-"}</span>
                <button type="button" className="quiet sm" onClick={() => setSection("access")}>修改 →</button>
              </SettingsRow>
              <SettingsRow label="模型网关">
                <span className="mono">{saved.gatewayUrl || "-"}</span>
                <button type="button" className="quiet sm" onClick={() => setSection("access")}>修改 →</button>
              </SettingsRow>
              <SettingsRow label="GitLab 反馈">
                <StatusDot tone={settings.gitlab?.configured ? "ok" : "off"}>{settings.gitlab?.configured ? "已就绪" : "未完整配置"}</StatusDot>
                <button type="button" className="quiet sm" onClick={() => setSection("gitlab")}>配置 →</button>
              </SettingsRow>
            </Section>
          )}

        </>
      )}

      {section === "access" && (
        <Section title="对外访问" flush>
          <SettingsRow label="对外访问地址" desc="用于客户端登录，修改后请确认地址可访问。">
            <input className="sinput mono" aria-label="对外访问地址" value={form.publicUrl} onChange={(event) => setField("publicUrl", event.target.value)} placeholder="https://awb.example.com" />
          </SettingsRow>
          <SettingsRow label="模型网关" desc="使用网关认证的引擎共用此地址。">
            <input className="sinput mono" aria-label="网关 Base URL" value={form.gatewayUrl} onChange={(event) => setField("gatewayUrl", event.target.value)} placeholder="https://gateway.example.com" />
          </SettingsRow>
          <SettingsRow label="网关密钥" desc={secretDesc(settings?.gateway?.api_key_configured, settings?.gateway?.api_key_fingerprint)}>
            <SecretInput
              label="网关 API Key"
              value={form.gatewayKey}
              configured={Boolean(settings?.gateway?.api_key_configured)}
              clearing={form.clearGatewayKey}
              onChange={(value) => setField("gatewayKey", value)}
              onClear={() => setConfirmClearSecret("gateway")}
              onUndoClear={() => setField("clearGatewayKey", false)}
            />
          </SettingsRow>
        </Section>
      )}

      {section === "auth" && (
        <Section title="认证方式" flush>
          <SettingsRow label="Claude 引擎认证" desc="网关在「对外访问」配置；订阅账号在节点详情同步。">
            <select aria-label="Claude 认证方式" value={form.authMode} onChange={(event) => setField("authMode", event.target.value)} disabled={busy}>
              {authModes.map((mode) => <option key={mode} value={mode}>{AUTH_LABELS[mode] || mode}</option>)}
            </select>
          </SettingsRow>
          <SettingsRow label="Codex 引擎认证">
            <select aria-label="Codex 认证方式" value={form.codexAuthMode} onChange={(event) => setField("codexAuthMode", event.target.value)} disabled={busy}>
              {authModes.map((mode) => <option key={mode} value={mode}>{AUTH_LABELS[mode] || mode}</option>)}
            </select>
          </SettingsRow>
          {MODEL_ENGINES.some(authChanged) && (
            <Note tone="warn">
              保存后请到 <Link className="link" to="/models">模型目录</Link> 刷新 {MODEL_ENGINES.filter(authChanged).map((engine) => MODEL_ENGINE_LABELS[engine]).join("、")} 的目录。
            </Note>
          )}
        </Section>
      )}

      {section === "ldap" && (
        <Section title="LDAP 登录" flush>
          {ldapError && <ErrorBar onRetry={() => void loadLdap()}>{ldapError}</ErrorBar>}
          <SettingsRow label="启用 LDAP" desc="已绑定的账号改用域密码，本地密码失效。可用 Beatrice 或域账号名登录。">
            <Switch label="启用 LDAP" checked={form.ldap.enabled} onChange={(value) => setLdapField("enabled", value)} />
          </SettingsRow>
          <SettingsRow label="标签">
            <input className="sinput" aria-label="标签" maxLength={LIMITS.ldapLabel} value={form.ldap.label} onChange={(event) => setLdapField("label", event.target.value)} placeholder="LDAP Server" />
          </SettingsRow>
          <SettingsRow label="主机">
            <input className="sinput mono" aria-label="LDAP 主机" maxLength={LIMITS.ldapHost} value={form.ldap.host} onChange={(event) => setLdapField("host", event.target.value)} placeholder="10.0.0.10" />
          </SettingsRow>
          <SettingsRow label="端口" desc="LDAP 一般 389，LDAPS 一般 636。">
            <input type="number" min="1" max="65535" aria-label="LDAP 端口" value={form.ldap.port} onChange={(event) => setLdapField("port", Number(event.target.value))} />
          </SettingsRow>
          <SettingsRow label="TLS" desc="不加密会明文传输域密码，生产环境请用 LDAPS 或 StartTLS。">
            <select aria-label="TLS" value={form.ldap.tls} onChange={(event) => setLdapField("tls", event.target.value as LdapSettingsPatch["tls"])}>
              <option value="none">不加密</option>
              <option value="starttls">StartTLS</option>
              <option value="ldaps">LDAPS</option>
            </select>
          </SettingsRow>
          <SettingsRow label="Application DN" desc="查询服务账号，仅需只读权限。">
            <input className="sinput mono" aria-label="Application DN" maxLength={LIMITS.ldapDn} value={form.ldap.bind_dn} onChange={(event) => setLdapField("bind_dn", event.target.value)} placeholder="cn=svc-beatrice,cn=Users,dc=example,dc=local" />
          </SettingsRow>
          <SettingsRow label="Application DN 密码">
            <input className="sinput" type="password" autoComplete="new-password" aria-label="Application DN 密码" value={form.ldap.bind_password || ""} onChange={(event) => setLdapField("bind_password", event.target.value)} placeholder={ldap?.bind_password_configured ? "已配置，留空保留现有密码" : "未配置"} />
          </SettingsRow>
          <SettingsRow label="搜索库">
            <input className="sinput mono" aria-label="搜索库" maxLength={LIMITS.ldapDn} value={form.ldap.search_base} onChange={(event) => setLdapField("search_base", event.target.value)} placeholder="dc=example,dc=local" />
          </SettingsRow>
          <SettingsRow label="用户名属性" desc="AD 用 sAMAccountName，OpenLDAP 一般用 uid。">
            <input className="sinput mono" aria-label="用户名属性" maxLength={LIMITS.ldapAttr} value={form.ldap.username_attr} onChange={(event) => setLdapField("username_attr", event.target.value)} placeholder="sAMAccountName" />
          </SettingsRow>
          <SettingsRow label="邮箱属性">
            <input className="sinput mono" aria-label="邮箱属性" maxLength={LIMITS.ldapAttr} value={form.ldap.mail_attr} onChange={(event) => setLdapField("mail_attr", event.target.value)} placeholder="mail" />
          </SettingsRow>
          <SettingsRow label="搜索过滤器" desc="可选，默认仅查人员；可追加条件限制范围，如指定组。">
            <input className="sinput mono" aria-label="搜索过滤器" maxLength={LIMITS.ldapFilter} value={form.ldap.filter} onChange={(event) => setLdapField("filter", event.target.value)} placeholder="(memberOf=CN=Beatrice,OU=Groups,DC=example,DC=local)" />
          </SettingsRow>
          <SettingsRow label="测试连接" desc="使用当前填写值测试，不保存。">
            <div className="srow-secret">
              <button type="button" className="secondary" disabled={ldapTest.busy || !form.ldap.host} onClick={() => void runLdapTest()}>
                {ldapTest.busy ? "连接中…" : "测试连接"}
              </button>
              {ldapTest.result && <StatusDot tone={ldapTest.tone === "ok" ? "ok" : "bad"}>{ldapTest.result}</StatusDot>}
            </div>
          </SettingsRow>
        </Section>
      )}

      {section === "channels" && (
        <>
          <Section title="聊天工具渠道" flush>
            {channelsError && <ErrorBar onRetry={() => void loadChannels()}>{channelsError}</ErrorBar>}
            <SettingsRow label="飞书" desc="支持私聊、群聊 @、图片文件收发与任务联动，使用长连接模式。">
              <Switch label="飞书" checked={form.channels.feishu} onChange={(value) => setForm((current) => ({ ...current, channels: { ...current.channels, feishu: value } }))} />
            </SettingsRow>
            <SettingsRow label="钉钉" desc="支持私聊和群聊 @。">
              <Switch label="钉钉" checked={form.channels.dingtalk} onChange={(value) => setForm((current) => ({ ...current, channels: { ...current.channels, dingtalk: value } }))} />
            </SettingsRow>
            <SettingsRow label="泛微 E10" desc="需要部署 E10 桥接插件。">
              <Switch label="泛微 E10" checked={form.channels.weaver} onChange={(value) => setForm((current) => ({ ...current, channels: { ...current.channels, weaver: value } }))} />
            </SettingsRow>
            <SettingsRow
              label="泛微桥接令牌"
              desc={`填入 E10 插件配置 beatrice.bridge.token，至少 16 位。${channels ? ` ${secretDesc(channels.weaver_bridge_token_configured, channels.weaver_bridge_token_fingerprint)}` : ""}`}
            >
              <SecretInput label="泛微桥接令牌" value={form.weaverBridgeToken} configured={Boolean(channels?.weaver_bridge_token_configured)} clearing={false} onChange={(value) => setField("weaverBridgeToken", value)} />
            </SettingsRow>
            {channels && !channels.public_base_url_configured && !saved.publicUrl ? (
              <Note tone="warn">请先填写「对外访问地址」，供成员首次关联 Beatrice 账号。</Note>
            ) : (
              <>
                <Note>关闭渠道会暂停机器人消息处理，重新开启后恢复。也可以在下方直接连接和管理机器人，或在客户端员工详情「能力 → 集成」管理。</Note>
                {form.channels.feishu && (
                  <Note>
                    飞书走 WebSocket 长连接，无需公网回调地址。配置顺序：先在飞书开放平台创建企业自建应用、开启「机器人」能力并授予消息权限（<code>im:message</code> 等）→{" "}
                    <b>先在下方连接机器人让长连接显示「已连接」</b> → 再回飞书「事件与回调」选择「使用长连接接收事件」并添加{" "}
                    <code>im.message.receive_v1</code> → 发布版本即可使用。
                  </Note>
                )}
                {form.channels.weaver && saved.publicUrl && (
                  <Note>
                    泛微 E10 桥接插件的 beatrice.bridge.url 填 <code>{saved.publicUrl.replace(/\/+$/, "")}</code>；机器人「自定义回调」的地址填{" "}
                    <code>{saved.publicUrl.replace(/\/+$/, "")}/team/hooks/weaver/callback</code>。钉钉走 Stream 长连接，不用配回调，但控制面要能访问 api.dingtalk.com。
                  </Note>
                )}
              </>
            )}
          </Section>
          {token && <ChannelInstallationsSection token={token} savedChannels={saved.channels} />}
        </>
      )}

      {section === "gitlab" && (
        <Section title="GitLab 反馈" flush>
          <SettingsRow label="GitLab 地址" desc="客户端反馈提交到此 GitLab 项目，每半小时同步回复和状态。">
            <input className="sinput mono" aria-label="GitLab 地址" value={form.gitlabUrl} onChange={(event) => setField("gitlabUrl", event.target.value)} placeholder="https://git.example.com" />
          </SettingsRow>
          <SettingsRow label="项目路径">
            <input className="sinput mono" aria-label="项目路径" value={form.gitlabProject} onChange={(event) => setField("gitlabProject", event.target.value)} placeholder="group/repo" />
          </SettingsRow>
          <SettingsRow label="Project Access Token" desc={secretDesc(settings?.gitlab?.token_configured, settings?.gitlab?.token_fingerprint)}>
            <SecretInput
              label="Project Access Token"
              value={form.gitlabToken}
              configured={Boolean(settings?.gitlab?.token_configured)}
              clearing={form.clearGitlabToken}
              onChange={(value) => setField("gitlabToken", value)}
              onClear={() => setConfirmClearSecret("gitlab")}
              onUndoClear={() => setField("clearGitlabToken", false)}
            />
          </SettingsRow>
        </Section>
      )}

      {section === "session" && (
        <Section title="会话与工作区" flush>
          <SettingsRow label="会话空闲回收" desc="单位分钟，适用于两个引擎。运行中的会话不回收，下次发消息自动恢复；节点可用内存低于 25% 时按 5 分钟回收。">
            <input type="number" min="1" max="1440" aria-label="会话闲置多久后回收（分钟）" value={form.sessionIdleMinutes} onChange={(event) => setField("sessionIdleMinutes", event.target.value)} />
          </SettingsRow>
          <SettingsRow label="单文件上传上限（MB）">
            <input type="number" min="1" max="10240" aria-label="上传上限（MB）" value={form.uploadMaxMb} onChange={(event) => setField("uploadMaxMb", event.target.value)} />
          </SettingsRow>
          <SettingsRow label="SSH 上传">
            <Switch label="允许上传到 SSH 项目" checked={form.uploadSshEnabled} onChange={(value) => setField("uploadSshEnabled", value)} />
          </SettingsRow>
          <SettingsRow label="个人磁盘配额" desc="包含 home、工作区和会话数据。超额后禁止上传，已有内容保留。">
            <Switch label="启用个人磁盘配额" checked={form.workspaceQuotaEnabled} onChange={(value) => setField("workspaceQuotaEnabled", value)} />
          </SettingsRow>
          <SettingsRow label="默认配额（MB）" desc="0 为不限">
            <input type="number" min="0" max="1048576" aria-label="默认配额（MB，0 为不限）" value={form.workspaceQuotaMb} onChange={(event) => setField("workspaceQuotaMb", event.target.value)} />
          </SettingsRow>
        </Section>
      )}

      {dirty && (
        <div className="mp-dirtybar" role="region" aria-label="未保存的修改">
          <span>有未保存的修改{ITEMS.filter((item) => item.id !== "overview" && dirtyMap[item.id]).length > 0 && <> · {ITEMS.filter((item) => item.id !== "overview" && dirtyMap[item.id]).map((item) => item.label).join("、")}</>}</span>
          <button type="button" className="secondary" disabled={busy} onClick={discard}>放弃</button>
          <button type="button" disabled={busy} onClick={() => void save()}>{busy ? "保存中..." : "保存"}</button>
        </div>
      )}

      <ConfirmDialog
        open={confirmClearSecret !== null}
        title={confirmClearSecret === "gateway" ? "清除网关 API Key？" : "清除 GitLab Token？"}
        body={<p className="muted">{confirmClearSecret === "gateway"
          ? "保存后，使用此 API Key 的模型网关可能无法通过认证。"
          : "保存后，Beatrice 将无法用此 Token 提交和同步问题反馈。"}保存前可以撤销。</p>}
        confirmLabel="标记清除"
        danger
        onConfirm={() => {
          if (confirmClearSecret === "gateway") setField("clearGatewayKey", true);
          if (confirmClearSecret === "gitlab") setField("clearGitlabToken", true);
          setConfirmClearSecret(null);
        }}
        onCancel={() => setConfirmClearSecret(null)}
      />
      <ConfirmDialog
        open={guard.pending}
        title="放弃未保存的修改？"
        body={<p className="muted">平台设置里有改动还没保存，离开后会丢失。</p>}
        confirmLabel="放弃并离开"
        cancelLabel="留在这里"
        danger
        onConfirm={guard.leave}
        onCancel={guard.stay}
      />
    </SetLayout>
  );
}
