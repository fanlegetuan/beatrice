// 管理端「聊天工具渠道」里的机器人连接管理：查看状态、直连飞书/钉钉、断开连接。
import { useCallback, useEffect, useMemo, useState } from "react";
import {
  connectAdminChannelInstallation,
  disconnectAdminChannelInstallation,
  listAdminChannelInstallations,
  type AdminChannelEmployee,
  type AdminChannelInstallation,
  type ChannelSwitches,
} from "../../api";
import ConfirmDialog from "../../components/ConfirmDialog";
import { EmptyState, ErrorBar, Section, SettingsRow, StatusDot, type Tone } from "../../components/ui";
import { IconRefresh } from "../../icons";
import { Note, errorMessage, notifyErr, notifyOk } from "../models/common";

const PLATFORM_LABELS: Record<string, string> = {
  feishu: "飞书",
  dingtalk: "钉钉",
  weaver: "泛微 E10",
};

const CONN_LABELS: Record<AdminChannelInstallation["connection"]["state"], { tone: Tone; label: string }> = {
  connected: { tone: "ok", label: "已连接" },
  connecting: { tone: "warn", label: "连接中" },
  error: { tone: "bad", label: "连接出错" },
  disconnected: { tone: "off", label: "已断开" },
};

export default function ChannelInstallationsSection({
  token,
  savedChannels,
}: {
  token: string;
  savedChannels: ChannelSwitches;
}) {
  const [installs, setInstalls] = useState<AdminChannelInstallation[]>([]);
  const [employees, setEmployees] = useState<AdminChannelEmployee[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [loadErr, setLoadErr] = useState("");
  const [busy, setBusy] = useState(false);

  const [employeeId, setEmployeeId] = useState("");
  const [platform, setPlatform] = useState<"feishu" | "dingtalk">("feishu");
  const [region, setRegion] = useState<"feishu" | "lark">("feishu");
  const [appKey, setAppKey] = useState("");
  const [appSecret, setAppSecret] = useState("");
  const [connectErr, setConnectErr] = useState("");
  const [confirmDisconnect, setConfirmDisconnect] = useState<AdminChannelInstallation | null>(null);

  const connectablePlatforms = useMemo(() => {
    const out: ("feishu" | "dingtalk")[] = [];
    if (savedChannels.feishu) out.push("feishu");
    if (savedChannels.dingtalk) out.push("dingtalk");
    return out;
  }, [savedChannels.dingtalk, savedChannels.feishu]);

  const load = useCallback(async () => {
    if (!token) return;
    setBusy(true);
    try {
      const data = await listAdminChannelInstallations(token);
      setInstalls(data.installations || []);
      setEmployees(data.employees || []);
      setLoadErr("");
    } catch (error) {
      setLoadErr(`机器人列表读取失败：${errorMessage(error)}`);
    } finally {
      setLoaded(true);
      setBusy(false);
    }
  }, [token]);

  useEffect(() => {
    void load();
  }, [load]);

  useEffect(() => {
    if (employees.length > 0 && !employees.some((e) => e.id === employeeId)) {
      setEmployeeId(employees[0].id);
    }
  }, [employees, employeeId]);

  useEffect(() => {
    if (connectablePlatforms.length > 0 && !connectablePlatforms.includes(platform)) {
      setPlatform(connectablePlatforms[0]);
    }
  }, [connectablePlatforms, platform]);

  const handleConnect = async () => {
    if (!employeeId || !appKey.trim() || !appSecret.trim()) return;
    setBusy(true);
    setConnectErr("");
    try {
      const config: Record<string, string> = {
        app_key: appKey.trim(),
        app_secret: appSecret.trim(),
      };
      if (platform === "feishu" && region === "lark") {
        config.region = "lark";
      }
      await connectAdminChannelInstallation(token, {
        employee_id: employeeId,
        channel_type: platform,
        config,
      });
      notifyOk(`${PLATFORM_LABELS[platform] || platform}机器人已连接`);
      setAppKey("");
      setAppSecret("");
      await load();
    } catch (error) {
      setConnectErr(errorMessage(error));
    } finally {
      setBusy(false);
    }
  };

  const handleDisconnect = async () => {
    if (!confirmDisconnect) return;
    const target = confirmDisconnect;
    setConfirmDisconnect(null);
    setBusy(true);
    try {
      await disconnectAdminChannelInstallation(token, target.id);
      notifyOk("机器人已断开");
      await load();
    } catch (error) {
      notifyErr(`断开失败：${errorMessage(error)}`);
    } finally {
      setBusy(false);
    }
  };

  return (
    <>
      <Section
        title="已连接的机器人"
        flush
        actions={
          <button type="button" className="quiet sm" disabled={busy} onClick={() => void load()}>
            <IconRefresh />刷新
          </button>
        }
      >
        {loadErr && <ErrorBar onRetry={() => void load()}>{loadErr}</ErrorBar>}
        {!loaded ? (
          <EmptyState loading />
        ) : installs.length === 0 ? (
          <EmptyState>还没有数字员工连接聊天机器人。</EmptyState>
        ) : (
          installs.map((inst) => {
            const st = CONN_LABELS[inst.connection.state] || CONN_LABELS.connecting;
            const meta = [
              PLATFORM_LABELS[inst.channel_type] || inst.channel_type,
              inst.space_name || inst.space_id,
              inst.app_id,
              inst.bot_name,
              `已关联 ${inst.bound_user_count} 人`,
            ]
              .filter(Boolean)
              .join(" · ");
            return (
              <SettingsRow
                key={inst.id}
                label={inst.employee_name || inst.employee_id}
                desc={
                  <>
                    <span>{meta}</span>
                    {inst.connection.error && <span className="bad"> · {inst.connection.error}</span>}
                  </>
                }
              >
                <StatusDot tone={st.tone}>{st.label}</StatusDot>
                <button
                  type="button"
                  className="secondary sm"
                  disabled={busy}
                  onClick={() => setConfirmDisconnect(inst)}
                >
                  断开
                </button>
              </SettingsRow>
            );
          })
        )}
      </Section>

      <Section title="连接新机器人" flush>
        {connectablePlatforms.length === 0 ? (
          <Note tone="warn">请先在上方开启「飞书」或「钉钉」并点击底部「保存」，再连接机器人。</Note>
        ) : employees.length === 0 ? (
          <Note>当前没有可连接的活跃数字员工，请先在「团队空间」里创建数字员工。</Note>
        ) : (
          <>
            {connectErr && <ErrorBar>{connectErr}</ErrorBar>}
            <SettingsRow label="数字员工" desc="选择要绑定聊天机器人的数字员工。">
              <select
                aria-label="数字员工"
                value={employeeId}
                onChange={(event) => setEmployeeId(event.target.value)}
                disabled={busy}
              >
                {employees.map((emp) => (
                  <option key={emp.id} value={emp.id}>
                    {emp.name}（{emp.space_name || emp.space_id}）
                  </option>
                ))}
              </select>
            </SettingsRow>
            <SettingsRow label="平台">
              <select
                aria-label="聊天平台"
                value={platform}
                onChange={(event) => setPlatform(event.target.value as "feishu" | "dingtalk")}
                disabled={busy}
              >
                {connectablePlatforms.map((p) => (
                  <option key={p} value={p}>
                    {PLATFORM_LABELS[p] || p}
                  </option>
                ))}
              </select>
            </SettingsRow>
            {platform === "feishu" && (
              <SettingsRow label="服务区域" desc="飞书国内企业自建应用选「飞书 (open.feishu.cn)」。">
                <select
                  aria-label="飞书服务区域"
                  value={region}
                  onChange={(event) => setRegion(event.target.value as "feishu" | "lark")}
                  disabled={busy}
                >
                  <option value="feishu">飞书（open.feishu.cn）</option>
                  <option value="lark">Lark 国际版（open.larksuite.com）</option>
                </select>
              </SettingsRow>
            )}
            <SettingsRow
              label={platform === "feishu" ? "App ID (Client ID)" : "AppKey (Client ID)"}
              desc={platform === "feishu" ? "在飞书开放平台「凭证与基础信息」查看，形如 cli_xxx。" : undefined}
            >
              <input
                className="sinput mono"
                aria-label="App ID"
                value={appKey}
                onChange={(event) => setAppKey(event.target.value)}
                placeholder={platform === "feishu" ? "cli_xxxxxxxxxxxxxxxx" : "AppKey"}
                disabled={busy}
              />
            </SettingsRow>
            <SettingsRow label="App Secret">
              <input
                className="sinput mono"
                type="password"
                autoComplete="off"
                aria-label="App Secret"
                value={appSecret}
                onChange={(event) => setAppSecret(event.target.value)}
                placeholder="App Secret"
                disabled={busy}
              />
            </SettingsRow>
            <SettingsRow label="操作" desc="连接时会立刻校验凭证并建立长连接。">
              <button
                type="button"
                disabled={busy || !employeeId || !appKey.trim() || !appSecret.trim()}
                onClick={() => void handleConnect()}
              >
                {busy ? "连接中…" : "连接机器人"}
              </button>
            </SettingsRow>
          </>
        )}
      </Section>

      <ConfirmDialog
        open={confirmDisconnect !== null}
        title="断开机器人连接？"
        body={
          <p className="muted">
            断开「{confirmDisconnect?.employee_name || confirmDisconnect?.employee_id}」的
            {confirmDisconnect ? PLATFORM_LABELS[confirmDisconnect.channel_type] || confirmDisconnect.channel_type : ""}
            机器人连接后，该机器人不再收发消息，已有的对话和任务都会保留。
          </p>
        }
        confirmLabel="断开连接"
        danger
        onConfirm={() => void handleDisconnect()}
        onCancel={() => setConfirmDisconnect(null)}
      />
    </>
  );
}
