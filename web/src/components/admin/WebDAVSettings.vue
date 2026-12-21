<script setup lang="ts">
import { computed, onActivated, onMounted } from "vue";
import { fetchSystemConfig, updateWebDAVConfig, type SystemConfig } from "@/api/auth";
import type { Account } from "@/api/types";
import { useAccountsStore } from "@/stores/accounts";
import AppBadge from "@/components/base/AppBadge.vue";
import AppButton from "@/components/base/AppButton.vue";
import AppInput from "@/components/base/AppInput.vue";
import InputActionField from "@/components/admin/InputActionField.vue";
import SettingsBoolSegment from "@/components/admin/SettingsBoolSegment.vue";
import SettingsCard from "@/components/admin/SettingsCard.vue";
import SettingsRow from "@/components/admin/SettingsRow.vue";
import SettingsHelpTooltip from "@/components/admin/SettingsHelpTooltip.vue";
import TaskAccountLogo from "@/components/admin/TaskAccountLogo.vue";
import { useSettingsForm, useSettingsSave } from "@/composables/useSettingsForm";
import { useAdminPageLoading } from "@/composables/useAdminLoadingBar";
import { useSettingsLoad } from "@/composables/useSettingsLoad";
import { copyTextToClipboard } from "@/composables/useToast";

const props = withDefaults(
  defineProps<{
    accent?: string;
  }>(),
  { accent: "var(--brand)" },
);

const { loading, runLoad } = useSettingsLoad();
const { runSave } = useSettingsSave();
useAdminPageLoading("share", loading);

const accountsStore = useAccountsStore();
const accounts = computed(() => accountsStore.accounts);
let initialized = false;

function normalizeAccountIds(ids: number[]): number[] {
  const out = Array.from(new Set(ids.filter((id) => Number.isInteger(id) && id > 0)));
  out.sort((a, b) => a - b);
  return out;
}

function sameAccountIdList(a: number[], b: number[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

const { settings, isDirty, isFieldChanged, applyBaseline, revert: revertSettings } = useSettingsForm(
  {
    webdav_enabled: false,
    webdav_restrict_accounts: false,
    webdav_exposed_account_ids: [] as number[],
  },
  {
    compareField(key, current, original) {
      if (key === "webdav_exposed_account_ids") {
        return !sameAccountIdList(current as number[], original as number[]);
      }
      return current !== original;
    },
  },
);

const webdavServerUrl = computed(() => {
  if (typeof window === "undefined") return "";
  return `${window.location.origin.replace(/\/$/, "")}/dav`;
});

const isExposureChanged = computed(
  () => isFieldChanged("webdav_restrict_accounts") || isFieldChanged("webdav_exposed_account_ids"),
);

const activeAccountCount = computed(() => accounts.value.filter((acc) => acc.is_active).length);

const activeExposedCount = computed(() =>
  accounts.value.filter((acc) => acc.is_active && isAccountExposed(acc.id)).length,
);

const exposureSummaryBadge = computed<{ tone: "success" | "info" | "warning" | "neutral"; text: string }>(() => {
  if (accounts.value.length === 0) {
    return { tone: "neutral", text: "暂无账号" };
  }
  if (!settings.webdav_restrict_accounts) {
    return { tone: "success", text: `全部启用账号（${activeExposedCount.value}/${activeAccountCount.value}）` };
  }
  if (activeExposedCount.value === 0) {
    return { tone: "warning", text: "未对外展示任何账号" };
  }
  return { tone: "info", text: `已选 ${activeExposedCount.value}/${activeAccountCount.value} 个启用账号` };
});

const restrictAccountsModel = computed({
  get: () => settings.webdav_restrict_accounts,
  set: (restrict: boolean) => {
    if (restrict === settings.webdav_restrict_accounts) return;
    settings.webdav_restrict_accounts = restrict;
    settings.webdav_exposed_account_ids = restrict
      ? normalizeAccountIds(accounts.value.map((acc) => acc.id))
      : [];
  },
});

function isAccountExposed(accountId: number): boolean {
  if (!settings.webdav_restrict_accounts) return true;
  return settings.webdav_exposed_account_ids.includes(accountId);
}

function accountToggleValue(account: Account): boolean {
  if (!settings.webdav_restrict_accounts) return account.is_active;
  return isAccountExposed(account.id);
}

function setAccountExposed(accountId: number, exposed: boolean) {
  if (!settings.webdav_restrict_accounts) {
    if (exposed) return;
    settings.webdav_restrict_accounts = true;
    settings.webdav_exposed_account_ids = normalizeAccountIds(
      accounts.value.map((acc) => acc.id).filter((id) => id !== accountId),
    );
    return;
  }
  const next = exposed
    ? [...settings.webdav_exposed_account_ids, accountId]
    : settings.webdav_exposed_account_ids.filter((id) => id !== accountId);
  settings.webdav_exposed_account_ids = normalizeAccountIds(next);
}

function resetToExposeAll() {
  settings.webdav_restrict_accounts = false;
  settings.webdav_exposed_account_ids = [];
}

function accountDriverLabel(account: Account): string {
  return account.driver_card_name || account.driver_type;
}

function accountDisplayUrl(account: Account): string {
  return `${webdavServerUrl.value}/${account.name}`;
}

function accountCopyUrl(account: Account): string {
  return `${webdavServerUrl.value}/${encodeURIComponent(account.name)}`;
}

function applySettings(data: SystemConfig) {
  const restrict = Boolean(data.webdav_restrict_accounts);
  const exposedIds = restrict ? normalizeAccountIds(data.webdav_exposed_account_ids ?? []) : [];
  applyBaseline({
    webdav_enabled: data.webdav_enabled !== false,
    webdav_restrict_accounts: restrict,
    webdav_exposed_account_ids: exposedIds,
  });
}

async function loadSettings() {
  await runLoad(async () => {
    const configPromise = fetchSystemConfig();
    const accountsPromise =
      accountsStore.accounts.length === 0 ? accountsStore.loadAccounts() : Promise.resolve();
    const [config] = await Promise.all([configPromise, accountsPromise]);
    applySettings(config);
  }, "加载 WebDAV 设置失败");
  initialized = true;
}

async function copyWebdavUrl() {
  await copyTextToClipboard(webdavServerUrl.value, {
    successMessage: "已复制 WebDAV 地址",
    errorMessage: "复制失败，请手动选择地址复制",
  });
}

async function copyAccountUrl(account: Account) {
  await copyTextToClipboard(accountCopyUrl(account), {
    successMessage: account.is_active
      ? `已复制「${account.name}」的 WebDAV 地址`
      : `已复制「${account.name}」的 WebDAV 地址（账号当前未启用，启用后可访问）`,
    errorMessage: "复制失败，请手动选择地址复制",
  });
}

async function saveSettings(silent = false) {
  if (!isDirty.value) return;
  const restrict = settings.webdav_restrict_accounts;
  const exposedIds = restrict ? normalizeAccountIds(settings.webdav_exposed_account_ids) : [];
  await runSave(async () => {
    await updateWebDAVConfig({
      webdav_enabled: settings.webdav_enabled,
      webdav_restrict_accounts: restrict,
      webdav_exposed_account_ids: exposedIds,
    });
    applyBaseline({
      webdav_enabled: settings.webdav_enabled,
      webdav_restrict_accounts: restrict,
      webdav_exposed_account_ids: exposedIds,
    });
  }, { successMessage: "WebDAV 设置已保存", silent, rethrow: true });
}

function revert() {
  revertSettings();
  settings.webdav_exposed_account_ids = [...settings.webdav_exposed_account_ids];
}

onMounted(() => {
  void loadSettings();
});

onActivated(() => {
  if (!initialized) return;
  if (!isDirty.value) {
    void fetchSystemConfig()
      .then((config) => {
        if (!isDirty.value) applySettings(config);
      })
      .catch(() => {});
  }
  if (accountsStore.accounts.length === 0 && !accountsStore.loading) {
    void accountsStore.loadAccounts().catch(() => {});
  }
});

defineExpose({
  saveSettings,
  getDirty: () => isDirty.value,
  revert,
});
</script>

<template>
  <div class="webdav-settings">
    <SettingsCard title="服务开关" :accent="props.accent">
      <template v-if="!loading">
        <SettingsRow :show-changed-badge="true" :changed="isFieldChanged('webdav_enabled')">
          <template #info>
            <div class="settings-row__label">
              <span>启用 WebDAV 服务</span>
              <SettingsHelpTooltip title="WebDAV 服务开关说明">
                <p>开启后，外部客户端可以通过 WebDAV 地址访问 LitePan。</p>
                <p>关闭后，WebDAV 入口会直接拒绝访问，下面的传输设置也不会生效。</p>
                <p>访问地址为当前浏览器打开后台所用的「协议 + 主机 + 端口」后接 <code>/dav</code>，见下方「WebDAV 地址」。</p>
              </SettingsHelpTooltip>
            </div>
          </template>
          <template #control>
            <SettingsBoolSegment v-model="settings.webdav_enabled" label="启用 WebDAV 服务" />
          </template>
        </SettingsRow>
      </template>
    </SettingsCard>

    <SettingsCard title="连接信息" :accent="props.accent">
      <SettingsRow>
        <template #info>
          <div class="settings-row__label">
            <span>WebDAV 地址</span>
            <SettingsHelpTooltip title="WebDAV 地址说明">
              <p>Emby、Infuse 等客户端添加 WebDAV 源时使用此地址。</p>
              <p>用户名和密码与后台登录账号相同。</p>
            </SettingsHelpTooltip>
          </div>
        </template>
        <template #control>
          <InputActionField>
            <AppInput :model-value="webdavServerUrl" readonly />
            <template #action>
              <AppButton type="button" variant="secondary" @click="copyWebdavUrl">复制</AppButton>
            </template>
          </InputActionField>
        </template>
      </SettingsRow>
    </SettingsCard>

    <SettingsCard title="对外展示账号" :accent="props.accent">
      <template #head-aside>
        <div v-if="!loading" class="webdav-accounts-head">
          <AppBadge :tone="exposureSummaryBadge.tone">{{ exposureSummaryBadge.text }}</AppBadge>
        </div>
      </template>
      <template #head-actions>
        <AppButton
          v-if="!loading && settings.webdav_restrict_accounts"
          type="button"
          variant="secondary"
          size="sm"
          @click="resetToExposeAll"
        >
          默认展示全部启用账号
        </AppButton>
      </template>

      <template v-if="!loading">
        <SettingsRow :show-changed-badge="true" :changed="isExposureChanged">
          <template #info>
            <div class="settings-row__label">
              <span>账号展示范围</span>
              <SettingsHelpTooltip title="对外展示账号说明">
                <p>默认展示全部已启用账号；关闭任意账号将自动切换为「仅指定账号」。</p>
                <p>被隐藏的账号不会出现在 <code>/dav/</code> 目录列表中，直接访问其路径也会返回 404。</p>
                <p>也可以点击下方各账号的「复制地址」，在客户端中单独挂载某个账号。</p>
              </SettingsHelpTooltip>
            </div>
          </template>
          <template #control>
            <SettingsBoolSegment
              v-model="restrictAccountsModel"
              label="账号展示范围"
              on-label="仅指定账号"
              off-label="全部启用账号"
            />
          </template>
        </SettingsRow>

        <div v-if="accounts.length === 0" class="webdav-accounts-empty">
          暂无网盘账号，请先在账号管理中添加账号。
        </div>

        <div v-else class="webdav-accounts-list">
          <div
            v-for="acc in accounts"
            :key="acc.id"
            class="webdav-account-row"
            :class="{
              'webdav-account-row--inactive': !acc.is_active,
              'webdav-account-row--hidden': acc.is_active && !isAccountExposed(acc.id),
            }"
          >
            <div class="webdav-account-row__main">
              <span class="webdav-account-row__logo">
                <TaskAccountLogo :account="acc" />
              </span>
              <div class="webdav-account-row__info">
                <div class="webdav-account-row__title">
                  <span class="webdav-account-row__name">{{ acc.name }}</span>
                  <span class="webdav-account-row__driver">{{ accountDriverLabel(acc) }}</span>
                  <AppBadge v-if="!acc.is_active" tone="neutral">未启用</AppBadge>
                </div>
                <div class="webdav-account-row__url" :title="accountCopyUrl(acc)">
                  {{ accountDisplayUrl(acc) }}
                </div>
              </div>
            </div>

            <div class="webdav-account-row__actions">
              <AppButton type="button" variant="secondary" size="sm" @click="copyAccountUrl(acc)">
                复制地址
              </AppButton>
              <SettingsBoolSegment
                class="webdav-account-row__toggle"
                :model-value="accountToggleValue(acc)"
                :disabled="!acc.is_active && !settings.webdav_restrict_accounts"
                :label="`对外展示 ${acc.name}`"
                on-label="展示"
                off-label="隐藏"
                @update:model-value="setAccountExposed(acc.id, $event)"
              />
            </div>
          </div>
        </div>
      </template>
    </SettingsCard>
  </div>
</template>

<style scoped>
.webdav-accounts-head {
  display: flex;
  align-items: center;
  gap: 8px;
}

.webdav-accounts-empty {
  padding: 20px 0 22px;
  font-size: 13px;
  color: var(--text-muted);
}

.webdav-accounts-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 6px 0 18px;
}

.webdav-account-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  padding: 12px 14px;
  border: 1px solid var(--border-soft);
  border-radius: var(--radius-control);
  background: var(--surface-sunken);
  transition: border-color var(--transition), background-color var(--transition), opacity var(--transition);
}

.webdav-account-row:hover {
  border-color: var(--border);
  background: var(--surface-hover);
}

.webdav-account-row--inactive {
  opacity: 0.72;
}

.webdav-account-row--hidden .webdav-account-row__url {
  opacity: 0.7;
}

.webdav-account-row__main {
  display: flex;
  align-items: center;
  gap: 12px;
  min-width: 0;
  flex: 1 1 auto;
}

.webdav-account-row__logo {
  flex: 0 0 auto;
  width: 34px;
  height: 34px;
}

.webdav-account-row__info {
  min-width: 0;
  flex: 1 1 auto;
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.webdav-account-row__title {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  min-width: 0;
}

.webdav-account-row__name {
  font-size: 14px;
  font-weight: 600;
  color: var(--text);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.webdav-account-row__driver {
  font-size: 12px;
  color: var(--text-muted);
  padding: 1px 8px;
  border-radius: var(--radius-pill);
  background: var(--surface);
  border: 1px solid var(--border-soft);
}

.webdav-account-row__url {
  font-size: 12px;
  color: var(--text-muted);
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.webdav-account-row__actions {
  display: flex;
  align-items: center;
  gap: 10px;
  flex: 0 0 auto;
}

.webdav-account-row__toggle {
  --segment-btn-min: 56px;
}

.webdav-account-row__toggle :deep(.settings-segment__btn) {
  padding: 5px 12px;
  font-size: 12px;
}

@media (max-width: 768px) {
  .webdav-account-row {
    flex-direction: column;
    align-items: stretch;
    gap: 12px;
  }

  .webdav-account-row__actions {
    justify-content: flex-end;
    flex-wrap: wrap;
  }
}
</style>
