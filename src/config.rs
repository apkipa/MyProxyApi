use crate::rules::Rule;
use reqwest::header::HeaderValue;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub type ConfigResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub management: ManagementConfig,
    pub api_keys: Vec<String>,
    pub websocket: WebSocketConfig,
    pub responses: ResponsesConfig,
    pub session_affinity: SessionAffinityConfig,
    pub history_limit: usize,
    pub log_limit: usize,
    pub debug: DebugConfig,
    pub advanced_priority: AdvancedPriorityConfig,
    pub extractors: ExtractorSettings,
    pub rules: Vec<Rule>,
    pub providers: Vec<ProviderConfig>,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            management: ManagementConfig::default(),
            api_keys: Vec::new(),
            websocket: WebSocketConfig::default(),
            responses: ResponsesConfig::default(),
            session_affinity: SessionAffinityConfig::default(),
            history_limit: 1000,
            log_limit: 2000,
            debug: DebugConfig::default(),
            advanced_priority: AdvancedPriorityConfig::default(),
            extractors: ExtractorSettings::default(),
            rules: Vec::new(),
            providers: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AdvancedPriorityConfig {
    pub enabled: bool,
    pub formula: String,
}

impl Default for AdvancedPriorityConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            formula: "provider.priority + 1 / (extractor.result?.keyMultiplier || Infinity)"
                .to_owned(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct DebugConfig {
    pub capture_messages: bool,
    pub message_limit: usize,
    pub max_bytes_per_request: usize,
}

impl Default for DebugConfig {
    fn default() -> Self {
        Self {
            capture_messages: false,
            message_limit: 20,
            max_bytes_per_request: 32 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WebSocketConfig {
    pub managed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ResponsesConfig {
    pub retry_before_output: bool,
    #[serde(default = "default_true")]
    pub stream_error_marks_long_failure: bool,
}

impl Default for ResponsesConfig {
    fn default() -> Self {
        Self {
            retry_before_output: true,
            stream_error_marks_long_failure: true,
        }
    }
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        Self { managed: true }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub listen: String,
    pub web_dir: String,
    pub max_request_body_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:19258".to_owned(),
            web_dir: "web/dist".to_owned(),
            max_request_body_bytes: 16 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ManagementConfig {
    pub key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionAffinityConfig {
    pub ttl_seconds: u64,
}

impl Default for SessionAffinityConfig {
    fn default() -> Self {
        Self { ttl_seconds: 86400 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderConfig {
    pub id: String,
    #[serde(default)]
    pub name: String,
    pub base_url: String,
    pub api_key: String,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub websockets: bool,
    #[serde(default)]
    pub compaction_replay: bool,
    #[serde(default)]
    pub proxy_url: String,
    #[serde(default = "default_timeout")]
    pub timeout_seconds: u64,
    #[serde(default)]
    pub test_model: String,
    #[serde(default)]
    pub extractor: ProviderExtractorConfig,
    #[serde(default)]
    pub models: ProviderModels,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtractorTemplate {
    pub id: String,
    pub name: String,
    pub script: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ExtractorSettings {
    pub refresh_interval_seconds: u64,
    pub templates: Vec<ExtractorTemplate>,
}

impl Default for ExtractorSettings {
    fn default() -> Self {
        Self {
            refresh_interval_seconds: 300,
            templates: builtin_extractor_templates(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderExtractorConfig {
    pub enabled: bool,
    pub template_id: String,
    pub script: String,
    pub params: BTreeMap<String, String>,
    pub timeout_seconds: u64,
}

impl Default for ProviderExtractorConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            template_id: String::new(),
            script: String::new(),
            params: BTreeMap::new(),
            timeout_seconds: 10,
        }
    }
}

pub fn builtin_extractor_templates() -> Vec<ExtractorTemplate> {
    vec![
        ExtractorTemplate {
            id: "general-balance".to_owned(),
            name: "通用余额".to_owned(),
            script: r#"({
  request: {
    url: `${params.baseUrl}/user/balance`,
    method: "GET",
    headers: {
      "Authorization": `Bearer ${params.apiKey}`
    }
  },
  extractor(response, meta) {
    if (!meta.ok) {
      return { isValid: false, invalidMessage: `HTTP ${meta.status}` };
    }
    const balance = response.balance ?? response.data?.balance;
    return {
      isValid: response.is_active ?? true,
      balance: balance == null ? undefined : Number(balance),
      unit: response.unit ?? "USD"
    };
  }
})"#
            .to_owned(),
        },
        ExtractorTemplate {
            id: "new-api".to_owned(),
            name: "New API".to_owned(),
            script: r#"(() => {
  const baseUrl = params.baseUrl.replace(/\/v1\/?$/, "");
  const tokenId = String(params.tokenId ?? "").trim();
  const accessToken = String(params.accessToken ?? "").trim();
  const userId = String(params.userId ?? "").trim();
  if (!tokenId) throw new Error("缺少 New API Token ID");
  if (!accessToken) throw new Error("缺少 New API Access Token");
  if (!userId) throw new Error("缺少 New API User ID");

  const headers = {
    "Content-Type": "application/json",
    "Authorization": `Bearer ${accessToken}`,
    "New-Api-User": userId
  };

  return {
    requests: {
      account: {
        url: `${baseUrl}/api/user/self`,
        method: "GET",
        headers
      },
      token: {
        url: `${baseUrl}/api/token/${encodeURIComponent(tokenId)}`,
        method: "GET",
        headers
      },
      groups: {
        url: `${baseUrl}/api/user/self/groups`,
        method: "GET",
        headers
      }
    },
    extractor(responses, meta) {
      const accountResponse = responses.account;
      const tokenResponse = responses.token;
      const groupsResponse = responses.groups;

      function failure(label, response, requestMeta) {
        if (requestMeta?.ok && response?.success === true) return null;
        const message = response?.message ?? response?.error?.message ??
          `HTTP ${requestMeta?.status ?? "未知"}`;
        return `${label}：${message}`;
      }

      const error =
        failure("查询账户失败", accountResponse, meta.account) ??
        failure("查询 Key 失败", tokenResponse, meta.token) ??
        failure("查询分组倍率失败", groupsResponse, meta.groups);
      if (error) return { isValid: false, invalidMessage: error };

      const account = accountResponse?.data;
      const token = tokenResponse?.data;
      const groups = groupsResponse?.data ?? {};
      if (!account || !token) {
        return { isValid: false, invalidMessage: "New API 返回的数据不完整" };
      }

      const explicitKeyGroup = token.group.trim() || null;
      const keyGroup = explicitKeyGroup || account.group;
      const ratioValue = groups[keyGroup]?.ratio;
      const keyMultiplier = typeof ratioValue === "number" && Number.isFinite(ratioValue)
        ? ratioValue
        : undefined;
      const quota = Number(account.quota);
      const usedQuota = Number(account.used_quota);
      const hasQuota = Number.isFinite(quota);
      const hasUsedQuota = Number.isFinite(usedQuota);

      let groupText;
      if (keyGroup === "auto") {
        groupText = "Key 分组 auto，倍率动态";
      } else if (keyMultiplier !== undefined) {
        groupText = `Key 分组 ${keyGroup}`;
      } else if (explicitKeyGroup) {
        groupText = `Key 分组 ${keyGroup}，倍率未知`;
      } else {
        groupText = `Key 未指定分组，继承 ${keyGroup || "账户分组"}`;
      }

      return {
        isValid: true,
        planName: account.group || "默认套餐",
        remaining: hasQuota ? quota / 500000 : undefined,
        used: hasUsedQuota ? usedQuota / 500000 : undefined,
        total: hasQuota && hasUsedQuota ? (quota + usedQuota) / 500000 : undefined,
        keyMultiplier,
        unit: "USD",
        extra: groupText
      };
    }
  };
})()"#
                .to_owned(),
        },
        ExtractorTemplate {
            id: "sub2api".to_owned(),
            name: "Sub2API".to_owned(),
            script: r#"(() => {
  const rawBaseUrl = params.baseUrl.replace(/\/+$/, "");
  const baseUrl = /\/v1$/.test(rawBaseUrl) ? rawBaseUrl : `${rawBaseUrl}/v1`;
  const headers = { "Authorization": `Bearer ${params.apiKey}` };

  return {
    requests: {
      usage: {
        url: `${baseUrl}/usage`,
        method: "GET",
        headers
      },
      billing: {
        url: `${baseUrl}/sub2api/billing`,
        method: "GET",
        headers,
        optional: true
      }
    },
    extractor(responses, meta) {
      const usage = responses.usage;
      const billing = responses.billing;
      if (!meta.usage?.ok) {
        return {
          isValid: false,
          invalidMessage: usage?.error?.message ?? usage?.message ??
            `HTTP ${meta.usage?.status ?? "未知"}`
        };
      }

      const quota = usage?.quota ?? {};
      const remaining = usage?.remaining ?? quota.remaining ?? usage?.balance;
      const used = quota.used;
      const total = quota.limit;
      const keyMultiplier = meta.billing?.ok &&
        billing?.object === "sub2api.key_billing" &&
        Number.isFinite(billing.effective_rate_multiplier)
          ? billing.effective_rate_multiplier
          : undefined;

      return {
        isValid: usage?.isValid ?? true,
        invalidMessage: usage?.invalidMessage,
        planName: usage?.planName ??
          (usage?.mode === "quota_limited" ? "Key 配额" : "钱包余额"),
        remaining: Number.isFinite(remaining) ? remaining : undefined,
        used: Number.isFinite(used) ? used : undefined,
        total: Number.isFinite(total) ? total : undefined,
        keyMultiplier,
        unit: usage?.unit ?? quota.unit ?? "USD"
      };
    }
  };
})()"#
                .to_owned(),
        },
    ]
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderModels {
    pub mappings: Vec<ModelMapping>,
    pub excluded: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelMapping {
    pub from: String,
    pub to: String,
}

fn default_true() -> bool {
    true
}

fn default_timeout() -> u64 {
    300
}

impl ProviderConfig {
    pub fn display_name(&self) -> &str {
        if !self.name.trim().is_empty() {
            &self.name
        } else if !self.base_url.trim().is_empty() {
            &self.base_url
        } else {
            &self.id
        }
    }

    pub fn responses_url(&self) -> Result<reqwest::Url, String> {
        append_endpoint(&self.base_url, "responses")
    }

    pub fn alpha_search_url(&self) -> Result<reqwest::Url, String> {
        append_endpoint(&self.base_url, "alpha/search")
    }

    pub fn models_url(&self) -> Result<reqwest::Url, String> {
        append_endpoint(&self.base_url, "models")
    }
}

fn append_endpoint(base_url: &str, endpoint: &str) -> Result<reqwest::Url, String> {
    let mut url = reqwest::Url::parse(base_url.trim()).map_err(|error| error.to_string())?;
    let path = url.path().trim_end_matches('/');
    if !path.ends_with(&format!("/{endpoint}")) {
        url.set_path(&format!("{path}/{endpoint}"));
    }
    Ok(url)
}

impl AppConfig {
    pub fn repair_rule_value_shapes(&mut self) -> bool {
        let mut repaired = false;
        for rule in &mut self.rules {
            repaired |= rule.repair_value_shapes();
        }
        repaired
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.server.listen.trim().is_empty() {
            return Err("server.listen 不能为空".to_owned());
        }
        if self.server.web_dir.trim().is_empty() {
            return Err("server.web_dir 不能为空".to_owned());
        }
        if self.server.max_request_body_bytes == 0 {
            return Err("server.max_request_body_bytes 必须大于 0".to_owned());
        }
        if self.session_affinity.ttl_seconds == 0 {
            return Err("session_affinity.ttl_seconds 必须大于 0".to_owned());
        }
        if self.history_limit > 100_000 {
            return Err("history_limit 不能超过 100000".to_owned());
        }
        if self.log_limit > 100_000 {
            return Err("log_limit 不能超过 100000".to_owned());
        }
        if self.debug.capture_messages && self.debug.message_limit == 0 {
            return Err("启用调试消息捕获时 message_limit 必须大于 0".to_owned());
        }
        if self.debug.message_limit > 10_000 {
            return Err("debug.message_limit 不能超过 10000".to_owned());
        }
        if self.debug.max_bytes_per_request == 0
            || self.debug.max_bytes_per_request > 256 * 1024 * 1024
        {
            return Err("debug.max_bytes_per_request 必须在 1 到 268435456 之间".to_owned());
        }
        if self.advanced_priority.enabled {
            crate::priority::validate_formula(&self.advanced_priority.formula)?;
        }

        let mut rule_names = HashSet::new();
        for rule in &self.rules {
            rule.validate()?;
            if !rule_names.insert(rule.name.trim().to_owned()) {
                return Err(format!("规则 name {:?} 重复", rule.name));
            }
        }

        if self.extractors.refresh_interval_seconds != 0
            && !(15..=86_400).contains(&self.extractors.refresh_interval_seconds)
        {
            return Err(
                "extractors.refresh_interval_seconds 必须为 0 或 15 到 86400 秒".to_owned(),
            );
        }
        let mut template_ids = HashSet::new();
        for template in &self.extractors.templates {
            if template.id.trim().is_empty()
                || !template
                    .id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
            {
                return Err(format!("提取器模板 id {:?} 无效", template.id));
            }
            if !template_ids.insert(template.id.clone()) {
                return Err(format!("提取器模板 id {:?} 重复", template.id));
            }
            if template.name.trim().is_empty() {
                return Err(format!("提取器模板 {} 的名称不能为空", template.id));
            }
            crate::extractor::validate_script(&template.script)
                .map_err(|error| format!("提取器模板 {} 无效: {error}", template.name))?;
        }

        let mut keys = HashSet::new();
        for key in &self.api_keys {
            if key.trim().is_empty() {
                return Err("api_keys 不能包含空值".to_owned());
            }
            if !keys.insert(key) {
                return Err("api_keys 不能包含重复值".to_owned());
            }
        }

        let mut ids = HashSet::new();
        for provider in &self.providers {
            validate_provider(provider, &self.extractors.templates)?;
            if !ids.insert(provider.id.clone()) {
                return Err(format!("提供商 id {:?} 重复", provider.id));
            }
        }
        Ok(())
    }
}

fn validate_provider(
    provider: &ProviderConfig,
    extractor_templates: &[ExtractorTemplate],
) -> Result<(), String> {
    if provider.id.is_empty()
        || !provider
            .id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(format!(
            "提供商 id {:?} 无效，只允许字母、数字、- 和 _",
            provider.id
        ));
    }
    if provider.api_key.trim().is_empty() {
        return Err(format!("提供商 {} 的 api_key 不能为空", provider.id));
    }
    HeaderValue::from_str(&format!("Bearer {}", provider.api_key.trim()))
        .map_err(|_| format!("提供商 {} 的 api_key 不能作为 HTTP Header", provider.id))?;
    let url = reqwest::Url::parse(provider.base_url.trim())
        .map_err(|error| format!("提供商 {} 的 base_url 无效: {error}", provider.id))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "提供商 {} 的 base_url 只支持 http/https",
            provider.id
        ));
    }
    if provider.timeout_seconds == 0 {
        return Err(format!(
            "提供商 {} 的 timeout_seconds 必须大于 0",
            provider.id
        ));
    }
    validate_proxy_url(&provider.id, &provider.proxy_url)?;

    if provider.extractor.timeout_seconds == 0 || provider.extractor.timeout_seconds > 300 {
        return Err(format!(
            "提供商 {} 的提取器 timeout_seconds 必须在 1 到 300 之间",
            provider.id
        ));
    }
    for name in provider.extractor.params.keys() {
        if !crate::extractor::valid_parameter_name(name) {
            return Err(format!(
                "提供商 {} 的提取器参数名 {:?} 无效",
                provider.id, name
            ));
        }
    }
    if provider.extractor.enabled {
        let script = if provider.extractor.template_id.trim().is_empty() {
            &provider.extractor.script
        } else {
            extractor_templates
                .iter()
                .find(|template| template.id == provider.extractor.template_id)
                .map(|template| &template.script)
                .ok_or_else(|| {
                    format!(
                        "提供商 {} 引用了不存在的提取器模板 {}",
                        provider.id, provider.extractor.template_id
                    )
                })?
        };
        crate::extractor::validate_script(script)
            .map_err(|error| format!("提供商 {} 的提取器无效: {error}", provider.id))?;
    }

    let mut aliases = HashSet::new();
    for mapping in &provider.models.mappings {
        if mapping.from.trim().is_empty() || mapping.to.trim().is_empty() {
            return Err(format!("提供商 {} 的模型映射不能为空", provider.id));
        }
        if !aliases.insert(mapping.from.trim().to_ascii_lowercase()) {
            return Err(format!(
                "提供商 {} 的模型映射 from {:?} 重复",
                provider.id, mapping.from
            ));
        }
    }
    if provider
        .models
        .excluded
        .iter()
        .any(|pattern| pattern.trim().is_empty())
    {
        return Err(format!("提供商 {} 的模型黑名单不能包含空值", provider.id));
    }
    Ok(())
}

fn validate_proxy_url(provider_id: &str, raw: &str) -> Result<(), String> {
    let raw = raw.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("direct") || raw.eq_ignore_ascii_case("none") {
        return Ok(());
    }
    let url = reqwest::Url::parse(raw)
        .map_err(|error| format!("提供商 {provider_id} 的 proxy_url 无效: {error}"))?;
    if !matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h") {
        return Err(format!(
            "提供商 {provider_id} 的 proxy_url 只支持 http/https/socks5/socks5h"
        ));
    }
    Ok(())
}

pub fn load_or_create(path: &Path) -> ConfigResult<AppConfig> {
    if !path.exists() {
        let config = AppConfig::default();
        save_atomic(path, &config)?;
        return Ok(config);
    }
    let content = fs::read_to_string(path)?;
    let mut config: AppConfig = serde_yaml::from_str(&content)?;
    let repaired = config.repair_rule_value_shapes();
    config.validate().map_err(config_error)?;
    if repaired {
        save_atomic(path, &config)?;
    }
    Ok(config)
}

pub fn save_atomic(path: &Path, config: &AppConfig) -> ConfigResult<()> {
    config.validate().map_err(config_error)?;
    let yaml = serde_yaml::to_string(config)?;
    save_raw_atomic(path, &yaml)
}

pub fn save_raw_atomic(path: &Path, content: &str) -> ConfigResult<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    // TODO(durability): 相对路径（如默认的 config.yml）这里没有父目录，当前跳过目录
    // fsync；后续可将其规范化为当前目录，以完整覆盖断电后的 rename 持久性。
    if let Some(parent) = parent {
        fs::create_dir_all(parent)?;
    }
    let temp_path = config_temp_path(path);
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut temp_guard = TempPathGuard::new(temp_path.clone());
    let mut file = options.open(&temp_path)?;
    temp_guard.arm();
    file.write_all(content.as_bytes())?;
    // `write_all` can succeed before delayed allocation reaches disk.  Sync the complete
    // replacement while the old config still exists, so ENOSPC never replaces it with a
    // partially persisted file.
    file.sync_all()?;
    drop(file);
    fs::rename(&temp_path, path)?;
    temp_guard.disarm();
    if let Err(error) = sync_parent_directory(parent) {
        // The rename has already committed, so returning an error here would make callers keep
        // stale in-memory settings while the on-disk config is new.  The replacement file itself
        // was synced before rename; this warning is about surviving an immediate power loss.
        tracing::warn!(
            path = %path.display(),
            %error,
            "config replacement committed but parent directory sync failed; durability is uncertain"
        );
    }
    Ok(())
}

fn sync_parent_directory(parent: Option<&Path>) -> ConfigResult<()> {
    #[cfg(unix)]
    if let Some(parent) = parent {
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

struct TempPathGuard {
    path: PathBuf,
    armed: bool,
}

impl TempPathGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: false }
    }

    fn arm(&mut self) {
        self.armed = true;
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempPathGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn config_temp_path(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("config.yml");
    path.with_file_name(format!(".{file_name}.{}.tmp", Uuid::new_v4()))
}

fn config_error(message: String) -> Box<dyn Error + Send + Sync> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message,
    ))
}
