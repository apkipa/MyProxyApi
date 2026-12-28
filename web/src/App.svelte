<script>
  // TODO(web-upgrade):
  // - Migrate Svelte 4 compatibility syntax (`export let` / `$:` / `on:*`) to Svelte 5 runes (`$state` / `$derived` / `$props`).
  // - Split `App.svelte` by tab (`Providers`, `Rules`, `Requests`, `Logs`, `Settings`) and extract shared API/format helpers if the UI grows further.
  import { onMount } from 'svelte'
  import { Activity, ArrowDown, ArrowRight, ArrowUp, Bug, Check, ChevronDown, CircleQuestionMark, Copy, Download, FileDown, LoaderCircle, Pencil, Plus, RefreshCw, RotateCcw, Upload, X } from '@lucide/svelte'
  import { Toaster, toast } from 'svelte-sonner'
  import ConditionEditor from './ConditionEditor.svelte'
  import EditableCombobox from './EditableCombobox.svelte'
  import ExtractorEditor from './ExtractorEditor.svelte'
  import ModelDiscoveryPanel from './ModelDiscoveryPanel.svelte'
  import RecentStatusBar from './RecentStatusBar.svelte'
  import SecretInput from './SecretInput.svelte'

  const RUNTIME_REFRESH_INTERVAL_MS = 15_000
  const IN_FLIGHT_REFRESH_INTERVAL_MS = 2_500
  const HISTORY_PAGE_SIZE = 100
  const LOG_PAGE_SIZE = 200
  const DEFAULT_PRIORITY_FORMULA = 'provider.priority + 1 / (extractor.result?.keyMultiplier || Infinity)'

  const emptyConfig = () => ({ extractors: { refresh_interval_seconds: 300, templates: [] }, rules: [], providers: [] })
  const emptyStats = () => ({ gateway: {}, providers: [] })
  const defaultSettings = () => ({
    config_path: '',
    server: { listen: '127.0.0.1:19258', web_dir: 'web/dist', max_request_body_bytes: 16777216 },
    management_enabled: true,
    management_key_set: true,
    management_key: '',
    api_keys: [],
    websocket: { managed: true },
    responses: { retry_before_output: true, stream_error_marks_long_failure: true },
    session_affinity: { ttl_seconds: 86400 },
    history_limit: 1000,
    log_limit: 2000,
    debug: { capture_messages: false, message_limit: 20, max_bytes_per_request: 33554432 },
    advanced_priority: { enabled: false, formula: DEFAULT_PRIORITY_FORMULA },
    extractors: { refresh_interval_seconds: 300, templates: [] },
    extractor_builtins: []
  })

  function normalizeSettings(next) {
    return {
      ...defaultSettings(),
      ...next,
      websocket: { managed: next.websocket?.managed ?? true },
      responses: {
        retry_before_output: next.responses?.retry_before_output ?? true,
        stream_error_marks_long_failure: next.responses?.stream_error_marks_long_failure ?? true
      },
      debug: {
        capture_messages: next.debug?.capture_messages ?? false,
        message_limit: next.debug?.message_limit ?? 20,
        max_bytes_per_request: next.debug?.max_bytes_per_request ?? 33554432
      },
      advanced_priority: {
        enabled: next.advanced_priority?.enabled ?? false,
        formula: next.advanced_priority?.formula || DEFAULT_PRIORITY_FORMULA
      },
      extractors: next.extractors || { refresh_interval_seconds: 300, templates: [] },
      extractor_builtins: next.extractor_builtins || [],
      management_key: '',
      api_keys: (next.api_keys || []).map((entry) => ({ value: entry.value || '' }))
    }
  }

  const emptyProvider = () => ({
    id: '',
    name: '',
    base_url: '',
    api_key: '',
    api_key_set: false,
    priority: 0,
    enabled: true,
    websockets: true,
    compaction_replay: false,
    proxy_url: '',
    timeout_seconds: 300,
    test_model: '',
    extractor: { enabled: false, template_id: '', script: '', params: {}, timeout_seconds: 10 },
    models: { mappings: [], excluded: [] }
  })

  let managementKey = ''
  let authenticated = false
  let loading = false
  let activeTab = 'providers'
  let config = emptyConfig()
  let stats = emptyStats()
  let history = []
  let historyPage = 1
  let historyLoaded = false
  let logs = []
  let logPage = 1
  let logsLoaded = false
  let settings = defaultSettings()
  let settingsMode = 'structured'
  let rawConfig = ''
  let rawConfigLoaded = false
  let rawConfigLoading = false
  let drawerOpen = false
  let editingIndex = -1
  let draft = emptyProvider()
  let excludedText = ''
  let pulledModels = []
  let modelsLoaded = false
  let modelDiscoveryOpen = false
  let modelLoading = false
  let testModelLoading = false
  let extractorTestLoading = false
  let extractorTestDebug = null
  let loadingExtractorDebugProvider = ''
  let refreshingProvider = ''
  let refreshingProviders = false
  let refreshingModelCatalog = false
  let copyingProvider = ''
  let exportingProvider = ''
  let providerImportInput
  let providerJsonModalOpen = false
  let providerJsonMode = 'import'
  let providerJsonText = ''
  let providerJsonFilename = 'provider.json'
  let providerJsonDragging = false
  let providerSort = 'effective_priority'
  let advancedPriorityHelpOpen = false
  let extractorTemplateModalOpen = false
  let extractorTemplateSource = '__blank__'
  let logSearch = ''
  let prevLogSearch = ''
  let pollTimer
  let inFlightPollTimer
  let lastRuntimeRefreshAt = 0
  let historyCursor = 0
  let logCursor = 0
  let refreshRuntimePromise = null
  let activeRefreshScope = { history: false, logs: false }
  let expandedRequestId = null
  let loadingDebugRequestId = null
  let debugCaptureModalOpen = false
  let debugCapture = null
  let inFlightModalOpen = false
  let inFlightRequests = []
  let loadingInFlight = false
  let refreshingInFlight = false
  let cancellingRequestId = null
  let ruleTemplate = 'transient'
  let debugMessageIndex = 0

  $: statsById = Object.fromEntries((stats.providers || []).map((provider) => [provider.id, provider]))
  $: displayedProviders = config.providers
    .map((provider, index) => ({ provider, index }))
    .sort((a, b) => compareProviders(a, b, providerSort, statsById))
  $: providerNameById = Object.fromEntries(config.providers.map((provider) => [provider.id, providerLabel(provider)]))
  $: existingModelNames = new Set(draft.models?.mappings?.map((mapping) => mapping.from).filter(Boolean) || [])
  $: upstreamModelOptions = [...new Set([
    ...pulledModels,
    ...(draft.models?.mappings || []).map((mapping) => mapping.to?.trim()).filter(Boolean)
  ])].sort()
  $: logSearchNeedle = logSearch.trim().toLowerCase()
  $: if (logSearch !== prevLogSearch) { prevLogSearch = logSearch; logPage = 1 }
  $: filteredLogs = logSearchNeedle
    ? logs.filter((entry) => `${entry.level} ${entry.target} ${entry.message} ${entry.fields}`.toLowerCase().includes(logSearchNeedle))
    : logs
  $: logPageCount = Math.max(1, Math.ceil(filteredLogs.length / LOG_PAGE_SIZE))
  $: if (logPage > logPageCount) logPage = logPageCount
  $: visibleLogs = filteredLogs.slice((logPage - 1) * LOG_PAGE_SIZE, logPage * LOG_PAGE_SIZE)
  $: selectedDebugMessage = debugCapture?.messages?.[debugMessageIndex] || null
  $: historyPageCount = Math.max(1, Math.ceil(history.length / HISTORY_PAGE_SIZE))
  $: if (historyPage > historyPageCount) historyPage = historyPageCount
  $: visibleHistory = history.slice((historyPage - 1) * HISTORY_PAGE_SIZE, historyPage * HISTORY_PAGE_SIZE)

  onMount(() => {
    managementKey = sessionStorage.getItem('myproxy_management_key') || ''
    document.addEventListener('visibilitychange', handleVisibilityChange)
    window.addEventListener('pageshow', handlePageActivation)
    window.addEventListener('focus', handlePageActivation)
    if (managementKey) login()
    return () => {
      clearTimeout(pollTimer)
      clearTimeout(inFlightPollTimer)
      document.removeEventListener('visibilitychange', handleVisibilityChange)
      window.removeEventListener('pageshow', handlePageActivation)
      window.removeEventListener('focus', handlePageActivation)
    }
  })

  function handleWindowKeydown(event) {
    if (event.key !== 'Escape' || event.defaultPrevented) return
    if (debugCaptureModalOpen) debugCaptureModalOpen = false
    else if (advancedPriorityHelpOpen) advancedPriorityHelpOpen = false
    else if (extractorTemplateModalOpen) extractorTemplateModalOpen = false
    else if (providerJsonModalOpen) providerJsonModalOpen = false
    else if (inFlightModalOpen) closeInFlightModal()
    else if (drawerOpen) drawerOpen = false
    else return
    event.preventDefault()
  }

  async function api(path, options = {}) {
    const response = await fetch(path, {
      ...options,
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${managementKey}`,
        ...(options.headers || {})
      }
    })
    const text = await response.text()
    let data = null
    try { data = text ? JSON.parse(text) : null } catch { data = text }
    if (!response.ok) {
      const error = new Error(data?.error?.message || data?.error || `HTTP ${response.status}`)
      error.status = response.status
      throw error
    }
    return data
  }

  async function login() {
    loading = true
    try {
      await api('/api/admin/login', { method: 'POST' })
      sessionStorage.setItem('myproxy_management_key', managementKey)
      authenticated = true
      await loadAll()
    } catch (error) {
      authenticated = false
      toast.error(error.message)
    } finally {
      loading = false
    }
  }

  function logout() {
    sessionStorage.removeItem('myproxy_management_key')
    clearTimeout(pollTimer)
    clearTimeout(inFlightPollTimer)
    pollTimer = undefined
    inFlightPollTimer = undefined
    lastRuntimeRefreshAt = 0
    authenticated = false
    managementKey = ''
    activeTab = 'providers'
    config = emptyConfig()
    settings = defaultSettings()
    stats = emptyStats()
    history = []
    historyPage = 1
    historyCursor = 0
    historyLoaded = false
    logs = []
    logPage = 1
    logCursor = 0
    logsLoaded = false
    logSearch = ''
    prevLogSearch = ''
    rawConfig = ''
    rawConfigLoaded = false
    draft = emptyProvider()
    excludedText = ''
    pulledModels = []
    modelsLoaded = false
    drawerOpen = false
    providerJsonModalOpen = false
    inFlightModalOpen = false
    inFlightRequests = []
    debugCaptureModalOpen = false
    debugCapture = null
    extractorTestDebug = null
    advancedPriorityHelpOpen = false
    extractorTemplateModalOpen = false
    expandedRequestId = null
  }

  function selectTab(tab) {
    activeTab = tab
    if (tab === 'requests') refreshRuntime({ includeHistory: true })
    else if (tab === 'logs') refreshRuntime({ includeLogs: true })
  }

  async function loadAll() {
    const [nextConfig, nextSettings, nextStats] = await Promise.all([
      api('/api/config'),
      api('/api/settings'),
      api('/api/stats')
    ])
    config = {
      ...nextConfig,
      extractors: nextConfig.extractors || { refresh_interval_seconds: 300, templates: [] },
      providers: nextConfig.providers.map(normalizeProviderView)
    }
    settings = normalizeSettings(nextSettings)
    stats = nextStats
    history = []
    logs = []
    historyCursor = 0
    logCursor = 0
    historyLoaded = false
    logsLoaded = false
    lastRuntimeRefreshAt = Date.now()
    if (activeTab === 'requests' || activeTab === 'logs') {
      await refreshRuntime({ includeHistory: activeTab === 'requests', includeLogs: activeTab === 'logs' })
    } else {
      scheduleRuntimeRefresh()
    }
  }

  function scheduleRuntimeRefresh(delay = RUNTIME_REFRESH_INTERVAL_MS) {
    clearTimeout(pollTimer)
    if (!authenticated || document.visibilityState === 'hidden') return
    pollTimer = setTimeout(() => refreshRuntime(), Math.max(0, delay))
  }

  function scheduleInFlightRefresh(delay = IN_FLIGHT_REFRESH_INTERVAL_MS) {
    clearTimeout(inFlightPollTimer)
    if (!authenticated || !inFlightModalOpen || document.visibilityState === 'hidden') return
    inFlightPollTimer = setTimeout(refreshInFlight, Math.max(0, delay))
  }

  async function refreshInFlight() {
    if (!authenticated || !inFlightModalOpen || refreshingInFlight) return
    refreshingInFlight = true
    try {
      const next = await api('/api/in-flight')
      if (!authenticated || !inFlightModalOpen) return
      inFlightRequests = next
    } catch (error) {
      if (error.status === 401) {
        logout()
        return
      }
    } finally {
      refreshingInFlight = false
      scheduleInFlightRefresh()
    }
  }

  function handleVisibilityChange() {
    clearTimeout(pollTimer)
    clearTimeout(inFlightPollTimer)
    if (!authenticated || document.visibilityState === 'hidden') return
    refreshRuntimeIfDue()
    if (inFlightModalOpen) refreshInFlight()
  }

  function handlePageActivation() {
    if (!authenticated || document.visibilityState === 'hidden') return
    clearTimeout(pollTimer)
    refreshRuntimeIfDue()
    if (inFlightModalOpen) scheduleInFlightRefresh(0)
  }

  function refreshRuntimeIfDue() {
    const elapsed = Date.now() - lastRuntimeRefreshAt
    if (!lastRuntimeRefreshAt || elapsed >= RUNTIME_REFRESH_INTERVAL_MS) refreshRuntime()
    else scheduleRuntimeRefresh(RUNTIME_REFRESH_INTERVAL_MS - elapsed)
  }

  function refreshRuntime({ includeHistory = activeTab === 'requests', includeLogs = activeTab === 'logs' } = {}) {
    if (!authenticated) return Promise.resolve()
    if (refreshRuntimePromise) {
      const needsFollowUp = (includeHistory && !activeRefreshScope.history) || (includeLogs && !activeRefreshScope.logs)
      return needsFollowUp
        ? refreshRuntimePromise.then(() => refreshRuntime({ includeHistory, includeLogs }))
        : refreshRuntimePromise
    }
    activeRefreshScope = { history: includeHistory, logs: includeLogs }
    refreshRuntimePromise = (async () => {
      try {
        const [nextStats, historyDelta, logDelta] = await Promise.all([
          api('/api/stats'),
          includeHistory ? api(`/api/history/incremental?after_cursor=${historyCursor}`) : Promise.resolve(null),
          includeLogs ? api(`/api/logs/incremental?after_cursor=${logCursor}`) : Promise.resolve(null)
        ])
        if (!authenticated) return
        stats = nextStats
        if (historyDelta) {
          const debugCaptureIds = new Set(historyDelta.debug_capture_ids)
          const hasDelta = historyDelta.reset || historyDelta.items.length > 0 || !historyLoaded
          const debugChanged = !hasDelta && history.some((record) => Boolean(record.debug_capture_available) !== debugCaptureIds.has(record.id))
          if (hasDelta || debugChanged) {
            const historyDeltaIds = new Set(historyDelta.items.map((record) => record.id))
            const nextHistory = historyDelta.reset
              ? historyDelta.items
              : [...historyDelta.items, ...history.filter((record) => !historyDeltaIds.has(record.id))]
            history = nextHistory
              .slice(0, settings.history_limit)
              .map((record) => ({
                ...record,
                debug_capture_available: debugCaptureIds.has(record.id)
              }))
          }
          historyCursor = historyDelta.latest_cursor
          historyLoaded = true
        }
        if (logDelta) {
          if (logDelta.reset || logDelta.items.length > 0 || !logsLoaded) {
            const logDeltaIds = new Set(logDelta.items.map((entry) => entry.cursor))
            const nextLogs = logDelta.reset
              ? logDelta.items
              : [...logDelta.items, ...logs.filter((entry) => !logDeltaIds.has(entry.cursor))]
            logs = nextLogs.slice(0, settings.log_limit)
          }
          logCursor = logDelta.latest_cursor
          logsLoaded = true
        }
        lastRuntimeRefreshAt = Date.now()
      } catch (error) {
        if (error.status === 401) logout()
      } finally {
        refreshRuntimePromise = null
        activeRefreshScope = { history: false, logs: false }
        scheduleRuntimeRefresh()
      }
    })()
    return refreshRuntimePromise
  }

  function openAdd() {
    editingIndex = -1
    draft = emptyProvider()
    excludedText = ''
    pulledModels = []
    modelsLoaded = false
    modelDiscoveryOpen = false
    testModelLoading = false
    extractorTestLoading = false
    extractorTestDebug = null
    drawerOpen = true
  }

  function importProvider() {
    providerJsonMode = 'import'
    providerJsonText = ''
    providerJsonFilename = 'provider.json'
    providerJsonDragging = false
    providerJsonModalOpen = true
  }

  function chooseProviderJsonFile() {
    providerImportInput?.click()
  }

  async function loadProviderJsonFile(file) {
    if (!file) return
    providerJsonText = await file.text()
    providerJsonFilename = file.name || 'provider.json'
  }

  async function importProviderJson(event) {
    const file = event.currentTarget.files?.[0]
    event.currentTarget.value = ''
    try {
      await loadProviderJsonFile(file)
    } catch (error) {
      toast.error(`读取文件失败：${error.message}`)
    }
  }

  async function dropProviderJson(event) {
    providerJsonDragging = false
    const file = event.dataTransfer?.files?.[0]
    try {
      await loadProviderJsonFile(file)
    } catch (error) {
      toast.error(`读取文件失败：${error.message}`)
    }
  }

  function applyProviderJsonImport() {
    try {
      const parsed = JSON.parse(providerJsonText)
      const source = parsed?.provider && typeof parsed.provider === 'object' ? parsed.provider : parsed
      if (!source || typeof source !== 'object' || Array.isArray(source)) throw new Error('JSON 根节点必须是提供商对象')
      const mappings = Array.isArray(source.models?.mappings)
        ? source.models.mappings
            .filter((mapping) => mapping && typeof mapping === 'object')
            .map((mapping) => ({ from: String(mapping.from || ''), to: String(mapping.to || '') }))
        : []
      const excluded = Array.isArray(source.models?.excluded)
        ? source.models.excluded.map((value) => String(value)).filter(Boolean)
        : []
      editingIndex = -1
      draft = {
        ...emptyProvider(),
        name: typeof source.name === 'string' ? source.name : '',
        base_url: typeof source.base_url === 'string' ? source.base_url : '',
        api_key: typeof source.api_key === 'string' ? source.api_key : '',
        priority: Number.isFinite(Number(source.priority)) ? Number(source.priority) : 0,
        enabled: source.enabled ?? true,
        websockets: source.websockets ?? true,
        compaction_replay: source.compaction_replay ?? false,
        proxy_url: typeof source.proxy_url === 'string' ? source.proxy_url : '',
        timeout_seconds: Number.isFinite(Number(source.timeout_seconds)) ? Number(source.timeout_seconds) : 300,
        test_model: typeof source.test_model === 'string' ? source.test_model : '',
        extractor: normalizeExtractor(source.extractor),
        models: { mappings, excluded }
      }
      excludedText = excluded.join('\n')
      pulledModels = []
      modelsLoaded = false
      modelDiscoveryOpen = false
      testModelLoading = false
      extractorTestLoading = false
      extractorTestDebug = null
      providerJsonModalOpen = false
      drawerOpen = true
    } catch (error) {
      toast.error(`导入失败：${error.message}`)
    }
  }

  function openEdit(index) {
    editingIndex = index
    draft = structuredClone(config.providers[index])
    draft.api_key = ''
    draft.models ||= { mappings: [], excluded: [] }
    draft.extractor = normalizeExtractor(draft.extractor)
    draft.models.mappings ||= []
    draft.models.excluded ||= []
    excludedText = draft.models.excluded.join('\n')
    pulledModels = []
    modelsLoaded = false
    modelDiscoveryOpen = false
    testModelLoading = false
    extractorTestLoading = false
    extractorTestDebug = null
    drawerOpen = true
  }

  async function saveDrawer() {
    const candidate = structuredClone(draft)
    candidate.models.excluded = excludedText.split('\n').map((value) => value.trim()).filter(Boolean)
    const nextProviders = [...config.providers]
    if (editingIndex < 0) nextProviders.push(candidate)
    else nextProviders[editingIndex] = candidate
    try {
      await saveConfig('提供商已保存', { providers: nextProviders })
      drawerOpen = false
    } catch {}
  }

  async function saveConfig(message = '配置已保存', overrides = {}) {
    const nextProviders = overrides.providers ?? config.providers
    try {
      const next = await api('/api/config', {
        method: 'PUT',
        body: JSON.stringify({
          extractors: overrides.extractors ?? config.extractors,
          rules: overrides.rules ?? config.rules,
          providers: nextProviders.map((provider) => ({
            ...provider,
            api_key: provider.api_key || undefined,
            api_key_set: undefined
          }))
        })
      })
      config = {
        ...next,
        providers: next.providers.map(normalizeProviderView)
      }
      toast.success(message)
      await refreshRuntime()
    } catch (error) {
      if (error.status === 401) logout()
      toast.error(error.message)
      throw error
    }
  }

  async function toggleProvider(index) {
    const nextEnabled = !config.providers[index].enabled
    const nextProviders = config.providers.map((provider, itemIndex) =>
      itemIndex === index ? { ...provider, enabled: nextEnabled } : provider
    )
    try { await saveConfig(nextEnabled ? '提供商已启用' : '提供商已禁用', { providers: nextProviders }) } catch {}
  }

  async function removeProvider() {
    if (!confirm(`删除提供商 ${providerLabel(draft)}？`)) return
    const nextProviders = config.providers.filter((_, itemIndex) => itemIndex !== editingIndex)
    try {
      await saveConfig('提供商已删除', { providers: nextProviders })
      drawerOpen = false
    } catch {}
  }

  async function recover(id) {
    try {
      await api(`/api/providers/${encodeURIComponent(id)}/recover`, { method: 'POST' })
      toast.success('长失败状态已清除')
      await refreshRuntime()
    } catch (error) { toast.error(error.message) }
  }

  async function refreshProvider(provider) {
    refreshingProvider = provider.id
    try {
      const result = await api(`/api/providers/${encodeURIComponent(provider.id)}/refresh`, { method: 'POST' })
      stats = await api('/api/stats')
      if (result.enabled && !result.ok) toast.error(`${providerLabel(provider)} 提取失败：${result.error}`)
      else toast.success(`${providerLabel(provider)} 状态已刷新`)
    } catch (error) {
      toast.error(error.message)
    } finally {
      refreshingProvider = ''
    }
  }

  async function copyProvider(provider) {
    copyingProvider = provider.id
    try {
      const next = await api(`/api/providers/${encodeURIComponent(provider.id)}/copy`, { method: 'POST' })
      config = {
        ...next,
        providers: next.providers.map(normalizeProviderView)
      }
      toast.success(`${providerLabel(provider)} 副本已创建`)
      await refreshRuntime()
    } catch (error) {
      toast.error(error.message)
    } finally {
      copyingProvider = ''
    }
  }

  async function exportProvider(provider) {
    exportingProvider = provider.id
    try {
      const exported = await api(`/api/providers/${encodeURIComponent(provider.id)}/export`)
      const filename = providerLabel(provider).replace(/[\\/:*?"<>|]+/g, '-').trim().slice(0, 80) || 'provider'
      providerJsonMode = 'export'
      providerJsonText = `${JSON.stringify(exported, null, 2)}\n`
      providerJsonFilename = `${filename}.json`
      providerJsonDragging = false
      providerJsonModalOpen = true
    } catch (error) {
      toast.error(error.message)
    } finally {
      exportingProvider = ''
    }
  }

  function downloadJsonFile(filename, text) {
    const blob = new Blob([text.endsWith('\n') ? text : `${text}\n`], { type: 'application/json' })
    const url = URL.createObjectURL(blob)
    const link = document.createElement('a')
    link.href = url
    link.download = filename
    document.body.appendChild(link)
    link.click()
    link.remove()
    setTimeout(() => URL.revokeObjectURL(url), 0)
  }

  function downloadProviderJson() {
    downloadJsonFile(providerJsonFilename || 'provider.json', providerJsonText)
  }

  async function refreshAllProviders() {
    refreshingProviders = true
    try {
      const refresh = await api('/api/providers/refresh', { method: 'POST' })
      const [nextConfig, nextStats] = await Promise.all([
        api('/api/config'),
        api('/api/stats')
      ])
      config = {
        ...nextConfig,
        providers: nextConfig.providers.map(normalizeProviderView)
      }
      stats = nextStats
      if (refresh.failed) toast.warning(`状态已刷新，${refresh.failed} 个提取器失败`)
      else toast.success('全部提供商状态已刷新')
    } catch (error) {
      toast.error(error.message)
    } finally {
      refreshingProviders = false
    }
  }

  function draftConnectionPayload(extra = {}) {
    const id = editingIndex >= 0 ? draft.id?.trim() : ''
    const apiKey = draft.api_key?.trim()
    return {
      ...(id ? { id } : {}),
      base_url: draft.base_url.trim(),
      ...(apiKey ? { api_key: apiKey } : {}),
      proxy_url: draft.proxy_url.trim(),
      timeout_seconds: draft.timeout_seconds,
      ...extra
    }
  }

  function normalizePulledModels(models) {
    if (!Array.isArray(models)) return []
    return [...new Set(models
      .map((model) => typeof model === 'string' ? model : model?.id || model?.name || model?.model || '')
      .map((model) => model.trim())
      .filter(Boolean))].sort()
  }

  async function pullModels() {
    modelLoading = true
    try {
      const result = await api('/api/provider-models', {
        method: 'POST',
        body: JSON.stringify(draftConnectionPayload())
      })
      pulledModels = normalizePulledModels(result.models)
      modelsLoaded = true
      if (!pulledModels.length) toast.info('上游没有返回模型')
    } catch (error) {
      pulledModels = []
      modelsLoaded = false
      toast.error(`获取模型失败：${error.message}`)
    }
    finally { modelLoading = false }
  }

  async function openModelDiscovery() {
    modelDiscoveryOpen = true
    if (!modelsLoaded) await pullModels()
  }

  function applyDiscoveredModels(models) {
    const existing = new Set(draft.models.mappings.map((mapping) => mapping.from))
    const additions = models
      .filter((model) => !existing.has(model))
      .map((model) => ({ from: model, to: model }))
    draft.models.mappings = [...draft.models.mappings, ...additions]
    draft = { ...draft }
  }

  async function testProviderConnectivity() {
    if (!draft.api_key?.trim() && !(editingIndex >= 0 && draft.api_key_set)) {
      toast.error('请先填写 API Key')
      return
    }
    testModelLoading = true
    try {
      const result = await api('/api/provider-test', {
        method: 'POST',
        body: JSON.stringify(draftConnectionPayload({ model: draft.test_model.trim() }))
      })
      if (result.ok) toast.success(`联通成功 · HTTP ${result.status} · ${result.latency_ms} ms`)
      else toast.error(result.message || `联通失败${result.status ? ` · HTTP ${result.status}` : ''}`)
    } catch (error) {
      toast.error(error.message)
    } finally {
      testModelLoading = false
    }
  }

  async function testProviderExtractor() {
    if (!draft.api_key?.trim() && !(editingIndex >= 0 && draft.api_key_set)) {
      toast.error('请先填写 API Key')
      return
    }
    extractorTestLoading = true
    try {
      const result = await api('/api/provider-extractor-test', {
        method: 'POST',
        body: JSON.stringify(draftConnectionPayload({ extractor: draft.extractor }))
      })
      extractorTestDebug = result.debug || null
      if (!result.ok) {
        toast.error(`提取失败：${result.error}${extractorTestDebug ? '；可查看调试信息' : ''}`)
        return
      }
      toast.success(`提取成功：${extractorDataSummary(result.data) || '已返回有效结果'}`)
    } catch (error) {
      toast.error(error.message)
    } finally {
      extractorTestLoading = false
    }
  }

  function addMapping() {
    draft.models.mappings = [...draft.models.mappings, { from: '', to: '' }]
    draft = { ...draft }
  }

  function removeMapping(index) {
    draft.models.mappings.splice(index, 1)
    draft.models.mappings = [...draft.models.mappings]
    draft = { ...draft }
  }

  function addRule() {
    const templates = {
      transient: {
        name: 'transient-error',
        when: { any: [
          { field: 'http.status', op: 'in', value: [408, 409, 429, 500, 502, 503, 504] },
          { field: 'timeout', op: 'eq', value: true },
          { field: 'error.kind', op: 'in', value: ['connect', 'network', 'premature_eof'] }
        ] }
      },
      overloaded: {
        name: 'server-overloaded',
        when: { field: 'error.code', op: 'eq', value: 'server_is_overloaded' }
      },
      rate_limit: {
        name: 'rate-limited',
        when: { any: [
          { field: 'http.status', op: 'eq', value: 429 },
          { field: 'error.code', op: 'in', value: ['rate_limit_exceeded', 'too_many_requests'] }
        ] }
      },
      server_error: {
        name: 'server-error',
        when: { field: 'http.status', op: 'in', value: [500, 502, 503, 504, 529] }
      },
      blank: { name: `rule-${config.rules.length + 1}`, when: true }
    }
    const selected = structuredClone(templates[ruleTemplate] || templates.transient)
    const baseName = selected.name
    let suffix = 2
    while (config.rules.some((rule) => rule.name === selected.name)) selected.name = `${baseName}-${suffix++}`
    config.rules = [...config.rules, {
      ...selected,
      action: { type: 'short_failure', interval_seconds: 1, max_attempts: 3, long_failure_seconds: 300 }
    }]
    config = { ...config }
  }

  function removeRule(index) {
    config.rules = config.rules.filter((_, ruleIndex) => ruleIndex !== index)
    config = { ...config }
  }

  function moveRule(index, offset) {
    const target = index + offset
    if (target < 0 || target >= config.rules.length) return
    const rules = [...config.rules]
    ;[rules[index], rules[target]] = [rules[target], rules[index]]
    config = { ...config, rules }
  }

  function changeRuleAction(rule, type) {
    if (type === 'short_failure') rule.action = { type, interval_seconds: 1, max_attempts: 3, long_failure_seconds: 300 }
    else if (type === 'long_failure') rule.action = { type, duration_seconds: 300 }
    else rule.action = { type: 'pass_through', long_failure_seconds: null }
    config = { ...config }
  }

  function togglePassThroughLongFailure(rule) {
    rule.action.long_failure_seconds = rule.action.long_failure_seconds == null ? 300 : null
    config = { ...config }
  }

  function addClientApiKey() {
    settings.api_keys = [...settings.api_keys, { value: '' }]
    settings = { ...settings }
  }

  function removeClientApiKey(index) {
    settings.api_keys = settings.api_keys.filter((_, keyIndex) => keyIndex !== index)
    settings = { ...settings }
  }

  const blankExtractorScript = `({
  request: {
    url: \`\${params.baseUrl}/user/balance\`,
    method: "GET",
    headers: { "Authorization": \`Bearer \${params.apiKey}\` }
  },
  extractor(response, meta) {
    if (!meta.ok) return { isValid: false, invalidMessage: \`HTTP \${meta.status}\` };
    const balance = response.balance ?? response.data?.balance;
    return { balance: balance == null ? undefined : Number(balance), unit: "USD" };
  }
})`

  function openExtractorTemplateModal() {
    extractorTemplateSource = '__blank__'
    extractorTemplateModalOpen = true
  }

  function addExtractorTemplate() {
    const builtin = (settings.extractor_builtins || []).find((template) => template.id === extractorTemplateSource)
    const template = {
      id: crypto.randomUUID(),
      name: builtin ? `${builtin.name} 副本` : '新提取器模板',
      script: builtin?.script || blankExtractorScript
    }
    settings.extractors.templates = [...(settings.extractors.templates || []), template]
    settings = { ...settings }
    extractorTemplateModalOpen = false
  }

  function removeExtractorTemplate(index) {
    settings.extractors.templates = settings.extractors.templates.filter((_, templateIndex) => templateIndex !== index)
    settings = { ...settings }
  }

  async function saveSettings() {
    const nextManagementKey = settings.management_key.trim()
    try {
      const next = await api('/api/settings', {
        method: 'PUT',
        body: JSON.stringify({
          server: settings.server,
          management_enabled: settings.management_enabled,
          management_key: nextManagementKey || undefined,
          api_keys: settings.api_keys.map((entry) => ({ value: entry.value })),
          websocket: settings.websocket,
          responses: settings.responses,
          debug: settings.debug,
          advanced_priority: settings.advanced_priority,
          extractors: settings.extractors,
          session_affinity: settings.session_affinity,
          history_limit: settings.history_limit,
          log_limit: settings.log_limit
        })
      })
      if (!settings.management_enabled) {
        logout()
        return
      }
      if (nextManagementKey) {
        managementKey = nextManagementKey
        sessionStorage.setItem('myproxy_management_key', managementKey)
      }
      settings = normalizeSettings(next)
      config = { ...config, extractors: next.extractors }
      if (refreshRuntimePromise) await refreshRuntimePromise
      try {
        stats = await api('/api/stats')
        lastRuntimeRefreshAt = Date.now()
        scheduleRuntimeRefresh()
      } catch {}
      toast.success('设置已写入配置文件')
    } catch (error) {
      toast.error(error.message)
    }
  }

  async function refreshFullModelCatalog() {
    refreshingModelCatalog = true
    try {
      const result = await api('/api/models/refresh', { method: 'POST' })
      if (result.failed) {
        toast.warning(`模型目录已更新，${result.failed} 个提供商失败`)
      } else {
        toast.success(`模型目录已更新 · ${result.available_models} 个可用模型`)
      }
    } catch (error) {
      toast.error(error.message)
    } finally {
      refreshingModelCatalog = false
    }
  }

  async function selectSettingsMode(mode) {
    settingsMode = mode
    if (mode === 'yaml' && !rawConfigLoaded) await loadRawConfig()
  }

  async function loadRawConfig() {
    rawConfigLoading = true
    try {
      const result = await api('/api/config-file')
      rawConfig = result.content || ''
      rawConfigLoaded = true
    } catch (error) {
      toast.error(error.message)
    } finally {
      rawConfigLoading = false
    }
  }

  async function saveRawConfig() {
    rawConfigLoading = true
    try {
      const result = await api('/api/config-file', {
        method: 'PUT',
        body: JSON.stringify({ content: rawConfig })
      })
      rawConfigLoaded = true
      toast.success('YAML 配置文件已保存')
      if (!result.management_enabled || result.management_key_changed) {
        logout()
        return
      }
      await loadAll()
    } catch (error) {
      toast.error(error.message)
    } finally {
      rawConfigLoading = false
    }
  }

  function formatTime(timestamp) {
    return timestamp ? new Date(timestamp * 1000).toLocaleString() : '—'
  }

  function providerLabel(provider) {
    const name = provider?.name?.trim()
    return (name && name !== provider?.id ? name : '') || provider?.base_url?.trim() || '未命名提供商'
  }

  function effectivePriority(provider) {
    return Number(statsById[provider.id]?.effective_priority ?? provider.priority ?? 0)
  }

  function compareProviders(left, right, mode, runtimeById) {
    if (mode === 'configured_priority') {
      return (right.provider.priority || 0) - (left.provider.priority || 0) || left.index - right.index
    }
    if (mode === 'name') {
      return providerLabel(left.provider).localeCompare(providerLabel(right.provider), 'zh-CN') || left.index - right.index
    }
    if (mode === 'config_order') return left.index - right.index
    const leftPriority = Number(runtimeById[left.provider.id]?.effective_priority ?? left.provider.priority ?? 0)
    const rightPriority = Number(runtimeById[right.provider.id]?.effective_priority ?? right.provider.priority ?? 0)
    return rightPriority - leftPriority || left.index - right.index
  }

  function formatPriority(value) {
    const number = Number(value)
    return Number.isInteger(number) ? String(number) : number.toLocaleString(undefined, { maximumFractionDigits: 6 })
  }

  function normalizeProviderView(provider) {
    return {
      ...provider,
      name: provider.name === provider.id ? '' : provider.name,
      websockets: provider.websockets ?? true,
      compaction_replay: provider.compaction_replay ?? false,
      extractor: normalizeExtractor(provider.extractor),
      api_key: ''
    }
  }

  function normalizeExtractor(extractor) {
    return {
      enabled: extractor?.enabled ?? false,
      template_id: extractor?.template_id || '',
      script: extractor?.script || '',
      params: { ...(extractor?.params || {}) },
      timeout_seconds: Number(extractor?.timeout_seconds) || 10
    }
  }

  function healthLabel(health) {
    return ({ healthy: '正常', disabled: '已禁用', long_failed: '长失败' })[health] || health || '正常'
  }

  function formatTokens(value) {
    return (value || 0).toLocaleString()
  }

  function tokenUsageTitle(usage = {}) {
    const lines = [
      `输入 ${formatTokens(usage.input_tokens)}`,
      `输出 ${formatTokens(usage.output_tokens)}`,
      `思考 ${formatTokens(usage.reasoning_tokens)}`,
      `缓存 ${formatTokens(usage.cached_tokens)}`,
      `读缓存 ${formatTokens(usage.cache_read_tokens)}`,
      `写缓存 ${formatTokens(usage.cache_creation_tokens)}`,
      `总计 ${formatTokens(usage.total_tokens)}`
    ]
    if (usage.usage_missing_requests) lines.push(`未上报 usage ${formatTokens(usage.usage_missing_requests)} 次`)
    return lines.join('\n')
  }

  function extractorDataSummary(data = []) {
    if (!data?.length) return ''
    const item = data[0] || {}
    if (item.isValid === false) return item.invalidMessage || '账户无效'
    const parts = []
    if (item.planName) parts.push(item.planName)
    if (Number.isFinite(item.balance)) parts.push(`余额 ${item.balance}${item.unit ? ` ${item.unit}` : ''}`)
    else if (Number.isFinite(item.remaining)) parts.push(`剩余 ${item.remaining}${item.unit ? ` ${item.unit}` : ''}`)
    if (Number.isFinite(item.keyMultiplier)) parts.push(`倍率 ${item.keyMultiplier}×`)
    if (item.extra) parts.push(item.extra)
    const known = new Set(['isValid', 'invalidMessage', 'balance', 'remaining', 'unit', 'planName', 'total', 'used', 'extra', 'keyMultiplier'])
    for (const [name, value] of Object.entries(item)) {
      if (!known.has(name) && ['string', 'number', 'boolean'].includes(typeof value)) parts.push(`${name} ${value}`)
    }
    if (data.length > 1) parts.push(`共 ${data.length} 项`)
    return parts.join(' · ')
  }

  function extractorStatusText(snapshot = {}) {
    if (snapshot.status === 'loading') return '正在提取…'
    if (snapshot.status === 'error' && !snapshot.data?.length) return `提取失败：${snapshot.error || '未知错误'}`
    const summary = extractorDataSummary(snapshot.data)
    if (snapshot.status === 'error' && summary) return `${summary} · 刷新失败`
    return summary
  }

  function formatRequestTokens(request, field) {
    return request.usage_reported ? formatTokens(request[field]) : '—'
  }

  function attemptOutcomeLabel(outcome) {
    return ({ success: '成功', client_closed: '客户端断开', aborted: '中止', body_rejected: '请求体拒绝', short_retry: '短失败重试', long_failure: '长失败', skip_provider: '跳过供应商', pass_through: '透传' })[outcome] || outcome || '失败'
  }

  function toggleRequestDetails(requestId) {
    expandedRequestId = expandedRequestId === requestId ? null : requestId
  }

  function closeInFlightModal() {
    inFlightModalOpen = false
    clearTimeout(inFlightPollTimer)
    inFlightPollTimer = undefined
  }

  async function openInFlightModal() {
    inFlightModalOpen = true
    loadingInFlight = true
    try {
      inFlightRequests = await api('/api/in-flight')
    } catch (error) {
      if (error.status === 401) logout()
      toast.error(error.message)
    } finally {
      loadingInFlight = false
      scheduleInFlightRefresh()
    }
  }

  async function cancelInFlightRequest(requestId) {
    cancellingRequestId = requestId
    try {
      await api(`/api/in-flight/${requestId}/cancel`, { method: 'POST' })
      inFlightRequests = inFlightRequests.map((request) => request.id === requestId
        ? { ...request, cancel_requested: true }
        : request)
      toast.success(`已请求中断 #${requestId}`)
      await refreshRuntime()
      if (inFlightModalOpen) inFlightRequests = await api('/api/in-flight')
    } catch (error) {
      toast.error(error.message)
    } finally {
      cancellingRequestId = null
    }
  }

  function inFlightTransportLabel(transport) {
    return ({ http: 'HTTP', alpha_search: 'Alpha Search', websocket_passthrough: '透明 WS', websocket_managed: '托管 WS' })[transport] || transport || '未知'
  }

  function inFlightPhaseLabel(phase) {
    return ({ accepted: '已接收', reading_body: '读取请求体', routing: '路由中', upstream_request: '等待上游', retry_wait: '等待重试', queued: '排队中', streaming: '传输中' })[phase] || phase || '处理中'
  }

  function formatElapsed(milliseconds) {
    const seconds = Math.max(0, Math.floor((milliseconds || 0) / 1000))
    if (seconds < 60) return `${seconds}s`
    const minutes = Math.floor(seconds / 60)
    const remainder = seconds % 60
    if (minutes < 60) return `${minutes}m ${remainder}s`
    return `${Math.floor(minutes / 60)}h ${minutes % 60}m`
  }

  async function openDebugMessages(request) {
    loadingDebugRequestId = request.id
    try {
      debugCapture = await api(`/api/debug/messages/${request.id}`)
      debugMessageIndex = 0
      debugCaptureModalOpen = true
    } catch (error) {
      toast.error(error.message)
      await refreshRuntime()
    } finally {
      loadingDebugRequestId = null
    }
  }

  function showDebugCapture(capture) {
    if (!capture) return
    debugCapture = capture
    debugMessageIndex = 0
    debugCaptureModalOpen = true
  }

  async function openProviderExtractorDebug(provider) {
    loadingExtractorDebugProvider = provider.id
    try {
      showDebugCapture(await api(`/api/providers/${encodeURIComponent(provider.id)}/extractor-debug`))
    } catch (error) {
      toast.error(error.message)
      await refreshRuntime()
    } finally {
      loadingExtractorDebugProvider = ''
    }
  }

  function debugDirectionLabel(direction) {
    return ({ client_to_proxy: '客户端请求', proxy_to_upstream: '上游请求', upstream_to_proxy: '上游响应', proxy_to_client: '客户端响应', proxy_internal: '代理内部', extractor: '提取器' })[direction] || direction
  }

  function debugKindLabel(kind) {
    return ({
      websocket_append_reused: 'WS Append · 复用连接',
      websocket_create_incremental_reused: 'WS Create 增量 · 复用连接',
      websocket_create_replay_reused: 'WS Create 完整重放 · 复用连接',
      websocket_create_replay_new: 'WS Create 完整重放 · 新连接',
      http_create_replay: 'HTTP Create 完整重放',
      http_responses_request: 'HTTP Responses 上游请求',
      http_alpha_search_request: 'HTTP Alpha Search 上游请求',
      request_body_error: '客户端请求体错误',
      task_cancelled: '请求任务取消',
      websocket_text: 'WebSocket Text',
      websocket_binary: 'WebSocket Binary',
      response: 'HTTP 响应',
      stream_trace: '流式传输跟踪',
      transport_error: '传输错误',
      extractor_request: '提取器请求',
      extractor_response_headers: '提取器响应头',
      extractor_response: '提取器响应',
      extractor_result: '脚本提取结果',
      extractor_error: '提取器错误',
      extractor_request_error: '可选请求错误'
    })[kind] || kind
  }

  function formatDebugBody(message) {
    if (!message) return ''
    if (message.encoding !== 'utf8') return message.body || ''
    try { return JSON.stringify(JSON.parse(message.body), null, 2) } catch { return message.body || '' }
  }

  function downloadDebugCapture() {
    if (!debugCapture) return
    const filename = debugCapture.transport === 'extractor'
      ? 'extractor-debug.json'
      : `request-${debugCapture.request_id}-messages.json`
    downloadJsonFile(filename, JSON.stringify(debugCapture, null, 2))
  }
</script>

<svelte:window on:keydown={handleWindowKeydown} />

<Toaster position="top-right" richColors closeButton />

{#if !authenticated}
  <main class="login-shell">
    <form class="login-card" on:submit|preventDefault={login}>
      <div class="brand-mark">M</div>
      <h1>MyProxyApi</h1>
      <p>输入配置文件中的管理密钥</p>
      <SecretInput bind:value={managementKey} placeholder="Management key" nativePassword={true} autocomplete="current-password" />
      <button class="primary" disabled={loading || !managementKey}>{loading ? '验证中…' : '进入管理页'}</button>
    </form>
  </main>
{:else}
  <header class="topbar">
    <div class="brand"><span class="brand-mark small">M</span><strong>MyProxyApi</strong></div>
    <nav>
      <button class:active={activeTab === 'providers'} on:click={() => selectTab('providers')}>提供商</button>
      <button class:active={activeTab === 'rules'} on:click={() => selectTab('rules')}>规则</button>
      <button class:active={activeTab === 'requests'} on:click={() => selectTab('requests')}>请求</button>
      <button class:active={activeTab === 'logs'} on:click={() => selectTab('logs')}>日志</button>
      <button class:active={activeTab === 'settings'} on:click={() => selectTab('settings')}>设置</button>
    </nav>
    <button class="quiet" on:click={logout}>退出</button>
  </header>

  <main class="page">
    <section class="metrics">
      <div><span>请求</span><strong>{stats.gateway?.requests || 0}</strong></div>
      <div><span>成功</span><strong>{stats.gateway?.successes || 0}</strong></div>
      <div><span>失败</span><strong>{stats.gateway?.failures || 0}</strong></div>
      <div><span>中止</span><strong>{stats.gateway?.aborted || 0}</strong></div>
      <button class="in-flight-metric" aria-label="查看所有进行中请求" on:click={openInFlightModal}><span>进行中</span><strong>{stats.gateway?.in_flight || 0}</strong></button>
      <div class="token-metric" title={tokenUsageTitle(stats.gateway)}>
        <span>Token</span><strong>{formatTokens(stats.gateway?.total_tokens)}</strong>
        <small>入 {formatTokens(stats.gateway?.input_tokens)} · 出 {formatTokens(stats.gateway?.output_tokens)} · 缓 {formatTokens(stats.gateway?.cached_tokens)} · 思 {formatTokens(stats.gateway?.reasoning_tokens)}{#if stats.gateway?.usage_missing_requests} · 缺 {formatTokens(stats.gateway.usage_missing_requests)}{/if}</small>
      </div>
    </section>
    <section class="gateway-recent">
      <div><strong>最近 200 分钟</strong><span>全局请求成功率</span></div>
      <RecentStatusBar buckets={stats.gateway?.recent_requests || []} />
    </section>

    {#if activeTab === 'providers'}
      <input bind:this={providerImportInput} class="hidden-file-input" type="file" accept="application/json,.json" on:change={importProviderJson} />
      <section class="section-head">
        <div><h2>提供商</h2><p>优先级数值越大越优先，同级应用会话粘性。</p></div>
        <div class="head-actions">
          <select class="provider-sort" bind:value={providerSort} aria-label="提供商排序方式" title="提供商排序方式">
            <option value="effective_priority">有效优先级</option>
            <option value="configured_priority">用户优先级</option>
            <option value="name">提供商名称</option>
            <option value="config_order">配置顺序</option>
          </select>
          <button class="quiet compact refresh-all-button" disabled={refreshingProviders || !!refreshingProvider} on:click={refreshAllProviders}>
            <span class="icon-frame" class:spin-icon={refreshingProviders}><RefreshCw size={15} /></span>刷新全部状态
          </button>
          <button class="quiet compact icon-text-button" on:click={importProvider}><Upload size={15} />导入 JSON</button>
          <button class="primary compact icon-text-button" on:click={openAdd}><Plus size={15} />添加提供商</button>
        </div>
      </section>
      <div class="provider-list">
        {#each displayedProviders as item (item.provider.id)}
          {@const provider = item.provider}
          {@const runtime = statsById[provider.id] || {}}
          <article class="provider-row">
            <button class:checked={provider.enabled} class="switch" aria-label="启用开关" on:click={() => toggleProvider(item.index)}><span></span></button>
            <div class="provider-main">
              <div class="provider-title"><strong>{providerLabel(provider)}</strong></div>
              <div class="muted truncate">{provider.base_url}</div>
              {#if provider.extractor?.enabled && extractorStatusText(runtime.extractor)}<div class:error-text={runtime.extractor?.status === 'error'} class="extractor-summary truncate" title={extractorStatusText(runtime.extractor)}>{extractorStatusText(runtime.extractor)}</div>{/if}
            </div>
            <div class="priority" title={runtime.priority_error || (settings.advanced_priority?.enabled ? `有效优先级 ${String(effectivePriority(provider))}；设定优先级 ${provider.priority}` : '用户优先级')}>
              <span>{settings.advanced_priority?.enabled ? '有效 / 设定' : '优先级'}</span>
              <strong>{settings.advanced_priority?.enabled ? `${formatPriority(effectivePriority(provider))} / ${provider.priority}` : provider.priority}</strong>
            </div>
            <div class="provider-stat" title={tokenUsageTitle(runtime)}><span>调用 / Token</span><strong>{runtime.attempts || 0} / {formatTokens(runtime.total_tokens)}</strong></div>
            <div class="provider-recent">
              <div class="result-counts">
                <span class="success-count" aria-label={`成功 ${runtime.successes || 0}`} title={`成功 ${runtime.successes || 0}`}><Check size={11} strokeWidth={2.5} />{runtime.successes || 0}</span>
                <span class="failure-count" aria-label={`失败 ${runtime.failures || 0}`} title={`失败 ${runtime.failures || 0}`}><X size={11} strokeWidth={2.5} />{runtime.failures || 0}</span>
              </div>
              <RecentStatusBar buckets={runtime.recent_requests || []} />
            </div>
            <span class:danger={runtime.health === 'long_failed'} class:off={runtime.health === 'disabled'} class="status">{healthLabel(runtime.health)}</span>
            <div class="provider-actions">
              {#if runtime.health === 'long_failed'}<button class="provider-icon-button" aria-label="恢复提供商" title="清除长失败状态" on:click={() => recover(provider.id)}><RotateCcw size={16} /></button>{/if}
              {#if runtime.extractor?.debug_available}<button class="provider-icon-button" aria-label="查看提取器调试信息" title="查看提取器调试信息" disabled={loadingExtractorDebugProvider === provider.id} on:click={() => openProviderExtractorDebug(provider)}>{#if loadingExtractorDebugProvider === provider.id}<LoaderCircle class="spin-icon" size={16} />{:else}<Bug size={16} />{/if}</button>{/if}
              <button class="provider-icon-button" aria-label="刷新提供商状态" title="刷新提供商状态" disabled={refreshingProviders || refreshingProvider === provider.id} on:click={() => refreshProvider(provider)}><span class="icon-frame" class:spin-icon={refreshingProvider === provider.id}><RefreshCw size={16} /></span></button>
              <button class="provider-icon-button" aria-label="复制提供商" title="复制副本" disabled={copyingProvider === provider.id} on:click={() => copyProvider(provider)}>{#if copyingProvider === provider.id}<LoaderCircle class="spin-icon" size={16} />{:else}<Copy size={16} />{/if}</button>
              <button class="provider-icon-button" aria-label="导出提供商 JSON" title="导出 JSON" disabled={exportingProvider === provider.id} on:click={() => exportProvider(provider)}>{#if exportingProvider === provider.id}<LoaderCircle class="spin-icon" size={16} />{:else}<FileDown size={16} />{/if}</button>
              <button class="provider-icon-button" aria-label="编辑提供商" title="编辑" on:click={() => openEdit(item.index)}><Pencil size={16} /></button>
            </div>
          </article>
        {:else}
          <div class="empty">尚未添加提供商</div>
        {/each}
      </div>
    {:else if activeTab === 'rules'}
      <section class="section-head">
        <div><h2>有序失败规则</h2><p>从上到下首条命中生效；未命中时仅透传错误。</p></div>
        <div class="head-actions"><select class="rule-template-select" bind:value={ruleTemplate} aria-label="新建规则模板"><option value="transient">常见瞬时错误</option><option value="overloaded">服务过载</option><option value="rate_limit">请求限流</option><option value="server_error">HTTP 服务端错误</option><option value="blank">空白规则</option></select><button class="quiet compact" on:click={addRule}>添加规则</button><button class="primary compact" on:click={() => saveConfig('规则已保存')}>保存规则</button></div>
      </section>
      <div class="rule-list">
        {#each config.rules as rule, index}
          <article class="rule-card">
            <div class="rule-head">
              <span class="rule-order">#{index + 1}</span>
              <input bind:value={rule.name} placeholder="规则名称" />
              <button class="icon compact" aria-label="上移规则" disabled={index === 0} on:click={() => moveRule(index, -1)}><ArrowUp size={17} /></button>
              <button class="icon compact" aria-label="下移规则" disabled={index === config.rules.length - 1} on:click={() => moveRule(index, 1)}><ArrowDown size={17} /></button>
              <button class="danger-button compact" on:click={() => removeRule(index)}>删除</button>
            </div>
            <div class="action-editor">
              <label>命中动作
                <select value={rule.action.type} on:change={(event) => changeRuleAction(rule, event.currentTarget.value)}>
                  <option value="short_failure">短失败：固定间隔重试</option>
                  <option value="long_failure">长失败：切换下一位</option>
                  <option value="pass_through">透传错误</option>
                </select>
              </label>
              {#if rule.action.type === 'short_failure'}
                <label>间隔秒数<input type="number" min="0.001" step="1" bind:value={rule.action.interval_seconds} /></label>
                <label>最大尝试次数<input type="number" min="1" bind:value={rule.action.max_attempts} /></label>
                <label title="设为 0 时达到尝试上限后直接切换下一供应商">上限后长失败秒数<input type="number" min="0" bind:value={rule.action.long_failure_seconds} /></label>
              {:else if rule.action.type === 'long_failure'}
                <label>长失败秒数<input type="number" min="1" bind:value={rule.action.duration_seconds} /></label>
              {:else}
                <div class="action-switch">
                  <span>标记长失败</span>
                  <button type="button" class:checked={rule.action.long_failure_seconds != null} class="switch" aria-label="透传后标记长失败" aria-pressed={rule.action.long_failure_seconds != null} on:click={() => togglePassThroughLongFailure(rule)}><span></span></button>
                </div>
                {#if rule.action.long_failure_seconds != null}
                  <label>长失败秒数<input type="number" min="1" bind:value={rule.action.long_failure_seconds} /></label>
                {/if}
              {/if}
            </div>
            <div class="condition-title">匹配条件</div>
            <ConditionEditor condition={rule.when} onChange={(next) => { rule.when = next; config = { ...config } }} />
          </article>
        {:else}
          <div class="empty rule-empty">没有显式规则时，错误只会透传，不会标记提供商长失败。</div>
        {/each}
      </div>
    {:else if activeTab === 'requests'}
      <section class="section-head"><div><h2>最近请求</h2><p>仅保存在内存中，重启后清空。</p></div><div class="history-pagination"><span>{history.length ? `${(historyPage - 1) * HISTORY_PAGE_SIZE + 1}–${Math.min(historyPage * HISTORY_PAGE_SIZE, history.length)} / ${history.length}` : '0 / 0'}</span><button class="quiet compact" disabled={historyPage <= 1} on:click={() => historyPage -= 1}>上一页</button><button class="quiet compact" disabled={historyPage >= historyPageCount} on:click={() => historyPage += 1}>下一页</button></div></section>
      <div class="table-wrap">
        <table class="request-table"><thead><tr><th>时间</th><th>模型</th><th>提供商</th><th>状态</th><th>上游调用</th><th>输入</th><th>输出</th><th>思考</th><th>缓存</th><th>读缓存</th><th>写缓存</th><th>总计</th><th>消息</th></tr></thead>
          <tbody>{#each visibleHistory as request (request.id)}
            <tr>
              <td>{formatTime(request.finished_at)}</td><td><code>{request.model || '—'}</code></td><td>{providerNameById[request.provider_id] || '—'}</td>
              <td><span class:danger={!request.success && !request.aborted} class:off={request.aborted} class="status">{request.status}</span></td>
              <td>
                <button class="attempt-toggle" disabled={!request.attempts?.length} aria-label="查看上游调用明细" aria-expanded={expandedRequestId === request.id} on:click={() => toggleRequestDetails(request.id)}>
                  <span>{request.attempts?.length || 0}</span>
                  <span class:expanded={expandedRequestId === request.id} class="attempt-chevron"><ChevronDown size={14} /></span>
                </button>
              </td>
              <td>{formatRequestTokens(request, 'input_tokens')}</td>
              <td>{formatRequestTokens(request, 'output_tokens')}</td>
              <td>{formatRequestTokens(request, 'reasoning_tokens')}</td>
              <td>{formatRequestTokens(request, 'cached_tokens')}</td>
              <td>{formatRequestTokens(request, 'cache_read_tokens')}</td>
              <td>{formatRequestTokens(request, 'cache_creation_tokens')}</td>
              <td><strong>{formatRequestTokens(request, 'total_tokens')}</strong></td>
              <td class="debug-message-cell">
                {#if request.debug_capture_available}
                  <button class="provider-icon-button" title="查看完整消息" aria-label="查看完整消息" disabled={loadingDebugRequestId === request.id} on:click={() => openDebugMessages(request)}>
                    {#if loadingDebugRequestId === request.id}<LoaderCircle class="spin-icon" size={15} />{:else}<Bug size={15} />{/if}
                  </button>
                {:else}—{/if}
              </td>
            </tr>
            {#if expandedRequestId === request.id}
              <tr class="attempt-detail-row"><td colspan="13">
                <div class="attempt-list">
                  {#each request.attempts || [] as attempt, index}
                    <div class="attempt-item">
                      <span class="attempt-index">#{index + 1}</span>
                      <strong>{attempt.provider_id ? (providerNameById[attempt.provider_id] || '已删除提供商') : '代理入口'}</strong>
                      <span class:success={attempt.outcome === 'success'} class:neutral={['client_closed', 'aborted'].includes(attempt.outcome)} class:failure={!['success', 'client_closed', 'aborted'].includes(attempt.outcome)} class="attempt-outcome">{attemptOutcomeLabel(attempt.outcome)}</span>
                      <code>{attempt.status ? `HTTP ${attempt.status}` : attempt.error_kind || '—'}</code>
                      <span class="muted">{attempt.latency_ms} ms</span>
                    </div>
                  {/each}
                </div>
              </td></tr>
            {/if}
          {:else}<tr><td colspan="13" class="empty">暂无请求</td></tr>{/each}</tbody>
        </table>
      </div>
    {:else if activeTab === 'logs'}
      <section class="section-head">
        <div><h2>内存日志</h2><p>不会写入磁盘，达到上限后自动淘汰最旧记录。</p></div>
        <div class="log-tools">
          <input class="search" bind:value={logSearch} placeholder="筛选日志" />
          <div class="history-pagination">
            <span>{filteredLogs.length ? `${(logPage - 1) * LOG_PAGE_SIZE + 1}–${Math.min(logPage * LOG_PAGE_SIZE, filteredLogs.length)} / ${filteredLogs.length}` : '0 / 0'}</span>
            <button class="quiet compact" disabled={logPage <= 1} on:click={() => logPage -= 1}>上一页</button>
            <button class="quiet compact" disabled={logPage >= logPageCount} on:click={() => logPage += 1}>下一页</button>
          </div>
        </div>
      </section>
      <div class="log-list">
        {#each visibleLogs as entry (entry.cursor)}
          <div class="log-row"><time>{formatTime(entry.timestamp)}</time><span class="log-level {entry.level.toLowerCase()}">{entry.level}</span><div><strong>{entry.message || entry.target}</strong><small>{entry.fields}</small></div></div>
        {:else}<div class="empty">暂无日志</div>{/each}
      </div>
    {:else}
      <section class="section-head">
        <div><h2>设置与配置文件</h2><p>{settings.config_path}</p></div>
        <div class="settings-head-actions">
          <div class="segmented-control" aria-label="设置视图">
            <button class:active={settingsMode === 'structured'} on:click={() => selectSettingsMode('structured')}>设置</button>
            <button class:active={settingsMode === 'yaml'} on:click={() => selectSettingsMode('yaml')}>YAML</button>
          </div>
          {#if settingsMode === 'yaml'}
            <button class="provider-icon-button" title="重新读取配置文件" aria-label="重新读取配置文件" disabled={rawConfigLoading} on:click={loadRawConfig}><span class="icon-frame" class:spin-icon={rawConfigLoading}><RefreshCw size={16} /></span></button>
          {/if}
          <button class="primary compact settings-save-button" disabled={rawConfigLoading} on:click={settingsMode === 'yaml' ? saveRawConfig : saveSettings}>{settingsMode === 'yaml' ? '保存 YAML' : '保存设置'}</button>
        </div>
      </section>
      {#if settingsMode === 'structured'}
        <div class="settings-grid">
          <section class="settings-card">
            <h3>服务器</h3>
            <label>监听地址<input bind:value={settings.server.listen} /></label>
            <label>Web 静态目录<input bind:value={settings.server.web_dir} /></label>
            <label>最大请求体字节数<input type="number" min="1" bind:value={settings.server.max_request_body_bytes} /></label>
            <p class="hint">请求体上限保存后立即生效；监听地址和静态目录修改后需要重启。</p>
          </section>

          <section class="settings-card">
            <h3>管理界面</h3>
            <label class="inline-check"><input type="checkbox" bind:checked={settings.management_enabled} /> 启用 Web UI 和管理 API</label>
            {#if settings.management_enabled}
              <label>新管理密钥<SecretInput bind:value={settings.management_key} placeholder={settings.management_key_set ? '留空保持原值' : '必填'} /></label>
            {/if}
          </section>

          <section class="settings-card wide">
            <div class="subhead"><div><h3>客户端 API Key</h3><p>权限完全一致；密钥由前端掩码，可使用 Eye 查看。</p></div><button class="quiet compact" on:click={addClientApiKey}>添加 API Key</button></div>
            <div class="api-key-list">
              {#each settings.api_keys as entry, index}
                <div class="api-key-row">
                  <span class="api-key-index">{index + 1}</span>
                  <SecretInput bind:value={entry.value} placeholder="输入 API Key" />
                  <button class="danger-button compact" on:click={() => removeClientApiKey(index)}>删除</button>
                </div>
              {:else}<div class="empty compact-empty">没有 API Key，代理请求将无法通过鉴权。</div>{/each}
            </div>
          </section>

          <section class="settings-card">
            <h3>内存与会话</h3>
            <label>会话粘性 TTL（秒）<input type="number" min="1" bind:value={settings.session_affinity.ttl_seconds} /></label>
            <label>最近请求保留数量<input type="number" min="0" bind:value={settings.history_limit} /></label>
            <label>内存日志保留数量<input type="number" min="0" bind:value={settings.log_limit} /></label>
          </section>

          <section class="settings-card">
            <h3>调试消息</h3>
            <div class="provider-option-row">
              <span>记录完整消息体</span>
              <button type="button" class:checked={settings.debug.capture_messages} class="switch" aria-label="记录完整消息体" aria-pressed={settings.debug.capture_messages} on:click={() => { settings.debug.capture_messages = !settings.debug.capture_messages; settings = { ...settings } }}><span></span></button>
            </div>
            {#if settings.debug.capture_messages}
              <p class="settings-note">完整调试信息仅保存在内存中；提取器调试会包含实际请求 Header、请求体和响应体，可能含 API Key。</p>
              <label>保留请求数量<input type="number" min="1" max="10000" bind:value={settings.debug.message_limit} /></label>
              <label>单请求最大字节数<input type="number" min="1" max="268435456" bind:value={settings.debug.max_bytes_per_request} /></label>
            {/if}
          </section>

          <section class="settings-card">
            <h3>WebSocket</h3>
            <div class="provider-option-row">
              <span>逐条解析与路由</span>
              <button type="button" class:checked={settings.websocket.managed} class="switch" aria-label="逐条解析 WebSocket 消息" aria-pressed={settings.websocket.managed} on:click={() => { settings.websocket.managed = !settings.websocket.managed; settings = { ...settings } }}><span></span></button>
            </div>
          </section>

          <section class="settings-card">
            <h3>Responses 重试</h3>
            <div class="provider-option-row">
              <span>实际输出前允许重试</span>
              <button type="button" class:checked={settings.responses.retry_before_output} class="switch" aria-label="实际输出前允许重试" aria-pressed={settings.responses.retry_before_output} on:click={() => { settings.responses.retry_before_output = !settings.responses.retry_before_output; settings = { ...settings } }}><span></span></button>
            </div>
            <div class="provider-option-row">
              <span>流中途失败时封禁提供商</span>
              <button type="button" class:checked={settings.responses.stream_error_marks_long_failure} class="switch" aria-label="流中途失败时封禁提供商" aria-pressed={settings.responses.stream_error_marks_long_failure} on:click={() => { settings.responses.stream_error_marks_long_failure = !settings.responses.stream_error_marks_long_failure; settings = { ...settings } }}><span></span></button>
            </div>
            <p class="settings-note">关闭后，已开始透传的 HTTP SSE、托管 WS 和透明 WS 遇到中途错误仍会把错误交给客户端，但不会将提供商标记为长失败。</p>
          </section>

          <section class="settings-card">
            <h3>模型目录</h3>
            <button class="quiet model-catalog-refresh" disabled={refreshingModelCatalog} on:click={refreshFullModelCatalog}>
              <span class="icon-frame" class:spin-icon={refreshingModelCatalog}><RefreshCw size={16} /></span>
              完整刷新
            </button>
          </section>

          <section class="settings-card">
            <h3>提取器刷新</h3>
            <label>统一刷新周期（秒）<input type="number" min="0" max="86400" bind:value={settings.extractors.refresh_interval_seconds} /></label>
            <p class="settings-note">设为 0 关闭后台自动刷新；非零时最少 15 秒。结果与最近错误仅缓存在内存中。</p>
          </section>

          <section class="settings-card wide">
            <div class="subhead advanced-priority-head">
              <div><h3>高级优先级</h3><p>使用自定义 JavaScript 公式计算浮点有效优先级；关闭时直接使用用户优先级。</p></div>
              <button type="button" class="provider-icon-button" aria-label="查看高级优先级公式帮助" title="公式帮助" on:click={() => advancedPriorityHelpOpen = true}><CircleQuestionMark size={17} /></button>
            </div>
            <div class="provider-option-row">
              <span>启用高级优先级</span>
              <button type="button" class:checked={settings.advanced_priority.enabled} class="switch" aria-label="启用高级优先级" aria-pressed={settings.advanced_priority.enabled} on:click={() => { settings.advanced_priority.enabled = !settings.advanced_priority.enabled; settings = { ...settings } }}><span></span></button>
            </div>
            <label>计算公式<textarea class="priority-formula" bind:value={settings.advanced_priority.formula} spellcheck="false" autocomplete="off" placeholder="provider.priority + 1 / (extractor.result?.keyMultiplier || Infinity)"></textarea></label>
            <p class="settings-note">公式失败时回退到该提供商的用户优先级，并在提供商优先级处显示错误提示。</p>
          </section>

          <section class="settings-card wide">
            <div class="subhead"><div><h3>提取器模板</h3><p>提供商可以引用这里的模板；模板 ID 自动维护且不需要手工填写。</p></div><button class="quiet compact" on:click={openExtractorTemplateModal}>添加模板</button></div>
            <div class="extractor-template-list">
              {#each settings.extractors.templates as template, index (template.id)}
                <details class="extractor-template-card">
                  <summary><strong>{template.name || '未命名模板'}</strong><span>JavaScript</span></summary>
                  <div class="extractor-template-body">
                    <label>模板名称<input bind:value={template.name} placeholder="模板名称" /></label>
                    <label>模板脚本<textarea class="extractor-template-script" bind:value={template.script} spellcheck="false" autocomplete="off"></textarea></label>
                    <button class="danger-button compact template-delete" on:click={() => removeExtractorTemplate(index)}>删除模板</button>
                  </div>
                </details>
              {:else}
                <div class="empty compact-empty">没有模板，提供商仍可使用自定义 JavaScript。</div>
              {/each}
            </div>
          </section>
        </div>
      {:else}
        <div class="editor-card config-editor">
          <textarea class="code-editor" bind:value={rawConfig} disabled={rawConfigLoading && !rawConfigLoaded} spellcheck="false" autocomplete="off" placeholder={rawConfigLoading ? '正在读取配置文件…' : ''}></textarea>
        </div>
      {/if}
    {/if}
  </main>

  {#if drawerOpen}
    <button class="drawer-backdrop" aria-label="关闭编辑抽屉" on:click={() => drawerOpen = false}></button>
    <aside class="drawer">
      <div class="drawer-head"><h2>{editingIndex < 0 ? '添加提供商' : '编辑提供商'}</h2><button class="icon" aria-label="关闭编辑抽屉" on:click={() => drawerOpen = false}><X size={20} /></button></div>
      <div class="drawer-body">
        <label>显示名称<input bind:value={draft.name} placeholder="Provider" /></label>
        <label>Base URL<input bind:value={draft.base_url} placeholder="https://api.example.com/v1" /></label>
        <label>API Key<SecretInput bind:value={draft.api_key} placeholder={draft.api_key_set ? '已设置，留空保持' : '必填'} /></label>
        <div class="form-grid two"><label>优先级<input type="number" bind:value={draft.priority} /></label><label>提供商超时（秒）<input type="number" min="1" bind:value={draft.timeout_seconds} /></label></div>
        <p class="hint">普通 HTTP 覆盖到首次实际输出，之后作为流静默上限；托管模式覆盖完整 turn。</p>
        <label>提供商代理地址<input bind:value={draft.proxy_url} placeholder="http://、https://、socks5:// 或 direct" /></label>
        <div class="test-model-field">
          <label>测试模型
            <div class="test-model-row">
              <EditableCombobox bind:value={draft.test_model} options={upstreamModelOptions} placeholder="输入或选择上游模型" ariaLabel="测试模型" />
              <button class="quiet connectivity-button" disabled={testModelLoading || !draft.base_url.trim() || !draft.test_model.trim() || (!draft.api_key.trim() && !(editingIndex >= 0 && draft.api_key_set))} on:click={testProviderConnectivity}>
                {#if testModelLoading}<LoaderCircle class="spin-icon" size={15} />{:else}<Activity size={15} />{/if}
                测试联通
              </button>
            </div>
          </label>
        </div>
        <div class="provider-option-grid">
          <div class="provider-option-row">
            <span>启用提供商</span>
            <button type="button" class:checked={draft.enabled} class="switch" aria-label="启用提供商" aria-pressed={draft.enabled} on:click={() => { draft.enabled = !draft.enabled; draft = { ...draft } }}><span></span></button>
          </div>
          <div class="provider-option-row">
            <span>上游 WebSocket</span>
            <button type="button" class:checked={draft.websockets} class="switch" aria-label="启用上游 WebSocket" aria-pressed={draft.websockets} on:click={() => { draft.websockets = !draft.websockets; draft = { ...draft } }}><span></span></button>
          </div>
          <div class="provider-option-row provider-option-wide">
            <span>Compaction Replay</span>
            <button type="button" class:checked={draft.compaction_replay} class="switch" aria-label="允许显式 Compaction Replay" aria-pressed={draft.compaction_replay} on:click={() => { draft.compaction_replay = !draft.compaction_replay; draft = { ...draft } }}><span></span></button>
          </div>
        </div>

        <ExtractorEditor
          extractor={draft.extractor}
          templates={config.extractors?.templates || []}
          testing={extractorTestLoading}
          debugAvailable={!!extractorTestDebug}
          onChange={(next) => { draft.extractor = next; draft = { ...draft } }}
          onTest={testProviderExtractor}
          onDebug={() => showDebugCapture(extractorTestDebug)}
        />

        <div class="subhead">
          <div><h3>模型映射</h3><p>为空时接受所有模型；非空时即为白名单。</p></div>
          <button class="quiet compact model-discovery-trigger" disabled={modelLoading || !draft.base_url.trim() || (!draft.api_key.trim() && !(editingIndex >= 0 && draft.api_key_set))} on:click={openModelDiscovery}><Download size={14} />获取模型</button>
        </div>
        {#if modelDiscoveryOpen}
          <ModelDiscoveryPanel
            loading={modelLoading}
            models={pulledModels}
            hasFetched={modelsLoaded}
            existingNames={existingModelNames}
            onReload={pullModels}
            onApply={applyDiscoveredModels}
            onClose={() => modelDiscoveryOpen = false}
          />
        {/if}
        <div class="mapping-list">
          {#each draft.models.mappings as mapping, index}
            <div class="mapping-row"><input bind:value={mapping.from} placeholder="客户端模型" /><ArrowRight class="mapping-arrow" size={17} /><EditableCombobox bind:value={mapping.to} options={upstreamModelOptions} placeholder="上游模型" ariaLabel="上游模型" /><button class="icon" aria-label="删除模型映射" on:click={() => removeMapping(index)}><X size={18} /></button></div>
          {/each}
          <button class="quiet compact" on:click={addMapping}>添加自定义映射</button>
        </div>
        <label>排除模型（每行一个，支持 *）<textarea class="small-area" bind:value={excludedText} placeholder={'gpt-4*\n*-preview'}></textarea></label>
      </div>
      <div class="drawer-foot">{#if editingIndex >= 0}<button class="danger-button drawer-action" on:click={removeProvider}>删除</button>{/if}<span></span><button class="quiet drawer-action" on:click={() => drawerOpen = false}>取消</button><button class="primary drawer-action" on:click={saveDrawer}>保存</button></div>
    </aside>
  {/if}

  {#if extractorTemplateModalOpen}
    <button class="modal-backdrop" aria-label="关闭添加模板弹窗" on:click={() => extractorTemplateModalOpen = false}></button>
    <dialog open class="template-source-modal" aria-labelledby="template-source-title">
      <header class="json-modal-head">
        <h2 id="template-source-title">添加提取器模板</h2>
        <button class="icon" aria-label="关闭添加模板弹窗" on:click={() => extractorTemplateModalOpen = false}><X size={20} /></button>
      </header>
      <div class="template-source-body">
        <label>模板来源
          <select bind:value={extractorTemplateSource}>
            <option value="__blank__">空白自定义模板</option>
            {#each settings.extractor_builtins || [] as builtin}
              <option value={builtin.id}>{builtin.name}</option>
            {/each}
          </select>
        </label>
        <p>内置模板会复制为新的独立模板，可以自由修改，不会影响内置版本。</p>
      </div>
      <footer class="json-modal-foot">
        <span></span><span></span>
        <button class="quiet modal-action" on:click={() => extractorTemplateModalOpen = false}>取消</button>
        <button class="primary modal-action" on:click={addExtractorTemplate}>创建模板</button>
      </footer>
    </dialog>
  {/if}

  {#if advancedPriorityHelpOpen}
    <button class="modal-backdrop" aria-label="关闭高级优先级帮助" on:click={() => advancedPriorityHelpOpen = false}></button>
    <dialog open class="template-source-modal priority-help-modal" aria-labelledby="priority-help-title">
      <header class="json-modal-head">
        <h2 id="priority-help-title">高级优先级公式</h2>
        <button class="icon" aria-label="关闭高级优先级帮助" on:click={() => advancedPriorityHelpOpen = false}><X size={20} /></button>
      </header>
      <div class="priority-help-body">
        <p>公式是一个 JavaScript 表达式，必须返回有限数字。数值越大越优先；会话粘性只在有效优先级完全相同时生效。</p>
        <h3>可用变量</h3>
        <pre>provider.id
provider.name
provider.displayName
provider.baseUrl
provider.priority
provider.enabled
provider.websockets

extractor.enabled
extractor.params
extractor.status
extractor.result
extractor.data
extractor.error
extractor.updatedAt
extractor.errorAt</pre>
        <h3>示例</h3>
        <pre>provider.priority +
  1 / (extractor.result?.keyMultiplier || Infinity)</pre>
        <p><code>extractor.result</code> 是第一条提取结果；只有模板确实返回多条结果时才需要使用 <code>extractor.data</code> 数组。提取处于 loading 时不会触发优先级重算。</p>
        <p>公式在受限 QuickJS 环境中运行，没有网络、文件或环境变量 API。单次执行限制为 5ms，错误时回退到 <code>provider.priority</code>。</p>
      </div>
      <footer class="json-modal-foot">
        <span></span><span></span><span></span>
        <button class="primary modal-action" on:click={() => advancedPriorityHelpOpen = false}>知道了</button>
      </footer>
    </dialog>
  {/if}

  {#if providerJsonModalOpen}
    <button class="modal-backdrop" aria-label="关闭提供商 JSON 弹窗" on:click={() => providerJsonModalOpen = false}></button>
    <dialog open class="json-modal" aria-labelledby="provider-json-title">
      <header class="json-modal-head">
        <h2 id="provider-json-title">{providerJsonMode === 'import' ? '导入提供商 JSON' : '导出提供商 JSON'}</h2>
        <button class="icon" aria-label="关闭提供商 JSON 弹窗" on:click={() => providerJsonModalOpen = false}><X size={20} /></button>
      </header>
      <div
        class:dragging={providerJsonDragging}
        class="json-drop-area"
        role="group"
        aria-label="提供商 JSON 编辑区"
        on:dragenter|preventDefault={() => { if (providerJsonMode === 'import') providerJsonDragging = true }}
        on:dragover|preventDefault={() => { if (providerJsonMode === 'import') providerJsonDragging = true }}
        on:dragleave={() => providerJsonDragging = false}
        on:drop|preventDefault={(event) => { if (providerJsonMode === 'import') dropProviderJson(event) }}
      >
        <textarea
          class="json-editor"
          bind:value={providerJsonText}
          readonly={providerJsonMode === 'export'}
          spellcheck="false"
          autocomplete="off"
          placeholder={providerJsonMode === 'import' ? '粘贴 JSON 或拖入文件' : ''}
        ></textarea>
      </div>
      <footer class="json-modal-foot">
        {#if providerJsonMode === 'import'}
          <button class="quiet modal-action icon-text-button" on:click={chooseProviderJsonFile}><Upload size={15} />选择文件</button>
        {:else}
          <span></span>
        {/if}
        <span></span>
        <button class="quiet modal-action" on:click={() => providerJsonModalOpen = false}>{providerJsonMode === 'import' ? '取消' : '关闭'}</button>
        {#if providerJsonMode === 'import'}
          <button class="primary modal-action" disabled={!providerJsonText.trim()} on:click={applyProviderJsonImport}>新建提供商</button>
        {:else}
          <button class="primary modal-action icon-text-button" disabled={!providerJsonText.trim()} on:click={downloadProviderJson}><Download size={15} />下载 JSON</button>
        {/if}
      </footer>
    </dialog>
  {/if}

  {#if inFlightModalOpen}
    <button class="modal-backdrop" aria-label="关闭进行中请求弹窗" on:click={closeInFlightModal}></button>
    <dialog open class="in-flight-modal" aria-labelledby="in-flight-title">
      <header class="json-modal-head">
        <div>
          <h2 id="in-flight-title">进行中请求</h2>
          <span>{inFlightRequests.length} 个活动请求</span>
        </div>
        <button class="icon" aria-label="关闭进行中请求弹窗" on:click={closeInFlightModal}><X size={20} /></button>
      </header>
      <div class="in-flight-list">
        {#if loadingInFlight}
          <div class="empty"><LoaderCircle class="spin-icon" size={18} />正在读取…</div>
        {:else}
          {#each inFlightRequests as request (request.id)}
            <div class="in-flight-row">
              <div class="in-flight-id"><strong>#{request.id}</strong><span>{inFlightTransportLabel(request.transport)}</span></div>
              <div class="in-flight-main">
                <strong>{request.model || '未识别模型'}</strong>
                <span>{inFlightPhaseLabel(request.current_attempt?.phase || request.phase)} · {providerNameById[request.current_attempt?.provider_id || request.provider_id] || request.current_attempt?.provider_id || request.provider_id || '尚未选择提供商'}</span>
              </div>
              <div class="in-flight-attempt">
                <span>上游调用</span>
                <strong>{request.current_attempt ? `#${request.current_attempt.attempt}` : '—'}</strong>
                {#if request.completed_attempts}<small>已完成 {request.completed_attempts}</small>{/if}
              </div>
              <div class="in-flight-elapsed"><span>持续</span><strong>{formatElapsed(request.elapsed_ms)}</strong></div>
              <button class="danger-button compact icon-text-button" disabled={request.cancel_requested || cancellingRequestId === request.id} on:click={() => cancelInFlightRequest(request.id)}>
                {#if cancellingRequestId === request.id}<LoaderCircle class="spin-icon" size={15} />{:else}<X size={15} />{/if}
                {request.cancel_requested ? '中断中' : '中断'}
              </button>
            </div>
          {:else}
            <div class="empty">当前没有进行中的请求</div>
          {/each}
        {/if}
      </div>
      <footer class="in-flight-modal-foot">
        <button class="quiet modal-action" on:click={closeInFlightModal}>关闭</button>
      </footer>
    </dialog>
  {/if}

  {#if debugCaptureModalOpen && debugCapture}
    <button class="modal-backdrop" aria-label="关闭调试消息弹窗" on:click={() => debugCaptureModalOpen = false}></button>
    <dialog open class="debug-modal" aria-labelledby="debug-message-title">
      <header class="json-modal-head">
        <h2 id="debug-message-title">{debugCapture.transport === 'extractor' ? '提取器完整调试信息' : `请求 #${debugCapture.request_id} 完整消息`}</h2>
        <button class="icon" aria-label="关闭调试消息弹窗" on:click={() => debugCaptureModalOpen = false}><X size={20} /></button>
      </header>
      <div class="debug-modal-body">
        <nav class="debug-message-nav" aria-label="消息列表">
          {#each debugCapture.messages || [] as message, index}
            <button class:active={debugMessageIndex === index} title={`${debugDirectionLabel(message.direction)} · ${message.provider || debugCapture.transport}`} on:click={() => debugMessageIndex = index}>
              <span>#{message.sequence}</span>
              <strong>{debugDirectionLabel(message.direction)}</strong>
              <small>{message.provider ? `${message.provider} · ` : ''}{debugKindLabel(message.kind)}{message.status ? ` · HTTP ${message.status}` : ''}</small>
            </button>
          {/each}
        </nav>
        <section class="debug-message-view">
          {#if selectedDebugMessage}
            <header>
              <strong>{debugDirectionLabel(selectedDebugMessage.direction)}</strong>
              <span>{debugKindLabel(selectedDebugMessage.kind)}</span>
              {#if selectedDebugMessage.status}<span>HTTP {selectedDebugMessage.status}</span>{/if}
              <span>{selectedDebugMessage.encoding}</span>
              <span>{selectedDebugMessage.captured_bytes.toLocaleString()} / {selectedDebugMessage.original_bytes.toLocaleString()} bytes</span>
              {#if selectedDebugMessage.truncated}<span class="danger">已截断</span>{/if}
            </header>
            <pre>{formatDebugBody(selectedDebugMessage)}</pre>
          {:else}
            <div class="empty">没有捕获到消息体</div>
          {/if}
        </section>
      </div>
      <footer class="debug-modal-foot">
        <span>{debugCapture.captured_bytes.toLocaleString()} / {debugCapture.max_bytes.toLocaleString()} bytes{debugCapture.truncated ? ' · 已截断' : ''}</span>
        <button class="quiet modal-action" on:click={() => debugCaptureModalOpen = false}>关闭</button>
        <button class="primary modal-action icon-text-button" on:click={downloadDebugCapture}><Download size={15} />下载 JSON</button>
      </footer>
    </dialog>
  {/if}
{/if}
