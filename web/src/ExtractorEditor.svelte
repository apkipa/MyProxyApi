<script>
  import { Activity, Bug, CircleQuestionMark, X } from '@lucide/svelte'
  import SecretInput from './SecretInput.svelte'

  export let extractor
  export let templates = []
  export let testing = false
  export let debugAvailable = false
  export let onChange = () => {}
  export let onTest = () => {}
  export let onDebug = () => {}

  const builtinParameters = new Map([
    ['baseUrl', '提供商 Base URL'],
    ['apiKey', '提供商 API Key'],
    ['providerId', '提供商 UUID'],
    ['providerName', '提供商显示名称'],
    ['proxyUrl', '提供商代理地址']
  ])
  const defaultScript = `({
  request: {
    url: \`\${params.baseUrl}/user/balance\`,
    method: "GET",
    headers: {
      "Authorization": \`Bearer \${params.apiKey}\`
    }
  },
  extractor(response, meta) {
    if (!meta.ok) return { isValid: false, invalidMessage: \`HTTP \${meta.status}\` };
    const balance = response.balance ?? response.data?.balance;
    return {
      isValid: meta.ok,
      balance: balance == null ? undefined : Number(balance),
      unit: "USD"
    };
  }
})`

  let helpOpen = false
  $: selectedMode = extractor?.template_id || '__custom__'
  $: selectedTemplate = templates.find((template) => template.id === extractor?.template_id)
  $: activeScript = selectedTemplate?.script || extractor?.script || ''
  $: parameterNames = extractParameterNames(activeScript)
  $: builtinNames = parameterNames.filter((name) => builtinParameters.has(name))
  $: extraNames = parameterNames.filter((name) => !builtinParameters.has(name))

  function changed() {
    extractor = {
      enabled: false,
      template_id: '',
      script: '',
      params: {},
      timeout_seconds: 10,
      ...extractor,
      params: { ...(extractor?.params || {}) }
    }
    onChange(extractor)
  }

  function setMode(value) {
    extractor.template_id = value === '__custom__' ? '' : value
    if (value === '__custom__' && !extractor.script?.trim()) extractor.script = defaultScript
    changed()
  }

  function setParam(name, value) {
    extractor.params ||= {}
    extractor.params[name] = value
    changed()
  }

  function extractParameterNames(source) {
    const names = new Set()
    for (const match of source.matchAll(/\bparams\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)/g)) names.add(match[1])
    for (const match of source.matchAll(/\bparams\s*\[\s*["']([A-Za-z_][A-Za-z0-9_]*)["']\s*\]/g)) names.add(match[1])
    return [...names].sort((left, right) => left.localeCompare(right))
  }

  function isSecret(name) {
    return /(key|token|secret|password|credential)/i.test(name)
  }
  function handleWindowKeydown(event) {
    if (event.key === 'Escape' && helpOpen) {
      event.preventDefault()
      helpOpen = false
    }
  }
</script>

<svelte:window on:keydown|capture={handleWindowKeydown} />

<section class="extractor-editor">
  <div class="subhead">
    <div><h3>信息提取器</h3><p>在后台查询并缓存余额、Key 倍率等提供商信息。</p></div>
    <button type="button" class:checked={extractor.enabled} class="switch" aria-label="启用信息提取器" aria-pressed={extractor.enabled} on:click={() => { extractor.enabled = !extractor.enabled; changed() }}><span></span></button>
  </div>

  {#if extractor.enabled}
    <div class="extractor-grid">
      <label>脚本来源
        <select value={selectedMode} on:change={(event) => setMode(event.currentTarget.value)}>
          {#each templates as template}<option value={template.id}>{template.name}</option>{/each}
          <option value="__custom__">自定义 JavaScript</option>
        </select>
      </label>
      <label>查询超时（秒）<input type="number" min="1" max="300" bind:value={extractor.timeout_seconds} on:change={changed} /></label>
    </div>

    {#if selectedMode === '__custom__'}
      <label>提取器脚本
        <div class="script-field">
          <textarea class="script-editor" bind:value={extractor.script} on:input={changed} spellcheck="false" autocomplete="off"></textarea>
          <button class="help-button" aria-label="查看提取器脚本帮助" title="编写帮助" on:click={() => helpOpen = true}><CircleQuestionMark size={18} /></button>
        </div>
      </label>
    {:else}
      <div class="template-note"><span>模板参数会从脚本中的 <code>params.xxx</code> 自动识别。</span><button class="help-button inline" aria-label="查看提取器脚本帮助" title="编写帮助" on:click={() => helpOpen = true}><CircleQuestionMark size={17} /></button></div>
    {/if}

    {#if builtinNames.length}
      <div class="parameter-summary"><strong>自动使用提供商参数</strong><div>{#each builtinNames as name}<span title={builtinParameters.get(name)}>{name}</span>{/each}</div></div>
    {/if}

    {#if extraNames.length}
      <div class="extra-parameters">
        <strong>模板额外参数</strong>
        {#each extraNames as name}
          <label>{name}
            {#if isSecret(name)}
              <SecretInput value={extractor.params?.[name] || ''} onChange={(value) => setParam(name, value)} placeholder={`输入 ${name}`} />
            {:else}
              <input value={extractor.params?.[name] || ''} on:input={(event) => setParam(name, event.currentTarget.value)} placeholder={`输入 ${name}`} />
            {/if}
          </label>
        {/each}
      </div>
    {/if}

    <div class="test-actions">
      <button class="quiet test-button" disabled={testing || !activeScript.trim()} on:click={onTest}><Activity size={15} />{testing ? '正在测试…' : '测试提取器'}</button>
      {#if debugAvailable}<button class="quiet debug-button" on:click={onDebug}><Bug size={15} />查看调试信息</button>{/if}
    </div>
  {/if}
</section>

{#if helpOpen}
  <button class="help-backdrop" aria-label="关闭提取器帮助" on:click={() => helpOpen = false}></button>
  <dialog open class="help-modal" aria-labelledby="extractor-help-title">
    <header><div><h2 id="extractor-help-title">提取器脚本帮助</h2><p>脚本返回包含 <code>request</code> 和 <code>extractor</code> 的对象。</p></div><button class="help-button" aria-label="关闭提取器帮助" on:click={() => helpOpen = false}><X size={20} /></button></header>
    <div class="help-body">
      <section><h3>完整格式</h3><pre>{defaultScript}</pre></section>
      <section><h3>参数</h3><p>使用 <code>params.baseUrl</code>、<code>params.apiKey</code>、<code>params.providerId</code>、<code>params.providerName</code> 和 <code>params.proxyUrl</code> 读取提供商字段。其他 <code>params.xxx</code> 会自动成为额外参数输入框。也支持 <code>params["name"]</code> 写法。</p></section>
      <section><h3>request / requests</h3><p>单请求使用 <code>request</code>；多个具名请求使用 <code>requests</code>，系统会并行发送。每项支持 <code>url</code>、<code>method</code>、<code>headers</code>、可选 <code>body</code> 和 <code>optional</code>。可选请求发生传输错误时不会中止其他请求。</p></section>
      <section><h3>extractor(response, meta)</h3><p>单请求时参数保持原格式；多请求时通过 <code>responses.name</code> 和 <code>meta.name</code> 读取对应结果。<code>meta</code> 包含 <code>status</code>、<code>ok</code>、<code>headers</code>、<code>text</code>，可选请求传输失败时还包含 <code>error</code>。</p></section>
      <section><h3>返回字段</h3><div class="result-fields"><code>isValid</code><span>账户是否有效</span><code>invalidMessage</code><span>无效原因</span><code>balance</code><span>余额</span><code>keyMultiplier</code><span>Key 倍率</span><code>remaining</code><span>剩余额度</span><code>used / total</code><span>已用与总额度</span><code>unit</code><span>USD、CNY、次等单位</span><code>planName / extra</code><span>套餐与额外展示文本</span></div><p>也可以返回对象数组表示多项额度；未知字段会保留在内存缓存中并通过管理 API 返回。</p></section>
      <section><h3>限制</h3><p>JavaScript 仅有标准 ECMAScript 内建，不提供 fetch、文件、进程或环境变量 API。HTTP 请求由 Rust 执行；具名请求最多 8 项，解压后的响应体总计最多 8MiB。脚本执行限制为 20ms、64MiB 内存和 256KiB 栈，缓存结果最多 100 项/256KiB。</p></section>
    </div>
    <footer><button class="primary done-button" on:click={() => helpOpen = false}>知道了</button></footer>
  </dialog>
{/if}

<style>
  .extractor-editor { padding-top: 4px; display: flex; flex-direction: column; gap: 14px; border-top: 1px solid #e6e6e1; }
  .subhead { display: flex; align-items: start; justify-content: space-between; padding-top: 16px; }
  .subhead h3 { margin: 0 0 4px; font-size: 15px; }
  .subhead p { margin: 0; color: #858585; font-size: 13px; }
  .switch { width: 38px; height: 22px; padding: 2px; border: 0; border-radius: 20px; background: #d2d2ce; transition: .18s; }
  .switch span { display: block; width: 18px; height: 18px; border-radius: 50%; background: white; box-shadow: 0 1px 3px rgba(0,0,0,.2); transition: .18s; }
  .switch.checked { background: #222; }
  .switch.checked span { transform: translateX(16px); }
  .extractor-grid { display: grid; grid-template-columns: minmax(0, 1fr) 160px; gap: 12px; }
  label { display: block; color: #555; font-size: 13px; }
  label input, label select, label textarea, label :global(.secret-field) { margin-top: 7px; }
  input, select, textarea { width: 100%; border: 1px solid #dcdcd7; background: white; border-radius: 9px; padding: 10px 11px; outline: none; color: #222; font: inherit; }
  .script-field { position: relative; margin-top: 7px; }
  .script-editor { min-height: 260px; margin: 0; padding-right: 42px; resize: vertical; font: 12px/1.55 "SFMono-Regular", Consolas, monospace; }
  .help-button { width: 34px; height: 34px; padding: 0; display: grid; place-items: center; border: 0; border-radius: 7px; background: transparent; color: #777; }
  .help-button:hover { color: #222; background: #f1f1ee; }
  .script-field > .help-button { position: absolute; top: 5px; right: 5px; }
  .help-button.inline { width: 28px; height: 28px; }
  .template-note { min-height: 42px; padding: 8px 10px; display: flex; align-items: center; justify-content: space-between; gap: 8px; border: 1px solid #e2e2dd; border-radius: 8px; color: #777; background: #f8f8f6; font-size: 12px; }
  .parameter-summary, .extra-parameters { display: flex; flex-direction: column; gap: 9px; }
  .parameter-summary > strong, .extra-parameters > strong { color: #666; font-size: 12px; }
  .parameter-summary > div { display: flex; flex-wrap: wrap; gap: 6px; }
  .parameter-summary span { padding: 4px 7px; border-radius: 6px; color: #555; background: #efefeb; font: 11px "SFMono-Regular", Consolas, monospace; }
  .extra-parameters { padding: 12px; border: 1px solid #e2e2dd; border-radius: 9px; background: #fafaf8; }
  .test-button { min-height: 40px; display: inline-flex; align-items: center; justify-content: center; gap: 6px; border: 1px solid #deded9; border-radius: 8px; background: white; color: #444; }
  .test-actions { display: grid; grid-template-columns: 1fr auto; gap: 8px; }
  .debug-button { min-height: 40px; display: inline-flex; align-items: center; justify-content: center; gap: 6px; white-space: nowrap; }
  .help-backdrop { position: fixed; inset: 0; z-index: 40; width: 100%; height: 100%; padding: 0; border: 0; background: rgba(0,0,0,.28); }
  .help-modal { position: fixed; z-index: 41; top: 50%; left: 50%; width: min(780px, calc(100vw - 32px)); max-width: none; max-height: calc(100vh - 32px); margin: 0; padding: 0; display: grid; grid-template-rows: auto minmax(0, 1fr) auto; transform: translate(-50%, -50%); overflow: hidden; border: 1px solid #deded9; border-radius: 8px; background: #fbfbf9; color: #171717; box-shadow: 0 24px 80px rgba(0,0,0,.18); }
  .help-modal > header { min-height: 64px; padding: 12px 14px 12px 18px; display: flex; align-items: flex-start; justify-content: space-between; gap: 16px; border-bottom: 1px solid #e5e5e1; background: white; }
  .help-modal h2 { margin: 0; font-size: 17px; }
  .help-modal header p { margin: 5px 0 0; color: #777; font-size: 12px; }
  .help-body { min-height: 0; padding: 18px; overflow: auto; display: flex; flex-direction: column; gap: 20px; }
  .help-body section { display: flex; flex-direction: column; gap: 8px; }
  .help-body h3 { margin: 0; font-size: 13px; }
  .help-body p { margin: 0; color: #555; font-size: 12px; line-height: 1.7; }
  .help-body pre { margin: 0; padding: 12px; overflow: auto; border: 1px solid #e2e2dd; border-radius: 8px; background: #f3f3f0; font: 11px/1.55 "SFMono-Regular", Consolas, monospace; }
  .result-fields { display: grid; grid-template-columns: minmax(150px, auto) minmax(0, 1fr); border: 1px solid #e2e2dd; border-radius: 8px; overflow: hidden; }
  .result-fields > * { padding: 8px 10px; border-bottom: 1px solid #ecece8; font-size: 12px; }
  .result-fields > :nth-last-child(-n + 2) { border-bottom: 0; }
  .result-fields code { background: #f5f5f2; }
  .result-fields span { color: #666; }
  .help-modal > footer { min-height: 58px; padding: 9px 14px; display: flex; justify-content: flex-end; align-items: center; border-top: 1px solid #e5e5e1; background: white; }
  .done-button { min-width: 104px; height: 40px; }
  @media (max-width: 700px) { .extractor-grid, .test-actions { grid-template-columns: 1fr; } .help-modal { width: calc(100vw - 20px); max-height: calc(100vh - 20px); } .result-fields { grid-template-columns: 1fr; } }
</style>
