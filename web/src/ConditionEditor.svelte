<script>
  import { CircleQuestionMark, Plus, X } from '@lucide/svelte'
  import ConditionEditor from './ConditionEditor.svelte'

  export let condition
  export let onChange = () => {}
  export let onRemove = null
  let javascriptHelpOpen = false

  const fields = [
    ['http.status', 'HTTP 状态码'],
    ['http.body', 'HTTP 响应体'],
    ['http.header.', 'HTTP Header'],
    ['provider.name', '提供商名称'],
    ['provider.base_url', '提供商 Base URL'],
    ['provider.priority', '提供商优先级'],
    ['request.model', '请求模型'],
    ['request.stream', '是否流式'],
    ['attempt', '当前尝试次数'],
    ['timeout', '是否超时'],
    ['error.kind', '错误种类'],
    ['error.code', '错误 Code'],
    ['error.type', '错误 Type'],
    ['error.message', '错误消息']
  ]
  const operators = [
    ['eq', '等于'], ['ne', '不等于'], ['in', '属于列表'], ['not_in', '不属于列表'],
    ['contains', '包含'], ['starts_with', '开头为'], ['ends_with', '结尾为'],
    ['gt', '>'], ['gte', '≥'], ['lt', '<'], ['lte', '≤'], ['exists', '存在']
  ]

  $: kind = condition === true ? 'true' : condition === false ? 'false' : condition?.all ? 'all' : condition?.any ? 'any' : condition?.javascript !== undefined ? 'javascript' : 'predicate'
  $: isGroup = kind === 'all' || kind === 'any'
  $: children = kind === 'all' ? condition.all : kind === 'any' ? condition.any : []
  $: fieldChoice = condition?.field?.startsWith('http.header.') ? 'http.header.' : condition?.field

  function predicate() {
    return { field: 'http.status', op: 'in', value: [429, 500, 502, 503, 504] }
  }

  function javascript() {
    return { javascript: 'ctx.http.status === 429 || ctx.timeout' }
  }

  function setKind(nextKind) {
    if (nextKind === 'predicate') condition = predicate()
    else if (nextKind === 'javascript') condition = javascript()
    else if (nextKind === 'true') condition = true
    else if (nextKind === 'false') condition = false
    else condition = { [nextKind]: [predicate()] }
    onChange(condition)
  }

  function changed() {
    condition = { ...condition }
    onChange(condition)
  }

  function setOperator(nextOperator) {
    condition.op = nextOperator
    if (['in', 'not_in'].includes(nextOperator)) {
      if (!Array.isArray(condition.value)) condition.value = condition.value == null ? [] : [condition.value]
    } else if (nextOperator !== 'exists' && Array.isArray(condition.value)) {
      condition.value = condition.value[0] ?? ''
    }
    changed()
  }

  function setField(value) {
    condition.field = value
    changed()
  }

  function setHeaderName(value) {
    condition.field = `http.header.${value.trim()}`
    changed()
  }

  function childChanged(index, next) {
    const list = [...children]
    list[index] = next
    condition = { [kind]: list }
    onChange(condition)
  }

  function addChild(childKind) {
    const child = childKind === 'predicate' ? predicate() : childKind === 'javascript' ? javascript() : childKind === 'true' ? true : childKind === 'false' ? false : { [childKind]: [predicate()] }
    condition = { [kind]: [...children, child] }
    onChange(condition)
  }

  function removeChild(index) {
    condition = { [kind]: children.filter((_, itemIndex) => itemIndex !== index) }
    onChange(condition)
  }

  function valueText(value) {
    if (Array.isArray(value)) return value.join(', ')
    if (value === true) return 'true'
    if (value === false) return 'false'
    return value ?? ''
  }

  function parseScalar(value) {
    const trimmed = value.trim()
    if (trimmed === 'true') return true
    if (trimmed === 'false') return false
    if (/^-?\d+(\.\d+)?$/.test(trimmed)) return Number(trimmed)
    return trimmed
  }

  function setValue(raw) {
    condition.value = ['in', 'not_in'].includes(condition.op)
      ? raw.split(',').map(parseScalar).filter((value) => value !== '')
      : parseScalar(raw)
    changed()
  }

  function setJavascript(value) {
    condition.javascript = value
    changed()
  }
  function handleWindowKeydown(event) {
    if (event.key === 'Escape' && javascriptHelpOpen) {
      event.preventDefault()
      javascriptHelpOpen = false
    }
  }
</script>

<svelte:window on:keydown|capture={handleWindowKeydown} />

<div class="condition-node" class:group={isGroup}>
  <div class="condition-line" class:javascript={kind === 'javascript'}>
    <select value={kind} on:change={(event) => setKind(event.currentTarget.value)}>
      <option value="predicate">条件</option>
      <option value="javascript">JavaScript</option>
      <option value="all">全部满足 AND</option>
      <option value="any">任一满足 OR</option>
      <option value="true">恒真</option>
      <option value="false">恒假</option>
    </select>
    {#if kind === 'predicate'}
      <div class="field-picker">
        <select value={fieldChoice} on:change={(event) => setField(event.currentTarget.value)}>
          {#each fields as field}<option value={field[0]}>{field[1]}</option>{/each}
        </select>
        {#if fieldChoice === 'http.header.'}<input value={condition.field.slice('http.header.'.length)} on:input={(event) => setHeaderName(event.currentTarget.value)} placeholder="Header 名称" />{/if}
      </div>
      <select value={condition.op} on:change={(event) => setOperator(event.currentTarget.value)}>
        {#each operators as operator}<option value={operator[0]}>{operator[1]}</option>{/each}
      </select>
      {#if condition.op !== 'exists'}
        <input value={valueText(condition.value)} on:input={(event) => setValue(event.currentTarget.value)} placeholder={['in', 'not_in'].includes(condition.op) ? '逗号分隔' : '值'} />
      {/if}
    {:else if kind === 'javascript'}
      <textarea class="javascript-editor" value={condition.javascript} on:input={(event) => setJavascript(event.currentTarget.value)} spellcheck="false" autocomplete="off" aria-label="JavaScript 条件表达式"></textarea>
      <button class="javascript-help" aria-label="查看 JavaScript 条件编写帮助" title="编写帮助" on:click={() => javascriptHelpOpen = true}><CircleQuestionMark size={17} /></button>
    {:else if isGroup}
      <span class="group-label">{kind === 'all' ? '下列条件全部满足' : '下列条件任一满足'}</span>
      <button class="mini" on:click={() => addChild('predicate')}><Plus size={13} />条件</button>
      <button class="mini" on:click={() => addChild('javascript')}><Plus size={13} />JS</button>
      <button class="mini" on:click={() => addChild('all')}><Plus size={13} />AND</button>
      <button class="mini" on:click={() => addChild('any')}><Plus size={13} />OR</button>
      <button class="mini" on:click={() => addChild('true')}><Plus size={13} />恒真</button>
      <button class="mini" on:click={() => addChild('false')}><Plus size={13} />恒假</button>
    {:else}
      <span class="constant-label">{kind === 'true' ? '始终匹配' : '永不匹配'}</span>
    {/if}
    {#if onRemove}<button class="remove" aria-label="删除条件" on:click={onRemove}><X size={17} /></button>{/if}
  </div>

  {#if isGroup}
    <div class="children">
      {#each children as child, index}
        <ConditionEditor condition={child} onChange={(next) => childChanged(index, next)} onRemove={() => removeChild(index)} />
      {:else}
        <div class="empty-group">至少添加一个条件</div>
      {/each}
    </div>
  {/if}

  {#if javascriptHelpOpen}
    <button class="javascript-help-backdrop" aria-label="关闭 JavaScript 条件帮助" on:click={() => javascriptHelpOpen = false}></button>
    <dialog open class="javascript-help-modal" aria-labelledby="javascript-help-title">
      <header>
        <div><h2 id="javascript-help-title">JavaScript 条件编写帮助</h2><p>填写一个同步表达式，结果必须是 <code>true</code> 或 <code>false</code>。</p></div>
        <button class="help-close" aria-label="关闭 JavaScript 条件帮助" on:click={() => javascriptHelpOpen = false}><X size={20} /></button>
      </header>
      <div class="javascript-help-body">
        <section>
          <h3>示例</h3>
          <pre>ctx.http.status === 429 ||
(ctx.timeout && ctx.attempt &lt; 3) ||
ctx.error.message?.includes('overloaded')</pre>
        </section>
        <section>
          <h3>可用字段</h3>
          <div class="field-grid">
            <code>ctx.http.status</code><span>HTTP 状态码或 null</span>
            <code>ctx.http.body</code><span>上游响应体或 null</span>
            <code>ctx.http.headers</code><span>Header 对象，名称为小写</span>
            <code>ctx.provider.id</code><span>提供商 UUID</span>
            <code>ctx.provider.name</code><span>提供商名称</span>
            <code>ctx.provider.base_url</code><span>提供商 Base URL</span>
            <code>ctx.provider.priority</code><span>有符号优先级</span>
            <code>ctx.request.model</code><span>客户端请求模型</span>
            <code>ctx.request.stream</code><span>是否为流式请求</span>
            <code>ctx.attempt</code><span>当前提供商尝试次数</span>
            <code>ctx.timeout</code><span>是否为超时错误</span>
            <code>ctx.error.kind</code><span>timeout、connect、network、http 等</span>
            <code>ctx.error.code</code><span>上游错误 Code 或 null</span>
            <code>ctx.error.type</code><span>上游错误 Type 或 null</span>
            <code>ctx.error.message</code><span>错误消息或 null</span>
          </div>
        </section>
        <section>
          <h3>可用 JavaScript 内建</h3>
          <p>可以使用 <code>Object</code>、<code>Array</code>、<code>String</code>、<code>Number</code>、<code>Math</code>、<code>JSON</code>、<code>RegExp</code>、<code>Date</code>、<code>Map</code>、<code>Set</code>、TypedArray、<code>Reflect</code>、<code>Proxy</code>、<code>BigInt</code>，以及可选链、空值合并和箭头函数等现代语法。</p>
          <p>这不是浏览器或 Node.js 环境，因此没有 <code>fetch</code>、<code>console</code>、定时器、<code>require</code>、文件、进程或环境变量 API。</p>
        </section>
        <section>
          <h3>限制</h3>
          <p><code>ctx</code> 及其子对象均为只读。脚本不能访问文件、网络或环境变量，也不支持异步操作；单次执行限制为 5ms、64MiB 内存和 256KiB 栈。语法错误、运行异常、超限或非布尔返回值均按“不匹配”处理并写入日志。</p>
        </section>
      </div>
      <footer><button class="help-done" on:click={() => javascriptHelpOpen = false}>知道了</button></footer>
    </dialog>
  {/if}
</div>

<style>
  .condition-node { width: 100%; }
  .condition-node.group { border-left: 2px solid #deded8; padding-left: 12px; }
  .condition-line { display: grid; grid-template-columns: 150px minmax(140px, 1fr) 130px minmax(120px, 1fr) auto; align-items: center; gap: 7px; }
  .condition-line select, .condition-line input, .condition-line textarea { width: 100%; min-width: 0; border: 1px solid #dcdcd7; background: white; border-radius: 7px; padding: 7px 8px; font: inherit; font-size: 12px; }
  .field-picker { display: flex; flex-direction: column; gap: 5px; }
  .condition-node.group > .condition-line { grid-template-columns: 150px 1fr repeat(6, auto) auto; }
  .condition-line.javascript { grid-template-columns: 150px minmax(0, 1fr) auto auto; align-items: start; }
  .javascript-editor { min-height: 82px; resize: vertical; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace !important; line-height: 1.5; }
  .javascript-help, .help-close { border: 0; background: transparent; color: #777; padding: 7px; display: grid; place-items: center; }
  .javascript-help:hover, .help-close:hover { color: #111; background: #f0f0ed; border-radius: 7px; }
  .group-label, .constant-label { color: #777; font-size: 12px; }
  .children { display: flex; flex-direction: column; gap: 9px; margin-top: 10px; }
  .mini { border: 1px solid #deded9; background: white; border-radius: 6px; padding: 6px 8px; color: #555; font-size: 11px; display: inline-flex; align-items: center; gap: 3px; }
  .remove { border: 0; background: transparent; color: #999; padding: 5px; display: grid; place-items: center; }
  .empty-group { color: #a33; font-size: 12px; padding: 5px; }
  .javascript-help-backdrop { position: fixed; inset: 0; z-index: 40; width: 100%; height: 100%; padding: 0; border: 0; background: rgba(0, 0, 0, .28); }
  .javascript-help-modal { position: fixed; z-index: 41; top: 50%; left: 50%; width: min(760px, calc(100vw - 32px)); max-width: none; max-height: calc(100vh - 32px); margin: 0; padding: 0; transform: translate(-50%, -50%); overflow: hidden; border: 1px solid #deded9; border-radius: 8px; background: #fbfbf9; color: #171717; box-shadow: 0 24px 80px rgba(0, 0, 0, .18); }
  .javascript-help-modal > header { min-height: 64px; padding: 12px 14px 12px 18px; display: flex; align-items: flex-start; justify-content: space-between; gap: 16px; border-bottom: 1px solid #e5e5e1; background: white; }
  .javascript-help-modal h2 { margin: 0; font-size: 17px; }
  .javascript-help-modal header p { margin: 5px 0 0; color: #777; font-size: 12px; }
  .javascript-help-body { max-height: calc(100vh - 190px); padding: 18px; overflow: auto; display: flex; flex-direction: column; gap: 20px; }
  .javascript-help-body section { display: flex; flex-direction: column; gap: 8px; }
  .javascript-help-body h3 { margin: 0; font-size: 13px; }
  .javascript-help-body p { margin: 0; color: #555; font-size: 12px; line-height: 1.7; }
  .javascript-help-body pre { margin: 0; padding: 12px; overflow: auto; border: 1px solid #e2e2dd; border-radius: 8px; background: #f3f3f0; font-size: 12px; line-height: 1.55; }
  .field-grid { display: grid; grid-template-columns: minmax(190px, auto) minmax(0, 1fr); border: 1px solid #e2e2dd; border-radius: 8px; overflow: hidden; }
  .field-grid > * { min-width: 0; padding: 8px 10px; border-bottom: 1px solid #ecece8; font-size: 12px; }
  .field-grid > :nth-last-child(-n + 2) { border-bottom: 0; }
  .field-grid code { background: #f5f5f2; color: #333; }
  .field-grid span { color: #666; }
  .javascript-help-modal > footer { min-height: 58px; padding: 9px 14px; display: flex; justify-content: flex-end; align-items: center; border-top: 1px solid #e5e5e1; background: white; }
  .help-done { min-width: 104px; height: 40px; padding: 0 14px; border: 0; border-radius: 8px; background: #242424; color: white; }
  @media (max-width: 850px) {
    .condition-line, .condition-node.group > .condition-line { grid-template-columns: 1fr 1fr; }
    .condition-line.javascript { grid-template-columns: 1fr auto; }
    .condition-line.javascript > select, .condition-line.javascript > textarea { grid-column: 1 / -1; }
    .condition-line input { grid-column: 1 / -1; }
    .javascript-help-modal { width: calc(100vw - 20px); max-height: calc(100vh - 20px); }
    .field-grid { grid-template-columns: 1fr; }
    .field-grid > :nth-last-child(2) { border-bottom: 1px solid #ecece8; }
  }
</style>
