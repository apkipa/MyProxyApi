<script>
  import { Plus, X } from '@lucide/svelte'

  export let condition
  export let onChange = () => {}
  export let onRemove = null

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

  $: kind = condition === true ? 'true' : condition === false ? 'false' : condition?.all ? 'all' : condition?.any ? 'any' : 'predicate'
  $: isGroup = kind === 'all' || kind === 'any'
  $: children = kind === 'all' ? condition.all : kind === 'any' ? condition.any : []
  $: fieldChoice = condition?.field?.startsWith('http.header.') ? 'http.header.' : condition?.field

  function predicate() {
    return { field: 'http.status', op: 'in', value: [429, 500, 502, 503, 504] }
  }

  function setKind(nextKind) {
    if (nextKind === 'predicate') condition = predicate()
    else if (nextKind === 'true') condition = true
    else if (nextKind === 'false') condition = false
    else condition = { [nextKind]: [predicate()] }
    onChange(condition)
  }

  function changed() {
    condition = { ...condition }
    onChange(condition)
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
    const child = childKind === 'predicate' ? predicate() : childKind === 'true' ? true : childKind === 'false' ? false : { [childKind]: [predicate()] }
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
</script>

<div class="condition-node" class:group={isGroup}>
  <div class="condition-line">
    <select value={kind} on:change={(event) => setKind(event.currentTarget.value)}>
      <option value="predicate">条件</option>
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
      <select bind:value={condition.op} on:change={changed}>
        {#each operators as operator}<option value={operator[0]}>{operator[1]}</option>{/each}
      </select>
      {#if condition.op !== 'exists'}
        <input value={valueText(condition.value)} on:input={(event) => setValue(event.currentTarget.value)} placeholder={['in', 'not_in'].includes(condition.op) ? '逗号分隔' : '值'} />
      {/if}
    {:else if isGroup}
      <span class="group-label">{kind === 'all' ? '下列条件全部满足' : '下列条件任一满足'}</span>
      <button class="mini" on:click={() => addChild('predicate')}><Plus size={13} />条件</button>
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
        <svelte:self condition={child} onChange={(next) => childChanged(index, next)} onRemove={() => removeChild(index)} />
      {:else}
        <div class="empty-group">至少添加一个条件</div>
      {/each}
    </div>
  {/if}
</div>

<style>
  .condition-node { width: 100%; }
  .condition-node.group { border-left: 2px solid #deded8; padding-left: 12px; }
  .condition-line { display: grid; grid-template-columns: 150px minmax(140px, 1fr) 130px minmax(120px, 1fr) auto; align-items: center; gap: 7px; }
  .condition-line select, .condition-line input { width: 100%; min-width: 0; border: 1px solid #dcdcd7; background: white; border-radius: 7px; padding: 7px 8px; font: inherit; font-size: 12px; }
  .field-picker { display: flex; flex-direction: column; gap: 5px; }
  .condition-node.group > .condition-line { grid-template-columns: 150px 1fr repeat(5, auto) auto; }
  .group-label, .constant-label { color: #777; font-size: 12px; }
  .children { display: flex; flex-direction: column; gap: 9px; margin-top: 10px; }
  .mini { border: 1px solid #deded9; background: white; border-radius: 6px; padding: 6px 8px; color: #555; font-size: 11px; display: inline-flex; align-items: center; gap: 3px; }
  .remove { border: 0; background: transparent; color: #999; padding: 5px; display: grid; place-items: center; }
  .empty-group { color: #a33; font-size: 12px; padding: 5px; }
  @media (max-width: 850px) {
    .condition-line, .condition-node.group > .condition-line { grid-template-columns: 1fr 1fr; }
    .condition-line input { grid-column: 1 / -1; }
  }
</style>
