<script>
  import { LoaderCircle, RefreshCw, Search } from '@lucide/svelte'

  export let loading = false
  export let models = []
  export let hasFetched = false
  export let existingNames = new Set()
  export let onReload = () => {}
  export let onApply = () => {}
  export let onClose = () => {}

  let search = ''
  let selected = new Set()

  $: filtered = models.filter((model) => model.toLowerCase().includes(search.trim().toLowerCase()))
  $: selectable = filtered.filter((model) => !existingNames.has(model))
  $: allSelected = selectable.length > 0 && selectable.every((model) => selected.has(model))

  function toggle(model) {
    const next = new Set(selected)
    if (next.has(model)) next.delete(model)
    else next.add(model)
    selected = next
  }

  function toggleAll() {
    selected = allSelected ? new Set() : new Set(selectable)
  }

  function apply() {
    const picked = models.filter((model) => selected.has(model) && !existingNames.has(model))
    if (!picked.length) return
    onApply(picked)
    selected = new Set()
  }
</script>

<div class="discovery-panel">
  <div class="discovery-toolbar">
    <div class="search-wrap">
      <Search size={14} />
      <input type="search" bind:value={search} placeholder="搜索模型" />
    </div>
    <button type="button" class="reload" disabled={loading} on:click={onReload}>
      <span class="icon-frame" class:spin={loading}>{#if loading}<LoaderCircle size={14} />{:else}<RefreshCw size={14} />{/if}</span>
      重新加载
    </button>
  </div>

  {#if loading && !models.length}
    <div class="empty">正在获取模型…</div>
  {:else if hasFetched && !models.length}
    <div class="empty">上游未返回模型</div>
  {:else if models.length}
    <div class="batch-row">
      <label><input type="checkbox" checked={allSelected} disabled={!selectable.length} on:change={toggleAll} /> {allSelected ? '清除选择' : '全选'}</label>
      <span>已选 {selected.size} / {models.filter((model) => !existingNames.has(model)).length}</span>
    </div>
    <div class="model-list">
      {#each filtered as model}
        <label class:existing={existingNames.has(model)} class="model-item">
          {#if existingNames.has(model)}
            <span class="model-name">{model}</span><span class="tag">已添加</span>
          {:else}
            <input type="checkbox" checked={selected.has(model)} on:change={() => toggle(model)} />
            <span class="model-name">{model}</span>
          {/if}
        </label>
      {:else}
        <div class="empty">没有匹配模型</div>
      {/each}
    </div>
  {:else}
    <div class="empty">点击“重新加载”获取模型</div>
  {/if}

  <div class="discovery-footer">
    <button type="button" class="close" on:click={onClose}>关闭</button>
    <button type="button" class="apply" disabled={!selected.size} on:click={apply}>应用所选（{selected.size}）</button>
  </div>
</div>

<style>
  .discovery-panel { flex: none; border: 1px solid #deded9; border-radius: 10px; background: #fafaf8; overflow: hidden; }
  .discovery-toolbar { display: grid; grid-template-columns: 1fr auto; gap: 8px; padding: 10px; border-bottom: 1px solid #e7e7e2; }
  .search-wrap { position: relative; }
  .search-wrap :global(svg) { position: absolute; left: 10px; top: 50%; transform: translateY(-50%); color: #888; pointer-events: none; }
  .search-wrap input { margin: 0; padding-left: 32px; }
  .reload, .close, .apply { display: inline-flex; align-items: center; justify-content: center; gap: 6px; border-radius: 8px; padding: 8px 11px; }
  .reload, .close { border: 1px solid #deded9; background: white; color: #555; }
  .apply { border: 1px solid #171717; background: #171717; color: white; }
  .batch-row { min-height: 40px; padding: 8px 12px; display: flex; align-items: center; justify-content: space-between; gap: 12px; border-bottom: 1px solid #e7e7e2; color: #777; font-size: 12px; }
  .batch-row label { display: flex; align-items: center; gap: 7px; color: #555; }
  .batch-row input, .model-item input { width: auto; margin: 0; }
  .model-list { max-height: 260px; overflow: auto; background: white; }
  .model-item { min-height: 42px; padding: 8px 12px; display: flex; align-items: center; gap: 9px; border-bottom: 1px solid #eeeeea; color: #333; }
  .model-item:last-child { border-bottom: 0; }
  .model-item.existing { justify-content: space-between; color: #888; background: #fafaf8; }
  .model-name { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-family: "SFMono-Regular", Consolas, monospace; font-size: 12px; }
  .tag { flex: none; padding: 3px 7px; border-radius: 12px; color: #54705f; background: #eaf4ed; font-size: 10px; }
  .empty { padding: 28px 14px; text-align: center; color: #999; font-size: 12px; }
  .discovery-footer { display: flex; justify-content: flex-end; gap: 8px; padding: 10px; border-top: 1px solid #e7e7e2; }
  .icon-frame { display: inline-block; line-height: 0; vertical-align: middle; }
  .icon-frame :global(svg) { display: block; }
  .spin { transform-box: fill-box; transform-origin: 50% 50%; animation: spin .8s linear infinite; }
  @keyframes spin { to { transform: rotate(360deg); } }
</style>
