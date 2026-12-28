<script>
  import { onMount, tick } from 'svelte'
  import { Check, ChevronDown } from '@lucide/svelte'

  export let value = ''
  export let options = []
  export let placeholder = ''
  export let disabled = false
  export let ariaLabel = '可编辑选择框'

  const listboxId = `combobox-${Math.random().toString(36).slice(2)}`
  let root
  let input
  let open = false
  let filterText = ''
  let activeIndex = -1

  $: normalizedOptions = [...new Set((Array.isArray(options) ? options : [])
    .map((option) => String(option || '').trim())
    .filter(Boolean))]
  $: filteredOptions = filterText.trim()
    ? normalizedOptions.filter((option) => option.toLowerCase().includes(filterText.trim().toLowerCase()))
    : normalizedOptions
  $: if (activeIndex >= filteredOptions.length) activeIndex = filteredOptions.length - 1

  onMount(() => {
    const closeOnOutsidePointer = (event) => {
      if (root && !root.contains(event.target)) closeMenu()
    }
    document.addEventListener('pointerdown', closeOnOutsidePointer)
    return () => document.removeEventListener('pointerdown', closeOnOutsidePointer)
  })

  function openMenu(showAll = false) {
    if (disabled) return
    if (showAll) filterText = ''
    open = true
    const selectedIndex = filteredOptions.indexOf(value)
    activeIndex = selectedIndex >= 0 ? selectedIndex : filteredOptions.length ? 0 : -1
  }

  function closeMenu() {
    open = false
    activeIndex = -1
    filterText = ''
  }

  function handleInput(event) {
    filterText = event.currentTarget.value
    open = true
    tick().then(() => { activeIndex = filteredOptions.length ? 0 : -1 })
  }

  function toggleMenu() {
    if (open) closeMenu()
    else {
      openMenu(true)
      tick().then(() => input?.focus())
    }
  }

  function choose(option) {
    value = option
    closeMenu()
    tick().then(() => input?.focus())
  }

  function handleKeydown(event) {
    if (event.key === 'ArrowDown') {
      event.preventDefault()
      if (!open) openMenu(true)
      else if (filteredOptions.length) activeIndex = (activeIndex + 1) % filteredOptions.length
    } else if (event.key === 'ArrowUp') {
      event.preventDefault()
      if (!open) openMenu(true)
      else if (filteredOptions.length) activeIndex = (activeIndex - 1 + filteredOptions.length) % filteredOptions.length
    } else if (event.key === 'Enter' && open) {
      event.preventDefault()
      if (activeIndex >= 0) choose(filteredOptions[activeIndex])
      else closeMenu()
    } else if (event.key === 'Escape' && open) {
      event.preventDefault()
      event.stopPropagation()
      closeMenu()
    }
  }

  function handleFocusOut() {
    setTimeout(() => {
      if (root && !root.contains(document.activeElement)) closeMenu()
    })
  }
</script>

<div bind:this={root} class:open class="editable-combobox" on:focusout={handleFocusOut}>
  <div class="combobox-control">
    <input
      bind:this={input}
      bind:value
      {placeholder}
      {disabled}
      role="combobox"
      aria-label={ariaLabel}
      aria-autocomplete="list"
      aria-expanded={open}
      aria-controls={listboxId}
      aria-activedescendant={open && activeIndex >= 0 ? `${listboxId}-${activeIndex}` : undefined}
      autocomplete="off"
      spellcheck="false"
      on:focus={() => openMenu(true)}
      on:click={() => openMenu(true)}
      on:input={handleInput}
      on:keydown={handleKeydown}
    />
    <button type="button" class="combobox-toggle" title="展开模型列表" aria-label="展开模型列表" aria-expanded={open} {disabled} on:click={toggleMenu}>
      <ChevronDown size={17} />
    </button>
  </div>

  {#if open}
    <div id={listboxId} class="combobox-options" role="listbox">
      {#each filteredOptions as option, index}
        <button
          id={`${listboxId}-${index}`}
          type="button"
          class:active={index === activeIndex}
          class:selected={option === value}
          class="combobox-option"
          role="option"
          aria-selected={option === value}
          on:pointerenter={() => activeIndex = index}
          on:mousedown|preventDefault
          on:click={() => choose(option)}
        >
          <span>{option}</span>
          {#if option === value}<Check size={15} />{/if}
        </button>
      {:else}
        <div class="combobox-empty">没有匹配模型</div>
      {/each}
    </div>
  {/if}
</div>

<style>
  .editable-combobox { position: relative; min-width: 0; width: 100%; }
  .editable-combobox.open { z-index: 45; }
  .combobox-control { position: relative; width: 100%; }
  .combobox-control input { width: 100%; height: 40px; margin: 0; padding: 9px 42px 9px 11px; border: 1px solid #dcdcd7; border-radius: 9px; background: white; color: #222; outline: none; }
  .combobox-control input:focus { border-color: #777; box-shadow: 0 0 0 3px rgba(0,0,0,.05); }
  .combobox-toggle { position: absolute; top: 3px; right: 3px; width: 34px; height: 34px; padding: 0; display: grid; place-items: center; border: 0; border-radius: 7px; background: transparent; color: #777; }
  .combobox-toggle:hover { color: #222; background: #f1f1ee; }
  .combobox-toggle :global(svg) { transition: transform .15s ease; }
  .open .combobox-toggle :global(svg) { transform: rotate(180deg); }
  .combobox-options { position: absolute; top: calc(100% + 5px); left: 0; right: 0; max-height: 230px; overflow: auto; padding: 4px; border: 1px solid #dcdcd7; border-radius: 8px; background: white; box-shadow: 0 8px 24px rgba(0,0,0,.13); }
  .combobox-option { width: 100%; min-height: 36px; padding: 7px 9px; display: flex; align-items: center; justify-content: space-between; gap: 10px; border: 0; border-radius: 5px; background: transparent; color: #333; text-align: left; }
  .combobox-option:hover, .combobox-option.active { background: #f1f1ee; }
  .combobox-option.selected { color: #171717; font-weight: 600; }
  .combobox-option span { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-family: "SFMono-Regular", Consolas, monospace; font-size: 12px; }
  .combobox-option :global(svg) { flex: none; color: #27764b; }
  .combobox-empty { padding: 18px 10px; color: #999; font-size: 12px; text-align: center; }
</style>
