<script>
  import { Eye, EyeOff } from '@lucide/svelte'

  export let value = ''
  export let placeholder = ''
  export let disabled = false
  export let nativePassword = false
  export let autocomplete = 'off'
  export let onChange = () => {}

  let revealed = false
</script>

<div class="secret-field">
  <input
    type={nativePassword && !revealed ? 'password' : 'text'}
    class:secret-input={!nativePassword && !revealed}
    {autocomplete}
    spellcheck="false"
    data-1p-ignore
    data-lpignore="true"
    bind:value
    on:input={() => onChange(value)}
    {placeholder}
    {disabled}
  />
  <button
    type="button"
    class="secret-toggle"
    aria-label={revealed ? '隐藏密文' : '显示密文'}
    aria-pressed={revealed}
    on:click={() => revealed = !revealed}
  >
    {#if revealed}<EyeOff size={17} strokeWidth={1.8} />{:else}<Eye size={17} strokeWidth={1.8} />{/if}
  </button>
</div>
