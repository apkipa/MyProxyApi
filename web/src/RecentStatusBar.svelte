<script>
  import { Check, Minus, X } from '@lucide/svelte'

  export let buckets = []

  const BLOCK_COUNT = 20
  const BUCKET_SECONDS = 10 * 60
  const COLOR_STOPS = [
    { r: 239, g: 68, b: 68 },
    { r: 250, g: 204, b: 21 },
    { r: 34, g: 197, b: 94 }
  ]

  $: normalized = normalizeBuckets(buckets)
  $: totalSuccess = normalized.reduce((total, bucket) => total + bucket.success, 0)
  $: totalFailed = normalized.reduce((total, bucket) => total + bucket.failed, 0)
  $: totalAborted = normalized.reduce((total, bucket) => total + bucket.aborted, 0)
  $: total = totalSuccess + totalFailed + totalAborted
  $: successRate = total > 0 ? totalSuccess / total : null

  function normalizeBuckets(input) {
    const tail = Array.isArray(input) ? input.slice(-BLOCK_COUNT) : []
    const currentStart = Math.floor(Date.now() / 1000 / BUCKET_SECONDS) * BUCKET_SECONDS
    const firstStart = Number(tail[0]?.start_time)
    const missing = BLOCK_COUNT - tail.length
    const fallbackStart = Number.isFinite(firstStart)
      ? firstStart - missing * BUCKET_SECONDS
      : currentStart - (BLOCK_COUNT - 1) * BUCKET_SECONDS
    const empty = Array.from({ length: missing }, (_, index) => {
      const start = fallbackStart + index * BUCKET_SECONDS
      return { start_time: start, end_time: start + BUCKET_SECONDS, success: 0, failed: 0, aborted: 0 }
    })
    return [
      ...empty,
      ...tail.map((bucket, index) => {
        const start = Number(bucket?.start_time) || fallbackStart + (missing + index) * BUCKET_SECONDS
        return {
          start_time: start,
          end_time: Number(bucket?.end_time) || start + BUCKET_SECONDS,
          success: finiteCount(bucket?.success),
          failed: finiteCount(bucket?.failed),
          aborted: finiteCount(bucket?.aborted)
        }
      })
    ]
  }

  function finiteCount(value) {
    const number = Number(value)
    return Number.isFinite(number) && number > 0 ? number : 0
  }

  function bucketRate(bucket) {
    const count = bucket.success + bucket.failed + bucket.aborted
    return count > 0 ? bucket.success / count : null
  }

  function rateColor(rate) {
    if (rate === null) return null
    const value = Math.max(0, Math.min(1, rate))
    const segment = value < 0.5 ? 0 : 1
    const local = segment === 0 ? value * 2 : (value - 0.5) * 2
    const from = COLOR_STOPS[segment]
    const to = COLOR_STOPS[segment + 1]
    const red = Math.round(from.r + (to.r - from.r) * local)
    const green = Math.round(from.g + (to.g - from.g) * local)
    const blue = Math.round(from.b + (to.b - from.b) * local)
    return `rgb(${red}, ${green}, ${blue})`
  }

  function formatClock(timestamp) {
    return new Date(timestamp * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
  }

  function formatPercent(rate, digits = 1) {
    if (rate === null) return '--'
    const value = (rate * 100).toFixed(digits)
    return `${value.endsWith('.0') ? value.slice(0, -2) : value}%`
  }

  function bucketLabel(bucket, rate) {
    const range = `${formatClock(bucket.start_time)} 至 ${formatClock(bucket.end_time)}`
    const count = bucket.success + bucket.failed + bucket.aborted
    return count > 0
      ? `${range}，成功 ${bucket.success}，失败 ${bucket.failed}，中止 ${bucket.aborted}，成功率 ${formatPercent(rate)}`
      : `${range}，无请求`
  }
</script>

<div class="recent-bar">
  <div class="recent-blocks">
    {#each normalized as bucket, index}
      {@const rate = bucketRate(bucket)}
      {@const count = bucket.success + bucket.failed + bucket.aborted}
      <button type="button" class:edge-left={index < 3} class:edge-right={index >= BLOCK_COUNT - 3} class="recent-block-wrap" aria-label={bucketLabel(bucket, rate)}>
        <span class:idle={rate === null} class="recent-block" style:background-color={rateColor(rate)}></span>
        <div class="recent-tooltip">
          <span class="recent-tooltip-time">{formatClock(bucket.start_time)} – {formatClock(bucket.end_time)}</span>
          {#if count > 0}
            <span class="recent-tooltip-stats">
              <span class="tooltip-success"><Check size={11} strokeWidth={2.5} />{bucket.success}</span>
              <span class="tooltip-failure"><X size={11} strokeWidth={2.5} />{bucket.failed}</span>
              <span class="tooltip-aborted"><Minus size={11} strokeWidth={2.5} />{bucket.aborted}</span>
              <span>({formatPercent(rate)})</span>
            </span>
          {:else}
            <span class="recent-tooltip-stats">无请求</span>
          {/if}
        </div>
      </button>
    {/each}
  </div>
  <span class:rate-high={successRate !== null && successRate >= 0.9} class:rate-medium={successRate !== null && successRate >= 0.5 && successRate < 0.9} class:rate-low={successRate !== null && successRate < 0.5} class="recent-rate">{formatPercent(successRate)}</span>
</div>

<style>
  .recent-bar { display: grid; grid-template-columns: minmax(0, 1fr) max-content; align-items: center; gap: 7px; width: 100%; min-width: 0; }
  .recent-blocks { display: flex; gap: 2px; width: 100%; min-width: 0; }
  .recent-block-wrap { position: relative; flex: 1 1 0; min-width: 0; margin: 0; padding: 0; border: 0; background: transparent; cursor: pointer; outline: none; -webkit-tap-highlight-color: transparent; }
  .recent-block { display: block; width: 100%; height: 7px; border-radius: 2px; transition: transform .15s ease, opacity .15s ease; }
  .recent-block.idle { background: #e5e5e1 !important; }
  .recent-block-wrap:hover .recent-block, .recent-block-wrap:focus .recent-block { transform: scaleY(1.7); opacity: .9; }
  .recent-tooltip { display: none; position: absolute; bottom: calc(100% + 9px); left: 50%; z-index: 30; transform: translateX(-50%); padding: 7px 10px; border: 1px solid #deded9; border-radius: 7px; background: #fff; color: #333; box-shadow: 0 5px 16px rgba(0,0,0,.13); font-size: 11px; line-height: 1.5; white-space: nowrap; pointer-events: none; }
  .recent-block-wrap:hover .recent-tooltip, .recent-block-wrap:focus .recent-tooltip { display: block; }
  .recent-block-wrap.edge-left .recent-tooltip { left: 0; transform: none; }
  .recent-block-wrap.edge-right .recent-tooltip { left: auto; right: 0; transform: none; }
  .recent-tooltip-time { display: block; margin-bottom: 2px; color: #888; }
  .recent-tooltip-stats { display: flex; align-items: center; gap: 8px; }
  .recent-tooltip-stats > span { display: inline-flex; align-items: center; gap: 2px; }
  .recent-tooltip-stats :global(svg) { display: block; flex: none; }
  .tooltip-success { color: #278050; }
  .tooltip-failure { color: #bc4242; }
  .tooltip-aborted { color: #8a7a3d; }
  .recent-rate { min-width: 47px; padding: 2px 6px; border-radius: 5px; background: #f1f1ee; color: #777; font-size: 11px; font-weight: 650; text-align: center; font-variant-numeric: tabular-nums; }
  .recent-rate.rate-high { color: #27764b; background: #eaf6ef; }
  .recent-rate.rate-medium { color: #916714; background: #fff6d9; }
  .recent-rate.rate-low { color: #a83a3a; background: #fff0f0; }
</style>
