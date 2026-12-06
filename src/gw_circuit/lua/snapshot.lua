-- gw_circuit: read-only snapshot of the circuit plus its rolling window counters.
-- KEYS[1] state hash  KEYS[2] request ZSET  KEYS[3] failure ZSET  KEYS[4] event list
-- ARGV[1] now_ms  ARGV[2] window_ms  ARGV[3] base_open_ms  ARGV[4] max_open_ms
-- ARGV[5] max_probes  ARGV[6] model_ref
local hk = KEYS[1]
local zreq = KEYS[2]
local zfail = KEYS[3]

local now = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local base_open_ms = tonumber(ARGV[3])
local max_open_ms = tonumber(ARGV[4])
local max_probes = tonumber(ARGV[5])
local model_ref = ARGV[6]

local state = redis.call('HGET', hk, 'state')
if not state then
  return cjson.encode({
    key = hk, model = model_ref, state = 'closed', generation = 0,
    opened_at = 0, open_duration_ms = base_open_ms, max_open_ms = max_open_ms,
    half_open_admitted = 0, half_open_success = 0, half_open_started_at = 0,
    consecutive_open_failures = 0, last_transition_at = 0,
    fail_count = 0, total_count = 0, failure_rate = 0, retry_after_ms = 0,
    window_ms = window_ms, max_probes = max_probes, initialised = false
  })
end

local opened_at = tonumber(redis.call('HGET', hk, 'opened_at')) or 0
local duration = tonumber(redis.call('HGET', hk, 'open_duration_ms')) or base_open_ms
local retry_after = 0
if state == 'open' then
  retry_after = opened_at + duration - now
  if retry_after < 0 then retry_after = 0 end
end
local fails = redis.call('ZCOUNT', zfail, now - window_ms + 1, now)
local total = redis.call('ZCOUNT', zreq, now - window_ms + 1, now)
local rate = 0
if total > 0 then rate = fails / total end
return cjson.encode({
  key = hk, model = model_ref, state = state,
  generation = tonumber(redis.call('HGET', hk, 'generation')),
  opened_at = opened_at, open_duration_ms = duration, max_open_ms = max_open_ms,
  half_open_admitted = tonumber(redis.call('HGET', hk, 'half_open_admitted')),
  half_open_success = tonumber(redis.call('HGET', hk, 'half_open_success')),
  half_open_started_at = tonumber(redis.call('HGET', hk, 'half_open_started_at')),
  consecutive_open_failures = tonumber(redis.call('HGET', hk, 'consecutive_open_failures')),
  last_transition_at = tonumber(redis.call('HGET', hk, 'last_transition_at')),
  fail_count = fails, total_count = total, failure_rate = rate,
  retry_after_ms = retry_after, window_ms = window_ms,
  max_probes = max_probes, initialised = true
})
