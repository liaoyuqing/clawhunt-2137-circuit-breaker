-- gw_circuit: report a counted failure and run the closed -> open / half_open -> open transition.
-- KEYS[1] state hash  KEYS[2] request ZSET  KEYS[3] failure ZSET  KEYS[4] event list
-- ARGV[1] now_ms  ARGV[2] ticket  ARGV[3] base_open_ms  ARGV[4] max_open_ms
-- ARGV[5] max_probes  ARGV[6] model_ref  ARGV[7] window_ms
-- ARGV[8] min_failures  ARGV[9] rate_permille
local hk = KEYS[1]
local zreq = KEYS[2]
local zfail = KEYS[3]
local ekey = KEYS[4]

local now = tonumber(ARGV[1])
local ticket = ARGV[2]
local base_open_ms = tonumber(ARGV[3])
local max_open_ms = tonumber(ARGV[4])
local max_probes = tonumber(ARGV[5])
local model_ref = ARGV[6]
local window_ms = tonumber(ARGV[7])
local min_failures = tonumber(ARGV[8])
local rate_permille = tonumber(ARGV[9])

local function emit(event, from_state, to_state, duration_ms, generation, at_ms)
  local payload = cjson.encode({
    event = event, key = hk, model = model_ref, from_state = from_state,
    to_state = to_state, open_duration_ms = duration_ms,
    generation = generation, at_ms = at_ms
  })
  redis.call('RPUSH', ekey, payload)
  redis.call('LTRIM', ekey, -1000, -1)
end

local state = redis.call('HGET', hk, 'state')
if not state then
  return cjson.encode({result = 'stale', state = 'unknown', generation = 0, reason = 'no_state'})
end
local gen = tonumber(redis.call('HGET', hk, 'generation'))
local tstate, tgen, tmember = string.match(ticket, '^(%a):(%d+):?(.*)$')
if not tstate then
  return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'bad_ticket'})
end
if tonumber(tgen) ~= gen then
  return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'generation_mismatch'})
end

local function trip(from_state, duration_ms, cons)
  local next_gen = gen + 1
  redis.call('HSET', hk, 'state', 'open')
  redis.call('HSET', hk, 'generation', next_gen)
  redis.call('HSET', hk, 'opened_at', now)
  redis.call('HSET', hk, 'open_duration_ms', duration_ms)
  redis.call('HSET', hk, 'consecutive_open_failures', cons)
  redis.call('HSET', hk, 'half_open_admitted', 0)
  redis.call('HSET', hk, 'half_open_success', 0)
  redis.call('HSET', hk, 'half_open_mask', 0)
  redis.call('HSET', hk, 'half_open_started_at', 0)
  redis.call('HSET', hk, 'last_transition_at', now)
  redis.call('DEL', zreq)
  redis.call('DEL', zfail)
  emit('gw.circuit.opened', from_state, 'open', duration_ms, next_gen, now)
  return next_gen
end

if state == 'closed' then
  if tstate ~= 'c' then
    return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'not_a_closed_call'})
  end
  redis.call('ZADD', zfail, now, tmember)
  redis.call('ZREMRANGEBYSCORE', zreq, '-inf', now - window_ms)
  redis.call('ZREMRANGEBYSCORE', zfail, '-inf', now - window_ms)
  local fails = redis.call('ZCARD', zfail)
  local total = redis.call('ZCARD', zreq)
  if fails >= min_failures and fails * 1000 >= total * rate_permille then
    local next_gen = trip('closed', base_open_ms, 0)
    return cjson.encode({
      result = 'opened', state = 'open', generation = next_gen,
      fail_count = fails, total_count = total, opened_at = now,
      open_duration_ms = base_open_ms, event = 'gw.circuit.opened', from_state = 'closed'
    })
  end
  return cjson.encode({
    result = 'counted', state = 'closed', generation = gen,
    fail_count = fails, total_count = total,
    open_duration_ms = tonumber(redis.call('HGET', hk, 'open_duration_ms'))
  })
end

if state == 'half_open' then
  if tstate ~= 'h' then
    return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'not_a_probe'})
  end
  local cons = tonumber(redis.call('HGET', hk, 'consecutive_open_failures')) + 1
  local doubled = math.floor(base_open_ms * (2 ^ cons))
  if doubled > max_open_ms then doubled = max_open_ms end
  local next_gen = trip('half_open', doubled, cons)
  return cjson.encode({
    result = 'opened', state = 'open', generation = next_gen,
    open_duration_ms = doubled, consecutive_open_failures = cons,
    opened_at = now, event = 'gw.circuit.opened', from_state = 'half_open'
  })
end

return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'circuit_open'})
