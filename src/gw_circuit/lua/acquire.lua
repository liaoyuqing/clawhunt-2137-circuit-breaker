-- gw_circuit: admit a call or deny it (atomic state machine step).
-- KEYS[1] state hash  KEYS[2] request window ZSET  KEYS[3] failure window ZSET  KEYS[4] event list
-- ARGV[1] now_ms  ARGV[2] window_ms  ARGV[3] base_open_ms  ARGV[4] max_open_ms
-- ARGV[5] max_probes  ARGV[6] probe_timeout_ms  ARGV[7] model_ref
local hk = KEYS[1]
local zreq = KEYS[2]
local zfail = KEYS[3]
local ekey = KEYS[4]

local now = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local base_open_ms = tonumber(ARGV[3])
local max_open_ms = tonumber(ARGV[4])
local max_probes = tonumber(ARGV[5])
local probe_timeout_ms = tonumber(ARGV[6])
local model_ref = ARGV[7]

local function emit(event, from_state, to_state, duration_ms, generation, at_ms)
  local payload = cjson.encode({
    event = event, key = hk, model = model_ref, from_state = from_state,
    to_state = to_state, open_duration_ms = duration_ms,
    generation = generation, at_ms = at_ms
  })
  redis.call('RPUSH', ekey, payload)
  redis.call('LTRIM', ekey, -1000, -1)
end

if redis.call('HEXISTS', hk, 'state') == 0 then
  redis.call('HSET', hk, 'state', 'closed')
  redis.call('HSET', hk, 'generation', 0)
  redis.call('HSET', hk, 'opened_at', 0)
  redis.call('HSET', hk, 'open_duration_ms', base_open_ms)
  redis.call('HSET', hk, 'half_open_admitted', 0)
  redis.call('HSET', hk, 'half_open_success', 0)
  redis.call('HSET', hk, 'half_open_mask', 0)
  redis.call('HSET', hk, 'half_open_started_at', 0)
  redis.call('HSET', hk, 'consecutive_open_failures', 0)
  redis.call('HSET', hk, 'last_transition_at', 0)
  redis.call('HSET', hk, 'seq', 0)
end

local state = redis.call('HGET', hk, 'state')
local gen = tonumber(redis.call('HGET', hk, 'generation'))
local transition_event = nil

if state == 'open' then
  local opened_at = tonumber(redis.call('HGET', hk, 'opened_at'))
  local duration = tonumber(redis.call('HGET', hk, 'open_duration_ms'))
  if now - opened_at >= duration then
    gen = gen + 1
    redis.call('HSET', hk, 'state', 'half_open')
    redis.call('HSET', hk, 'generation', gen)
    redis.call('HSET', hk, 'half_open_admitted', 0)
    redis.call('HSET', hk, 'half_open_success', 0)
    redis.call('HSET', hk, 'half_open_mask', 0)
    redis.call('HSET', hk, 'half_open_started_at', now)
    redis.call('HSET', hk, 'last_transition_at', now)
    emit('gw.circuit.half_open', 'open', 'half_open', duration, gen, now)
    transition_event = 'gw.circuit.half_open'
    state = 'half_open'
  else
    return cjson.encode({
      decision = 'deny', state = 'open', generation = gen, ticket = '',
      retry_after_ms = opened_at + duration - now, reason = 'open'
    })
  end
end

if state == 'half_open' then
  local started = tonumber(redis.call('HGET', hk, 'half_open_started_at'))
  if probe_timeout_ms > 0 and now - started >= probe_timeout_ms then
    local cons = tonumber(redis.call('HGET', hk, 'consecutive_open_failures')) + 1
    local doubled = math.floor(base_open_ms * (2 ^ cons))
    if doubled > max_open_ms then doubled = max_open_ms end
    gen = gen + 1
    redis.call('HSET', hk, 'state', 'open')
    redis.call('HSET', hk, 'generation', gen)
    redis.call('HSET', hk, 'opened_at', now)
    redis.call('HSET', hk, 'open_duration_ms', doubled)
    redis.call('HSET', hk, 'consecutive_open_failures', cons)
    redis.call('HSET', hk, 'half_open_admitted', 0)
    redis.call('HSET', hk, 'half_open_success', 0)
    redis.call('HSET', hk, 'half_open_mask', 0)
    redis.call('HSET', hk, 'half_open_started_at', 0)
    redis.call('HSET', hk, 'last_transition_at', now)
    redis.call('DEL', zreq)
    redis.call('DEL', zfail)
    emit('gw.circuit.opened', 'half_open', 'open', doubled, gen, now)
    return cjson.encode({
      decision = 'deny', state = 'open', generation = gen, ticket = '',
      retry_after_ms = doubled, reason = 'probe_timeout',
      open_duration_ms = doubled, event = 'gw.circuit.opened'
    })
  end
  local admitted = tonumber(redis.call('HGET', hk, 'half_open_admitted'))
  if admitted < max_probes then
    admitted = admitted + 1
    redis.call('HSET', hk, 'half_open_admitted', admitted)
    return cjson.encode({
      decision = 'allow', state = 'half_open', generation = gen,
      ticket = 'h:' .. tostring(gen) .. ':' .. tostring(admitted),
      retry_after_ms = 0, reason = 'half_open_probe', event = transition_event
    })
  end
  return cjson.encode({
    decision = 'deny', state = 'half_open', generation = gen, ticket = '',
    retry_after_ms = 0, reason = 'half_open_probe_limit', event = transition_event
  })
end

redis.call('ZREMRANGEBYSCORE', zreq, '-inf', now - window_ms)
redis.call('ZREMRANGEBYSCORE', zfail, '-inf', now - window_ms)
local seq = redis.call('HINCRBY', hk, 'seq', 1)
local member = tostring(gen) .. ':' .. tostring(seq)
redis.call('ZADD', zreq, now, member)
return cjson.encode({
  decision = 'allow', state = 'closed', generation = gen,
  ticket = 'c:' .. member, retry_after_ms = 0, reason = 'closed'
})
