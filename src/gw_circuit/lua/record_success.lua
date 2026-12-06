-- gw_circuit: report a successful (or non-counting) call.
-- KEYS[1] state hash  KEYS[2] request ZSET  KEYS[3] failure ZSET  KEYS[4] event list
-- ARGV[1] now_ms  ARGV[2] ticket  ARGV[3] base_open_ms  ARGV[4] max_open_ms
-- ARGV[5] max_probes  ARGV[6] model_ref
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

local function emit(event, from_state, to_state, duration_ms, generation, at_ms)
  local payload = cjson.encode({
    event = event, key = hk, model = model_ref, from_state = from_state,
    to_state = to_state, open_duration_ms = duration_ms,
    generation = generation, at_ms = at_ms
  })
  redis.call('RPUSH', ekey, payload)
  redis.call('LTRIM', ekey, -1000, -1)
end

local function popcount(mask)
  local count = 0
  while mask > 0 do
    count = count + (mask % 2)
    mask = math.floor(mask / 2)
  end
  return count
end

local state = redis.call('HGET', hk, 'state')
if not state then
  return cjson.encode({result = 'ignored', state = 'unknown', generation = 0, reason = 'no_state'})
end
local gen = tonumber(redis.call('HGET', hk, 'generation'))
local tstate, tgen, tmember = string.match(ticket, '^(%a):(%d+):?(.*)$')
if not tstate then
  return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'bad_ticket'})
end
if tonumber(tgen) ~= gen then
  return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'generation_mismatch'})
end

if state ~= 'half_open' then
  return cjson.encode({result = 'counted', state = state, generation = gen, reason = 'not_half_open'})
end
if tstate ~= 'h' then
  return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'not_a_probe'})
end

local index = tonumber(tmember)
if not index or index < 1 then
  return cjson.encode({result = 'stale', state = state, generation = gen, reason = 'bad_probe_index'})
end
local mask = tonumber(redis.call('HGET', hk, 'half_open_mask')) or 0
local bit = 2 ^ (index - 1)
if math.floor(mask / bit) % 2 == 1 then
  return cjson.encode({result = 'duplicate', state = state, generation = gen, reason = 'probe_already_counted'})
end
mask = mask + bit
redis.call('HSET', hk, 'half_open_mask', mask)
local successes = popcount(mask)
redis.call('HSET', hk, 'half_open_success', successes)
if successes >= max_probes then
  gen = gen + 1
  redis.call('HSET', hk, 'state', 'closed')
  redis.call('HSET', hk, 'generation', gen)
  redis.call('HSET', hk, 'opened_at', 0)
  redis.call('HSET', hk, 'open_duration_ms', base_open_ms)
  redis.call('HSET', hk, 'consecutive_open_failures', 0)
  redis.call('HSET', hk, 'half_open_admitted', 0)
  redis.call('HSET', hk, 'half_open_success', 0)
  redis.call('HSET', hk, 'half_open_mask', 0)
  redis.call('HSET', hk, 'half_open_started_at', 0)
  redis.call('HSET', hk, 'last_transition_at', now)
  redis.call('DEL', zreq)
  redis.call('DEL', zfail)
  emit('gw.circuit.closed', 'half_open', 'closed', base_open_ms, gen, now)
  return cjson.encode({
    result = 'closed', state = 'closed', generation = gen,
    open_duration_ms = base_open_ms, event = 'gw.circuit.closed', from_state = 'half_open'
  })
end
return cjson.encode({result = 'recorded', state = 'half_open', generation = gen, half_open_success = successes})
