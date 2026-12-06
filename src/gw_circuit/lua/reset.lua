-- gw_circuit: administrative reset (tests, operator tooling).
-- KEYS[1] state hash  KEYS[2] request ZSET  KEYS[3] failure ZSET  KEYS[4] event list
redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
redis.call('DEL', KEYS[3])
return 1
