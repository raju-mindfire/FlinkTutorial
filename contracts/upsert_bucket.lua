-- Writes one property/page/minute bucket into Redis atomically.
-- Used by BOTH the Flink job (mode "stream") and the reconciler (mode "reconcile").
--
-- Ownership rule: once the reconciler has written a bucket it is authoritative.
-- A later Flink write (e.g. a late window firing) for that bucket is ignored;
-- any newer raw events landing in that minute are picked up by the next reconciler run.
--
-- Keys are built here from ARGV (single-node Redis; not cluster-safe by design).
--   pm:{minuteMs}   hash  "{pid}|{page}" -> zlib(JSON bucket)
--   pc:{minuteMs}   hash  "{pid}|{page}" -> count      (cheap counts for the overview)
--   pmr:{minuteMs}  hash  "{pid}|{page}" -> 1          (reconciled marker)
--   ud:{date}:{uid} hash  "{pid}|{page}|{minuteMs}" -> count  (user/day activity)
--   ud:{date}:users set   user ids active that day
--   users:names     hash  uid -> name
--
-- ARGV[1] minuteMs   ARGV[2] field "{pid}|{page}"   ARGV[3] blob   ARGV[4] count
-- ARGV[5] mode ("stream" | "reconcile")   ARGV[6] metrics TTL seconds   ARGV[7] user-day TTL seconds
-- ARGV[8] date "YYYY-MM-DD"   ARGV[9..] repeating triples: userId, userName, count
-- Returns 1 when written, 0 when skipped because the bucket is already reconciled.

local minute = ARGV[1]
local field = ARGV[2]
local mode = ARGV[5]
local ttl = tonumber(ARGV[6])
local udTtl = tonumber(ARGV[7])
local date = ARGV[8]

local pm = 'pm:' .. minute
local pc = 'pc:' .. minute
local pmr = 'pmr:' .. minute

if mode == 'stream' and redis.call('HEXISTS', pmr, field) == 1 then
  return 0
end

redis.call('HSET', pm, field, ARGV[3])
redis.call('EXPIRE', pm, ttl)
redis.call('HSET', pc, field, ARGV[4])
redis.call('EXPIRE', pc, ttl)

if mode == 'reconcile' then
  redis.call('HSET', pmr, field, '1')
  redis.call('EXPIRE', pmr, ttl)
end

local usersKey = 'ud:' .. date .. ':users'
local udField = field .. '|' .. minute
local i = 9
while i + 2 <= #ARGV do
  local uid = ARGV[i]
  redis.call('HSET', 'ud:' .. date .. ':' .. uid, udField, ARGV[i + 2])
  redis.call('EXPIRE', 'ud:' .. date .. ':' .. uid, udTtl)
  redis.call('SADD', usersKey, uid)
  redis.call('HSET', 'users:names', uid, ARGV[i + 1])
  i = i + 3
end
redis.call('EXPIRE', usersKey, udTtl)
return 1
