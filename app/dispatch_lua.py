import redis.asyncio as aioredis

# Atomically create a 30-second offer for an eligible rider.
# KEYS: [1] offer:{offer_id}, [2] rider:offers:{rider_id},
#       [3] order:tried_riders:{order_id}, [4] order:pending_offer:{order_id},
#       [5] offers:expiring, [6] order:assigned:{order_id},
#       [7] rider:online:{rider_id}, [8] rider:meta:{rider_id}
# ARGV: [1] offer_id, [2] order_id, [3] rider_id,
#       [4] expires_at, [5] offer_ttl, [6] pending_ttl
# Returns:
#    1 = offer created
#   -1 = order already assigned
#   -2 = order already has a pending offer
#   -3 = rider is offline
#   -4 = rider already tried for this order
#   -5 = rider capacity missing or exceeded
CREATE_OFFER_LUA = """
if redis.call('EXISTS', KEYS[6]) == 1 then
    return -1
end
if redis.call('EXISTS', KEYS[4]) == 1 then
    return -2
end
if redis.call('EXISTS', KEYS[7]) == 0 then
    return -3
end
if redis.call('SISMEMBER', KEYS[3], ARGV[3]) == 1 then
    return -4
end
local cap = tonumber(redis.call('HGET', KEYS[8], 'capacity'))
local active = tonumber(redis.call('HGET', KEYS[8], 'active_orders') or '0')
if cap == nil or active >= cap then
    return -5
end

redis.call('HSET', KEYS[1], 'order_id', ARGV[2], 'rider_id', ARGV[3], 'expires_at', ARGV[4])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[3])
redis.call('SET', KEYS[4], ARGV[1], 'EX', tonumber(ARGV[6]))
redis.call('ZADD', KEYS[5], tonumber(ARGV[4]), ARGV[1])
return 1
"""

# Atomically expire an offer if its deadline has passed.
# KEYS: [1] offers:expiring, [2] offer:{offer_id}, [3] offer:expired:{offer_id}
# ARGV: [1] offer_id, [2] now, [3] expired_marker_ttl
# Returns: {0} if not expired/already handled, else {1, order_id, rider_id}
EXPIRE_OFFER_LUA = """
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score or tonumber(score) > tonumber(ARGV[2]) then
    return {0}
end

local order_id = redis.call('HGET', KEYS[2], 'order_id')
local rider_id = redis.call('HGET', KEYS[2], 'rider_id')

redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[2])

if rider_id then
    redis.call('SREM', 'rider:offers:' .. rider_id, ARGV[1])
    redis.call('SET', KEYS[3], rider_id, 'EX', tonumber(ARGV[3]))
end

if order_id then
    local pending_key = 'order:pending_offer:' .. order_id
    if redis.call('GET', pending_key) == ARGV[1] then
        redis.call('DEL', pending_key)
    end
end

return {1, order_id or '', rider_id or ''}
"""

# Atomically accept an offer in a single indivisible step.
# KEYS: [1] offer:{offer_id}, [2] rider:offers:{rider_id},
#       [3] offers:expiring, [4] rider:meta:{rider_id},
#       [5] rider:active_orders:{rider_id}, [6] offer:expired:{offer_id}
# ARGV: [1] offer_id, [2] rider_id, [3] now, [4] expired_marker_ttl
# Returns:
#   {1, order_id} = accepted & locked
#   {-1} = offer not found / wrong rider
#   {-2} = offer expired
#   {-3} = order already assigned
#   {-4} = rider capacity exceeded
ACCEPT_OFFER_LUA = """
local offer_id = ARGV[1]
local rider_id = ARGV[2]
local now = tonumber(ARGV[3])
local marker_ttl = tonumber(ARGV[4])

if redis.call('EXISTS', KEYS[1]) == 0 then
    local expired_owner = redis.call('GET', KEYS[6])
    if expired_owner == rider_id then
        return {-2}
    end
    return {-1}
end

local offer_rider = redis.call('HGET', KEYS[1], 'rider_id')
local order_id = redis.call('HGET', KEYS[1], 'order_id')
local expires_at = tonumber(redis.call('HGET', KEYS[1], 'expires_at') or '0')

if offer_rider ~= rider_id or not order_id then
    return {-1}
end

local pending_key = 'order:pending_offer:' .. order_id
if now > expires_at then
    redis.call('DEL', KEYS[1])
    redis.call('SREM', KEYS[2], offer_id)
    redis.call('ZREM', KEYS[3], offer_id)
    if redis.call('GET', pending_key) == offer_id then
        redis.call('DEL', pending_key)
    end
    redis.call('SET', KEYS[6], rider_id, 'EX', marker_ttl)
    return {-2}
end

local assigned_key = 'order:assigned:' .. order_id
if redis.call('EXISTS', assigned_key) == 1 then
    return {-3}
end

local cap = tonumber(redis.call('HGET', KEYS[4], 'capacity') or '0')
local active = tonumber(redis.call('HGET', KEYS[4], 'active_orders') or '0')
if active >= cap then
    return {-4}
end

redis.call('SET', assigned_key, rider_id)
redis.call('HINCRBY', KEYS[4], 'active_orders', 1)
redis.call('SADD', KEYS[5], order_id)
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[2], offer_id)
redis.call('ZREM', KEYS[3], offer_id)
if redis.call('GET', pending_key) == offer_id then
    redis.call('DEL', pending_key)
end

return {1, order_id}
"""

# Atomically release a rider's active order slot (clamped at >= 0).
# KEYS: [1] rider:meta:{rider_id}, [2] rider:active_orders:{rider_id}
# ARGV: [1] order_id
RELEASE_RIDER_CAPACITY_LUA = """
redis.call('SREM', KEYS[2], ARGV[1])
local current = tonumber(redis.call('HGET', KEYS[1], 'active_orders') or '0')
if current > 0 then
    current = current - 1
else
    current = 0
end
redis.call('HSET', KEYS[1], 'active_orders', tostring(current))
return current
"""

# Roll back Redis assignment if DB update fails/affects 0 rows after Lua accept.
# KEYS: [1] order:assigned:{order_id}, [2] rider:meta:{rider_id},
#       [3] rider:active_orders:{rider_id}
# ARGV: [1] order_id, [2] rider_id
ROLLBACK_ACCEPT_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[2] then
    redis.call('DEL', KEYS[1])
end
redis.call('SREM', KEYS[3], ARGV[1])
local current = tonumber(redis.call('HGET', KEYS[2], 'active_orders') or '0')
if current > 0 then
    current = current - 1
else
    current = 0
end
redis.call('HSET', KEYS[2], 'active_orders', tostring(current))
return 1
"""

OFFER_TTL_SECONDS = 30
OFFER_STORAGE_TTL_SECONDS = 35
EXPIRED_MARKER_TTL_SECONDS = 300


async def atomic_create_offer(
    redis_client: aioredis.Redis,
    *,
    offer_id: str,
    order_id: str,
    rider_id: str,
    expires_at: float,
) -> int:
    keys = [
        f"offer:{offer_id}",
        f"rider:offers:{rider_id}",
        f"order:tried_riders:{order_id}",
        f"order:pending_offer:{order_id}",
        "offers:expiring",
        f"order:assigned:{order_id}",
        f"rider:online:{rider_id}",
        f"rider:meta:{rider_id}",
    ]
    args = [
        offer_id,
        order_id,
        rider_id,
        f"{expires_at:.3f}",
        str(OFFER_STORAGE_TTL_SECONDS),
        str(OFFER_TTL_SECONDS),
    ]
    result = await redis_client.eval(CREATE_OFFER_LUA, len(keys), *keys, *args)
    return int(result)


async def atomic_expire_offer(
    redis_client: aioredis.Redis,
    *,
    offer_id: str,
    now: float,
) -> tuple[bool, str | None, str | None]:
    keys = [
        "offers:expiring",
        f"offer:{offer_id}",
        f"offer:expired:{offer_id}",
    ]
    args = [offer_id, f"{now:.3f}", str(EXPIRED_MARKER_TTL_SECONDS)]
    result = await redis_client.eval(EXPIRE_OFFER_LUA, len(keys), *keys, *args)
    if not result or int(result[0]) != 1:
        return False, None, None
    order_id = str(result[1]) if len(result) > 1 and result[1] else None
    rider_id = str(result[2]) if len(result) > 2 and result[2] else None
    return True, order_id, rider_id


async def atomic_accept_offer(
    redis_client: aioredis.Redis,
    *,
    offer_id: str,
    rider_id: str,
    now: float,
) -> tuple[int, str | None]:
    keys = [
        f"offer:{offer_id}",
        f"rider:offers:{rider_id}",
        "offers:expiring",
        f"rider:meta:{rider_id}",
        f"rider:active_orders:{rider_id}",
        f"offer:expired:{offer_id}",
    ]
    args = [offer_id, rider_id, f"{now:.3f}", str(EXPIRED_MARKER_TTL_SECONDS)]
    result = await redis_client.eval(ACCEPT_OFFER_LUA, len(keys), *keys, *args)
    code = int(result[0])
    order_id = str(result[1]) if len(result) > 1 and result[1] else None
    return code, order_id


async def atomic_release_rider_capacity(
    redis_client: aioredis.Redis,
    *,
    rider_id: str,
    order_id: str,
) -> int:
    keys = [f"rider:meta:{rider_id}", f"rider:active_orders:{rider_id}"]
    result = await redis_client.eval(RELEASE_RIDER_CAPACITY_LUA, len(keys), *keys, order_id)
    return int(result)


async def atomic_rollback_accept(
    redis_client: aioredis.Redis,
    *,
    order_id: str,
    rider_id: str,
) -> None:
    keys = [
        f"order:assigned:{order_id}",
        f"rider:meta:{rider_id}",
        f"rider:active_orders:{rider_id}",
    ]
    await redis_client.eval(ROLLBACK_ACCEPT_LUA, len(keys), *keys, order_id, rider_id)
