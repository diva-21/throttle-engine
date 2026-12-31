-- KEYS[1] = policy Redis key
--
-- ARGV[1] = capacity
-- ARGV[2] = refill_tokens
-- ARGV[3] = refill_interval_us
-- ARGV[4] = cost
-- ARGV[5] = version
-- ARGV[6] = active ("1" or "0")
--

local key = KEYS[1]

local capacity = ARGV[1]
local refill_tokens = ARGV[2]
local refill_interval_us = ARGV[3]
local cost = ARGV[4]
local incoming_version = ARGV[5]
local active = ARGV[6]


-- func to compare 2 integers

local function compare_integers(a, b)
    if string.len(a) > string.len(b) then
        return 1
    elseif string.len(a) < string.len(b) then
        return -1
    elseif a > b then
        return 1
    elseif a < b then
        return -1
    end

    return 0
end


local current_version = redis.call("HGET", key, "version")

-- if exists , check the versions
if current_version then

    local result = compare_integers(incoming_version, current_version)

    -- older versions are returned as negative int, so discard
    if result < 0 then
        return 0
    end

    -- same version, then only accept if its identical with existing one
    if result == 0 then
        local current_capacity = redis.call("HGET", key, "capacity")
        local current_refill_tokens = redis.call("HGET", key, "refill_tokens")
        local current_interval = redis.call("HGET", key, "refill_interval_us")
        local current_cost = redis.call("HGET", key, "cost")
        local current_active = redis.call("HGET", key, "active")

        if current_capacity == capacity
            and current_refill_tokens == refill_tokens
            and current_interval == refill_interval_us
            and current_cost == cost
            and current_active == active then
            return 2
        end

        -- else return -1 saying its version conflict
        return -1
    end
end


-- newer or first publication


redis.call(
    "HSET",
    key,
    "capacity", capacity,
    "refill_tokens", refill_tokens,
    "refill_interval_us", refill_interval_us,
    "cost", cost,
    "version", incoming_version,
    "active", active
)

-- for newly published ones
return 1
