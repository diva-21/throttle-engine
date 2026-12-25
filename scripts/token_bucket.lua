-- redis key
local bucket_key = KEYS[1]

-- ARGS: capacity, refillTokens, refillInterval in microSecs, Request cost
--
-- config
local capacity = tonumber(ARGV[1])
local refill_tokens = tonumber(ARGV[2])
local refill_interval = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

-- validate the config params
--
-- maximum integer in Lua 2^53 -1
local MAX_SAFE = 9007199254740991

if not capacity or not refill_tokens or not refill_interval or not cost then
    return redis.error_reply("invalid arguments")
end

if capacity <= 0 or refill_interval <= 0 or refill_tokens <= 0 then
    return redis.error_reply("invalid bucket configuration")
end

if cost <= 0 or cost > capacity then
    return { 0, "0" }
end

-- ensure partial refill multiplication + remainder stays within Lua's exact integer precision (2^53 - 1).
-- derived from: partial_interval * refill_tokens + remainder < refill_interval * (refill_tokens + 1) <= MAX_SAFE.
-- therefore: refill_interval <= floor(MAX_SAFE / (refill_tokens + 1)).
if refill_interval > math.floor(MAX_SAFE / (refill_tokens + 1)) then
    return redis.error_reply("configuration exceeds safe arithmetic range")
end

-- redis time in microsecs
local time = redis.call("TIME")

local seconds = tonumber(time[1])
local microseconds = tonumber(time[2])

-- to unix microseconds
local now = seconds * 1000000 + microseconds

local tokens, last_refill, remainder


-- bucket state
-- bucket state: "tokens", "last_refill", "remainder"
local bucketstate = redis.call(
    "HMGET",
    bucket_key,
    "tokens",
    "last_refill",
    "remainder"
)
--
--
if not bucketstate[1] then
    tokens = capacity
    last_refill = now
    remainder = 0
else
    tokens = tonumber(bucketstate[1])
    last_refill = tonumber(bucketstate[2])
    remainder = tonumber(bucketstate[3])
end

-- validate bucket values post reading.
if not tokens or not last_refill or not remainder then
    return redis.error_reply("invalid bucket state")
end

if tokens < 0 or tokens > capacity then
    return redis.error_reply("invalid token balance")
end

-- remainder check
if remainder < 0 or remainder >= refill_interval then
    return redis.error_reply("invalid refill remainder")
end


-- writing AllowAt & refill logic from tokenbucket.go

if now > last_refill then
    if tokens >= capacity then
        tokens = capacity
        remainder = 0
    else
        local elapsed = now - last_refill
        local remaining_capacity = capacity - tokens

        -- protects the multiplication from exceeding Lua's maximum safe integer (2^53 - 1).
        -- checks the bound before calculating elapsed * refill_tokens + remainder.
        if elapsed > math.floor((MAX_SAFE - remainder) / refill_tokens) then
            return redis.error_reply("refill calculation exceeds safe integer range")
        end

        local numerator = elapsed * refill_tokens + remainder

        local earned = math.floor(numerator / refill_interval)
        local new_remainder = numerator % refill_interval

        if earned >= remaining_capacity then
            tokens = capacity
            remainder = 0
        else
            tokens = tokens + earned
            remainder = new_remainder
        end
        -- updating the last refill altogether in the end
    end
    last_refill = now
end

local allowed = 0

-- reduce the cost from tokens
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
end

-- atlast save the updates in redis
redis.call(
    "HSET",
    bucket_key,
    "tokens", string.format("%.0f", tokens),
    "last_refill", string.format("%.0f", last_refill),
    "remainder", string.format("%.0f", remainder)
)

-- return allowed , remaining tokens
return {
    allowed,
    string.format("%.0f", tokens)
}
