import logging
import math
import time

logger = logging.getLogger(__name__)


class RateLimiter:
    """Per-user token bucket rate limiter backed by Redis.

    Each user's bucket is stored as a Redis hash under the key
    ``rate_limit:{user_id}`` with two fields:
      - ``tokens``      – current token count (float, stored as string)
      - ``last_refill`` – Unix timestamp of the last check (float, stored as string)

    All reads and writes are performed atomically via a Lua script to prevent
    race conditions between concurrent workers.
    """

    # Lua script for atomic check-and-consume.
    #
    # KEYS[1] = "rate_limit:{user_id}"
    # ARGV[1] = current Unix timestamp (float, as string)
    # ARGV[2] = refill_rate  (tokens per second, float)
    # ARGV[3] = max_tokens   (integer)
    # ARGV[4] = ttl_seconds  (integer, key expiry)
    #
    # Returns a two-element list: { allowed (0|1), remaining_tokens (integer) }
    CONSUME_SCRIPT = """
local key          = KEYS[1]
local now          = tonumber(ARGV[1])
local refill_rate  = tonumber(ARGV[2])
local max_tokens   = tonumber(ARGV[3])
local ttl          = tonumber(ARGV[4])

local data = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens      = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil then
    -- First time we see this user: start with a full bucket.
    tokens      = max_tokens
    last_refill = now
end

-- Refill based on elapsed time.
local elapsed = math.max(0, now - last_refill)
tokens = math.min(max_tokens, tokens + elapsed * refill_rate)

local allowed   = 0
local remaining = 0

if tokens >= 1 then
    tokens  = tokens - 1
    allowed = 1
end

remaining = math.floor(tokens)

-- Persist updated state and refresh the TTL.
redis.call('HSET',   key, 'tokens', tostring(tokens), 'last_refill', tostring(now))
redis.call('EXPIRE', key, ttl)

return {allowed, remaining}
"""

    def __init__(
        self,
        redis_client,
        max_tokens: int = 10,
        refill_rate: float = 10 / 60,
    ):
        """
        Args:
            redis_client: An async Redis client (redis.asyncio.Redis).
            max_tokens:   Maximum number of tokens a user can accumulate.
            refill_rate:  Tokens added per second (default: 10 per minute).
        """
        self.redis = redis_client
        self.max_tokens = max_tokens
        self.refill_rate = refill_rate
        self._ttl_seconds = 120

        # Pre-register the script with Redis so we can call it by SHA.
        self._script = self.redis.register_script(self.CONSUME_SCRIPT)

    async def check_and_consume(self, user_id: str) -> tuple[bool, int]:
        """Attempt to consume one token for the given user.

        Returns:
            (allowed, remaining) where ``allowed`` is True if the request
            should proceed and ``remaining`` is the number of tokens left
            after the operation (0 when denied).
        """
        key = f"worker_rate_limit:{user_id}"
        now = time.time()

        result = await self._script(
            keys=[key],
            args=[
                str(now),
                str(self.refill_rate),
                str(self.max_tokens),
                str(self._ttl_seconds),
            ],
        )

        allowed_flag, remaining = result
        allowed = bool(int(allowed_flag))
        remaining_int = int(remaining)

        if not allowed:
            logger.debug(
                "Rate limit exceeded for user %s (remaining=0)", user_id
            )

        return allowed, remaining_int
