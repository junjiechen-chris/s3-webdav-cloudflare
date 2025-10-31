/**
 * Rate Limiting Module for Cloudflare Workers
 * Uses KV for persistent storage and in-memory for fast checks
 */

export interface RateLimitConfig {
    enabled: boolean;
    requestsPerWindow: number;
    windowSeconds: number;
    authFailuresBeforeBlock: number;
    authWindowSeconds: number;
    blockDurationSeconds: number;
    whitelistedIPs: string[];
}

export interface RateLimitResult {
    allowed: boolean;
    remaining: number;
    resetTime: number;
    retryAfter?: number;
}

export interface RateLimitHeaders {
    'X-RateLimit-Limit': string;
    'X-RateLimit-Remaining': string;
    'X-RateLimit-Reset': string;
    'Retry-After'?: string;
}

export class RateLimiter {
    private config: RateLimitConfig;
    private kv: KVNamespace | undefined;

    // In-memory cache for request counts (per worker instance)
    private requestCounts = new Map<string, { count: number; resetAt: number }>();

    constructor(config: RateLimitConfig, kv?: KVNamespace) {
        this.config = config;
        this.kv = kv;
    }

    /**
     * Check if a request is allowed for the given IP
     */
    async checkRequest(ip: string): Promise<RateLimitResult> {
        if (!this.config.enabled) {
            return { allowed: true, remaining: this.config.requestsPerWindow, resetTime: 0 };
        }

        // Check whitelist first
        if (this.config.whitelistedIPs.includes(ip)) {
            return { allowed: true, remaining: this.config.requestsPerWindow, resetTime: 0 };
        }

        // Check if IP is blocked
        if (await this.isBlocked(ip)) {
            const resetTime = await this.getBlockExpiry(ip);
            const expiryTime = resetTime || Date.now() + this.config.blockDurationSeconds * 1000;
            return {
                allowed: false,
                remaining: 0,
                resetTime: expiryTime,
                retryAfter: Math.ceil((expiryTime - Date.now()) / 1000)
            };
        }

        // Use in-memory cache for fast checks
        const now = Date.now();
        const windowKey = Math.floor(now / (this.config.windowSeconds * 1000));
        const cacheKey = `req:${ip}:${windowKey}`;

        let record = this.requestCounts.get(cacheKey);
        if (!record || record.resetAt <= now) {
            // Try to load from KV if available
            if (this.kv) {
                try {
                    const kvData = await this.kv.get(cacheKey, 'json');
                    if (kvData && typeof kvData === 'object' && 'count' in kvData) {
                        record = kvData as { count: number; resetAt: number };
                        this.requestCounts.set(cacheKey, record);
                    }
                } catch (e) {
                    console.error('KV read error:', e);
                }
            }

            // Initialize if no record
            if (!record || record.resetAt <= now) {
                record = {
                    count: 0,
                    resetAt: now + this.config.windowSeconds * 1000
                };
            }
        }

        const remaining = Math.max(0, this.config.requestsPerWindow - record.count);
        const allowed = record.count < this.config.requestsPerWindow;

        if (allowed) {
            record.count++;
            this.requestCounts.set(cacheKey, record);

            // Persist to KV occasionally (every 10 requests or so)
            if (this.kv && record.count % 10 === 0) {
                try {
                    await this.kv.put(cacheKey, JSON.stringify(record), {
                        expirationTtl: this.config.windowSeconds * 2 // Store longer for consistency
                    });
                } catch (e) {
                    console.error('KV write error:', e);
                }
            }
        }

        return {
            allowed,
            remaining: Math.max(0, remaining - (allowed ? 1 : 0)),
            resetTime: record.resetAt,
            retryAfter: allowed ? undefined : Math.ceil((record.resetAt - now) / 1000)
        };
    }

    /**
     * Record an authentication failure for an IP
     * Returns true if the IP should now be blocked
     */
    async recordAuthFailure(ip: string): Promise<boolean> {
        if (!ip) return false;
        if (!this.config.enabled || !this.kv) {
            return false;
        }

        // Check whitelist
        if (this.config.whitelistedIPs.includes(ip)) {
            return false;
        }

        const key = `auth:${ip}`;
        const now = Date.now();

        try {
            const kvData = await this.kv.get(key, 'json');
            let existing: { failures: number; firstFailure: number };

            if (kvData && typeof kvData === 'object' && 'failures' in kvData && 'firstFailure' in kvData) {
                existing = kvData as { failures: number; firstFailure: number };
            } else {
                existing = { failures: 0, firstFailure: now };
            }

            // Reset if outside window
            if (now - existing.firstFailure > this.config.authWindowSeconds * 1000) {
                existing.failures = 1;
                existing.firstFailure = now;
            } else {
                existing.failures++;
            }

            // Store updated record
            await this.kv.put(key, JSON.stringify(existing), {
                expirationTtl: this.config.authWindowSeconds * 2
            });

            // Check if should block
            if (existing.failures >= this.config.authFailuresBeforeBlock) {
                await this.blockIP(ip, 'auth_failures');
                return true;
            }

            return false;
        } catch (e) {
            console.error('KV auth failure tracking error:', e);
            return false;
        }
    }

    /**
     * Record an authentication success for an IP (clears failure counter)
     */
    async recordAuthSuccess(ip: string): Promise<void> {
        if (!ip || !this.kv) return;
        try {
            await this.kv.delete(`auth:${ip}`);
        } catch (e) {
            console.error('KV auth success clear error:', e);
        }
    }

    /**
     * Check if an IP is currently blocked
     */
    async isBlocked(ip: string): Promise<boolean> {
        if (!ip || !this.kv) return false;

        try {
            const blockKey = `block:${ip}`;
            const blocked = await this.kv.get(blockKey);
            return blocked === 'true';
        } catch (e) {
            console.error('KV block check error:', e);
            return false;
        }
    }

    /**
     * Get when a block expires (timestamp)
     */
    private async getBlockExpiry(ip: string): Promise<number | null> {
        if (!ip || !this.kv) return null;

        try {
            const blockKey = `block:${ip}`;
            const result = await this.kv.getWithMetadata(blockKey);

            if (result.value === 'true' && result.metadata && typeof result.metadata === 'object' && 'expiry' in result.metadata) {
                return result.metadata.expiry as number;
            }

            return null;
        } catch (e) {
            console.error('KV block expiry check error:', e);
            return null;
        }
    }

    /**
     * Block an IP address
     */
    private async blockIP(ip: string, reason: string): Promise<void> {
        if (!this.kv) return;

        const blockKey = `block:${ip}`;
        const now = Date.now();

        try {
            await this.kv.put(blockKey, 'true', {
                expirationTtl: this.config.blockDurationSeconds,
                metadata: {
                    reason,
                    blockedAt: now,
                    expiry: now + this.config.blockDurationSeconds * 1000
                }
            });

            // Log blocking event
            console.log(JSON.stringify({
                type: 'rate_limit',
                event: 'ip_blocked',
                ip,
                reason,
                blockDuration: this.config.blockDurationSeconds,
                timestamp: now
            }));
        } catch (e) {
            console.error('KV block write error:', e);
        }
    }

    /**
     * Unblock an IP address (clear block key)
     */
    async unblockIP(ip: string): Promise<void> {
        if (!ip || !this.kv) return;
        try {
            await this.kv.delete(`block:${ip}`);
        } catch (e) {
            console.error('KV unblock error:', e);
        }
    }

    /**
     * Reset rate limits for an IP (for testing/admin purposes)
     */
    async resetIP(ip: string): Promise<void> {
        if (!this.kv) return;

        const now = Date.now();

        try {
            // Clear auth failures
            await this.kv.delete(`auth:${ip}`);

            // Clear blocks
            await this.kv.delete(`block:${ip}`);

            // Clear in-memory cache (approximate)
            const keysToDelete: string[] = [];
            for (const key of this.requestCounts.keys()) {
                if (key.includes(`:${ip}:`)) {
                    keysToDelete.push(key);
                }
            }
            keysToDelete.forEach(key => this.requestCounts.delete(key));

            console.log(JSON.stringify({
                type: 'rate_limit',
                event: 'ip_reset',
                ip,
                timestamp: now
            }));
        } catch (e) {
            console.error('KV reset error:', e);
        }
    }

    /**
     * Get rate limit headers for a response
     */
    static getHeaders(result: RateLimitResult): RateLimitHeaders {
        const headers: RateLimitHeaders = {
            'X-RateLimit-Limit': result.remaining.toString(),
            'X-RateLimit-Remaining': result.remaining.toString(),
            'X-RateLimit-Reset': Math.floor(result.resetTime / 1000).toString()
        };

        if (result.retryAfter) {
            headers['Retry-After'] = result.retryAfter.toString();
        }

        return headers;
    }

    /**
     * Create RateLimiter from environment variables
     */
    static fromEnv(env: any): RateLimiter {
        const config: RateLimitConfig = {
            enabled: env.RATE_LIMIT_ENABLED !== 'false',
            requestsPerWindow: parseInt(env.RATE_LIMIT_REQUESTS || '100'),
            windowSeconds: parseInt(env.RATE_LIMIT_WINDOW || '60'),
            authFailuresBeforeBlock: parseInt(env.RATE_LIMIT_AUTH_FAILURES || '5'),
            authWindowSeconds: parseInt(env.RATE_LIMIT_AUTH_WINDOW || '900'),
            blockDurationSeconds: parseInt(env.RATE_LIMIT_BLOCK_DURATION || '3600'),
            whitelistedIPs: (env.RATE_LIMIT_WHITELIST_IPS || '').split(',').map((ip: string) => ip.trim()).filter(Boolean)
        };

        return new RateLimiter(config, env.RATE_LIMIT);
    }
}
